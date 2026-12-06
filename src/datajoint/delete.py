"""
Deleting the rows of a diagram.

``Diagram.delete()`` and ``Table.delete()`` delete in one transaction, in these
steps:

1. ``Table.delete()`` builds its cascade inside the transaction;
   ``Diagram.delete()`` uses the diagram itself.
2. Every restriction that a DELETE could not evaluate correctly once other
   tables have been deleted from is replaced by the keys it selects, held in a
   temporary table of keys. The ``part_integrity="enforce"`` check of each
   expansion runs again, before anything is deleted.
3. The tables are deleted from in reverse topological order, leaves first.
4. With ``verify``, the number of rows deleted from each table is compared with
   the expected counts.
5. With ``prompt``, the delete asks before it commits.
"""

from __future__ import annotations

import logging
import uuid

from .errors import AccessError, DataJointError, IntegrityError
from .expand import Keys
from .utils import user_choice

logger = logging.getLogger(__name__.split(".")[0])


class KeyTables:
    """
    The temporary tables of keys that one delete creates.

    Each table holds the primary keys that one restriction selected before
    anything was deleted. MySQL cannot name a temporary table twice in one
    statement, so a statement that refers to the same keys more than once gets
    a copy of the table for each further reference.
    """

    def __init__(self, connection) -> None:
        self.connection = connection
        self.adapter = connection.adapter
        self._prefix = f"_dj_keys_{uuid.uuid4().hex[:12]}"
        self._created: list[str] = []  # every table created, copies included
        self._originals: dict[str, tuple[str, str]] = {}  # name -> (schema, unquoted name)
        self._copies: dict[str, list[str]] = {}

    def materialize(self, table: str, attributes, where: str):
        """
        Hold the keys of the rows of ``table`` that ``where`` selects.

        Parameters
        ----------
        table : str
            The full table name.
        attributes : sequence of str
            The table's primary-key attributes.
        where : str
            A WHERE clause, or an empty string for all rows.

        Returns
        -------
        Keys or False
            The restriction to the keys held, or False when no row was selected.
        """
        schema_name = self.adapter.split_full_table_name(table)[0]
        base = f"{self._prefix}_{len(self._originals)}"
        name = self.adapter.temporary_table_name(schema_name, base)
        columns = ", ".join(self.adapter.quote_identifier(a) for a in attributes)
        select = f"SELECT DISTINCT {columns} FROM {table}{where}"
        try:
            self.run(self.adapter.create_temporary_table_sql(name, select))
        except AccessError as error:
            raise DataJointError(
                "The delete holds the keys of the rows it deletes in temporary tables on the "
                f"server, which needs the privilege {self.adapter.temporary_table_privilege}. "
                "Nothing was deleted."
            ) from error
        self._created.append(name)
        self._originals[name] = (schema_name, base)
        count = self.connection.query(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        return Keys(table, name, tuple(attributes)) if count else False

    def run(self, sql: str):
        """Run a statement, giving each further reference to a table of keys its own copy where needed."""
        if self._originals and self.adapter.temporary_table_once_per_statement:
            sql = self._one_reference_each(sql)
        return self.connection.query(sql)

    def _one_reference_each(self, sql: str) -> str:
        for name in self._originals:
            pieces = sql.split(name)
            if len(pieces) <= 2:
                continue
            text = pieces[0]
            for i, piece in enumerate(pieces[1:]):
                text += (name if i == 0 else self._copy(name, i)) + piece
            sql = text
        return sql

    def _copy(self, name: str, number: int) -> str:
        """The ``number``-th copy of the table of keys ``name``, created when first needed."""
        copies = self._copies.setdefault(name, [])
        schema_name, base = self._originals[name]
        while len(copies) < number:
            copy = self.adapter.temporary_table_name(schema_name, f"{base}_c{len(copies) + 1}")
            self.connection.query(f"CREATE TEMPORARY TABLE {copy} LIKE {name}")
            self._created.append(copy)
            self.connection.query(f"INSERT INTO {copy} SELECT * FROM {name}")
            copies.append(copy)
        return copies[number - 1]

    def drop(self) -> None:
        """Drop every table of keys; errors are ignored, as the session may be gone."""
        if not self._created or not self.connection.is_connected:
            return
        for name in reversed(self._created):
            try:
                self.connection.query(self.adapter.drop_temporary_table_sql(name))
            except Exception as error:  # the server drops temporary tables with the session
                logger.debug(f"Could not drop the temporary table {name} ({error!r}).")
        self._created.clear()


def _check_counts(deleted: dict, expected: dict) -> None:
    """Raise if the rows deleted from any table differ from the expected count."""
    differ = [
        (table, expected.get(table, 0), deleted.get(table, 0))
        for table in sorted(set(deleted) | set(expected))
        if expected.get(table, 0) != deleted.get(table, 0)
    ]
    if differ:
        details = "; ".join(f"{table}: expected {e}, deleted {d}" for table, e, d in differ)
        raise DataJointError(
            f"The delete was rolled back: the number of rows deleted differs from the expected counts ({details})."
        )


def _blocked_delete_outcome(transaction: bool) -> str:
    """What became of the earlier statements of a delete that a foreign key blocked."""
    if transaction:
        return "Nothing was deleted. "
    return (
        "The tables deleted from before it were not rolled back: the delete ran without its own "
        "transaction, so the caller's transaction, if any, decides. "
    )


def run_delete(connection, build, transaction: bool, prompt: bool | None, expected: dict | None) -> dict:
    """
    Delete the rows of a diagram in one transaction.

    Parameters
    ----------
    connection : Connection
        The connection.
    build : callable
        Returns the diagram to delete. It is called inside the transaction.
    transaction : bool
        Open a transaction (the default for ``delete()``), or run inside the
        caller's transaction, if any, which then decides about the commit.
    prompt : bool or None
        Show the counts and ask before committing; ``None`` takes
        ``dj.config["safemode"]``.
    expected : dict or None
        The counts to verify, by full table name.

    Returns
    -------
    dict[str, int]
        The number of rows deleted from each table, leaves first; zeros when the
        delete was rolled back at the prompt or deleted nothing.
    """
    from .table import _cancel_interrupted_transaction, _discard_transaction

    prompt = connection._config["safemode"] if prompt is None else prompt
    if transaction:
        if not connection.in_transaction:
            connection.start_transaction()
        elif not prompt:
            transaction = False
        else:
            raise DataJointError(
                "Delete cannot use a transaction within an ongoing transaction. Set transaction=False or prompt=False."
            )

    keys = KeyTables(connection)
    try:
        try:
            diagram = build()
            steps = diagram._delete_steps(keys)
            if prompt:
                for name, where in reversed(steps):
                    count = 0 if where is None else keys.run(f"SELECT COUNT(*) FROM {name}{where}").fetchone()[0]
                    logger.info(f"{name} ({count} tuples)")
            deleted = {}
            for name, where in steps:
                deleted[name] = 0 if where is None else keys.run(f"DELETE FROM {name}{where}").rowcount
                logger.info(f"Deleting {deleted[name]} rows from {name}")
            if expected is not None:
                _check_counts(deleted, expected)
        except IntegrityError as error:
            if transaction:
                connection.cancel_transaction()
            match = connection.adapter.parse_foreign_key_error(error.args[0]) if error.args else None
            child = f" from {match['child']}" if match else ""
            raise DataJointError(
                f"Delete blocked by a foreign key{child}. "
                + _blocked_delete_outcome(transaction)
                + "The likely causes are a row that another session inserted during the delete, or a table "
                "that references these rows in a schema that is not loaded or that this connection cannot "
                "see. Activate every dependent schema before deleting."
            ) from None
        except Exception:
            if transaction:
                connection.cancel_transaction()
            raise
        except BaseException:
            # KeyboardInterrupt (Ctrl-C) or SystemExit while deleting
            if transaction:
                _cancel_interrupted_transaction(connection)
            raise

        if not any(deleted.values()):
            if prompt:
                logger.warning("Nothing to delete.")
            if transaction:
                connection.cancel_transaction()
            return deleted
        if not transaction:
            logger.info("Delete completed")
            return deleted
        try:
            confirmed = not prompt or user_choice("Commit deletes?", default="no") == "yes"
        except BaseException:
            # Ctrl-C (KeyboardInterrupt) or end of input (EOFError) at the prompt:
            # roll back, so the connection is not left inside the transaction
            _cancel_interrupted_transaction(connection)
            raise
        if not confirmed:
            connection.cancel_transaction()
            if prompt:
                logger.warning("Delete cancelled")
            return {name: 0 for name in deleted}
        try:
            connection.commit_transaction()
        except BaseException as error:
            # Ctrl-C or an error during COMMIT: the server may or may not have
            # committed, and the connection may be out of step with it
            logger.warning(
                f"Committing the deletes failed or was interrupted ({error!r}); "
                "the server may or may not have committed them. Closing the connection."
            )
            _discard_transaction(connection)
            raise
        if prompt:
            logger.info("Delete committed.")
        return deleted
    finally:
        keys.drop()
