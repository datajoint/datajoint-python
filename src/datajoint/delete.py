"""
Deleting the rows of a diagram.

``Diagram.delete()`` and ``Table.delete()`` delete in one transaction, in these
steps:

1. ``Table.delete()`` builds its cascade inside the transaction;
   ``Diagram.delete()`` uses the diagram itself.
2. Every restriction that a DELETE could not evaluate correctly once other
   tables have been deleted from is replaced by the keys it selects, read into
   a key list in client memory. The ``part_integrity="enforce"`` check of each
   expansion runs again, before anything is deleted.
3. The tables are deleted from in reverse topological order, leaves first. The
   keys of a key list are sent as query parameters, at most ``KEY_BATCH_SIZE``
   keys in each list, so a DELETE whose restriction is a long key list runs
   once for each batch of keys.
4. With ``verify``, the number of rows deleted from each table is compared with
   the expected counts.
5. With ``prompt``, the delete asks before it commits.
"""

from __future__ import annotations

import decimal
import logging
import re
import uuid

from . import foreign_key_catalog
from .errors import DataJointError, IntegrityError
from .expand import And, Keys, Passed, and_, compile_term
from .utils import user_choice

logger = logging.getLogger(__name__.split(".")[0])

# The most keys one IN list holds, and the most keys of a batched key list that
# one statement sends. A thousand keys keep a statement far below the smallest
# packet size a MySQL server accepts by default (4 MiB), even for long string
# keys, and small enough for both servers to look each key up in the primary-key
# index instead of scanning the table.
KEY_BATCH_SIZE = 1000


class KeyLists:
    """
    The key lists of one delete, held in client memory.

    Each list holds the distinct keys that one restriction selected before
    anything was deleted. A restriction refers to a list through a ``Keys``
    term, which compiles to a marker; each statement replaces its markers with
    placeholders and sends the keys as query parameters. DataJoint writes no
    key into the SQL: the database driver escapes each value into the statement
    it sends to the server. The keys of every list stay in client memory until
    the delete ends. A
    statement whose restriction is a key list, alone or in an AND with other
    conditions, runs once for each batch of ``KEY_BATCH_SIZE`` keys, and the
    rows or counts of the batches are added up. Each key is in one batch only,
    so no row is counted twice. A key list anywhere else in a restriction, such
    as under a negation or inside a subquery, is sent whole, as an OR of IN
    lists of ``KEY_BATCH_SIZE`` keys each.

    Keeping the keys in temporary tables on the server instead is left for a
    later release (#1798).
    """

    def __init__(self, connection) -> None:
        self.connection = connection
        self.adapter = connection.adapter
        self._prefix = f"dj_keys_{uuid.uuid4().hex[:12]}_"
        self._marker = re.compile(r"/\*(" + self._prefix + r"\d+)\*/\(([^()]*)\)")
        self._lists: dict[str, list[tuple]] = {}

    def materialize(self, table: str, attributes, restriction):
        """
        Read the keys of the rows of ``table`` that ``restriction`` selects.

        Parameters
        ----------
        table : str
            The full table name.
        attributes : sequence of str
            The table's primary-key attributes.
        restriction : object
            The restriction, as a term.

        Returns
        -------
        Keys or False
            The restriction to the keys read, or False when no row was selected.
        """
        if restriction is False:
            return False
        keys = self._read(table, attributes, restriction)
        if not keys:
            return False
        marker = f"{self._prefix}{len(self._lists)}"
        self._lists[marker] = keys
        return Keys(table, marker, tuple(attributes))

    def count_outside(self, table: str, attributes, restriction, listed) -> int:
        """
        The number of rows of ``table`` that ``restriction`` selects whose keys are not in a key list.

        The keys are read and compared in client memory. ``listed`` is a
        ``Keys`` term that ``materialize`` returned for the same table and
        attributes, or False for an empty list.
        """
        if restriction is False:
            return 0
        held = set() if listed is False else {_comparable(key) for key in self._lists[listed.marker]}
        return sum(_comparable(key) not in held for key in self._read(table, attributes, restriction))

    def _read(self, table: str, attributes, restriction) -> list[tuple]:
        """The distinct keys of the rows of ``table`` that ``restriction`` selects, read as ``materialize`` reads them."""
        from .table import FreeTable

        heading = FreeTable(self.connection, table).heading
        heading.attributes  # loads the heading
        types = heading._attributes  # hidden attributes too: a singleton master's key is `_singleton`
        columns = ", ".join(
            self.adapter.exact_key_column(self.adapter.quote_identifier(a), types[a].sql_type) for a in attributes
        )
        keys: dict[tuple, None] = {}  # a row that two batches select is listed once
        for cursor in self._statements(f"SELECT DISTINCT {columns} FROM {table}", restriction):
            for row in cursor.fetchall():
                keys[tuple(bytes(v) if isinstance(v, memoryview) else v for v in row)] = None
        return list(keys)

    def count(self, table: str, restriction) -> int:
        """The number of rows of ``table`` that ``restriction`` selects."""
        if restriction is False:
            return 0
        return sum(cursor.fetchone()[0] for cursor in self._statements(f"SELECT COUNT(*) FROM {table}", restriction))

    def delete(self, table: str, restriction) -> int:
        """Delete the rows of ``table`` that ``restriction`` selects; the number of rows deleted."""
        if restriction is False:
            return 0
        if self.adapter.records_foreign_keys:
            # The engine does not enforce these foreign keys; DataJoint checks them
            for violation, head, tail in foreign_key_catalog.referring_rows(self.connection, table):
                if any(cursor.fetchone() for cursor in self._statements(head, restriction, tail)):
                    raise violation
        return sum(cursor.rowcount for cursor in self._statements(f"DELETE FROM {table}", restriction))

    def run(self, sql: str, args=()):
        """Run one statement."""
        return self.connection.query(sql, args=tuple(args))

    def _statements(self, head: str, restriction, tail: str = ""):
        """Run ``head`` restricted by ``restriction``, then ``tail``, once for each batch of keys; yield each cursor."""
        if restriction is True:
            yield self.run(head + tail)
            return
        batched, rest = self._batched(restriction)
        if batched is None:
            yield self.run(*self._bind(f"{head} WHERE {compile_term(restriction, self.adapter)}{tail}"))
            return
        match = self._marker.fullmatch(compile_term(batched, self.adapter))
        assert match is not None, "a key list compiles to its marker"
        marker, targets = match.groups()
        sql: str
        args: list
        if rest is True:
            sql, args = f"{head} WHERE ", []
        else:
            sql, args = self._bind(f"{head} WHERE ({compile_term(rest, self.adapter)}) AND ")
        keys = self._lists[marker]
        size = KEY_BATCH_SIZE
        for start in range(0, len(keys), size):
            batch = keys[start : start + size]
            yield self.run(sql + self._in_list(targets, batch) + tail, args + [v for key in batch for v in key])

    def _batched(self, restriction):
        """
        The key list that a statement can run once for each batch of, and the rest of the restriction.

        That is a key list, or one under renamed attributes, alone or in an AND:
        the longest such list. ``(None, restriction)`` if there is none.
        """
        terms = restriction.terms if isinstance(restriction, And) else (restriction,)
        best, size = None, -1
        for term in terms:
            keys = term.term if isinstance(term, Passed) else term
            if isinstance(keys, Keys) and len(self._lists[keys.marker]) > size:
                best, size = term, len(self._lists[keys.marker])
        if best is None:
            return None, restriction
        return best, and_(t for t in terms if t is not best)

    def _bind(self, sql: str) -> tuple[str, list]:
        """Replace each marker in ``sql`` with its whole key list; the SQL and its parameters, in order."""
        args: list = []

        def replace(match):
            keys = self._lists[match.group(1)]
            size = KEY_BATCH_SIZE
            batches = [keys[start : start + size] for start in range(0, len(keys), size)]
            for batch in batches:
                args.extend(v for key in batch for v in key)
            return "(" + " OR ".join(self._in_list(match.group(2), batch) for batch in batches) + ")"

        return self._marker.sub(replace, sql), args

    @staticmethod
    def _in_list(targets: str, keys: list) -> str:
        """``(targets) IN ((%s, ...), ...)`` for ``keys``, one placeholder for each value."""
        row = "(" + ", ".join(["%s"] * len(keys[0])) + ")"
        return f"({targets}) IN ({', '.join([row] * len(keys))})"


_NAN = object()


def _comparable(key: tuple) -> tuple:
    """``key`` with each NaN replaced by one marker, so that two reads of the same row compare equal."""
    return tuple(_NAN if isinstance(v, (float, decimal.Decimal)) and v != v else v for v in key)


def _check_counts(deleted: dict, expected: dict, transaction: bool) -> None:
    """Raise if the rows deleted from any table differ from the expected count."""
    differ = [
        (table, expected.get(table, 0), deleted.get(table, 0))
        for table in sorted(set(deleted) | set(expected))
        if expected.get(table, 0) != deleted.get(table, 0)
    ]
    if differ:
        details = "; ".join(f"{table}: expected {e}, deleted {d}" for table, e, d in differ)
        raise DataJointError(
            f"The number of rows deleted differs from the expected counts ({details}). "
            + _delete_outcome(transaction, "Any rows deleted").rstrip()
        )


def _delete_outcome(transaction: bool, deleted: str = "The tables deleted from before it") -> str:
    """
    What became of the statements of a delete that failed: a foreign key blocked it, or verify found other counts.

    With its own transaction, the delete is rolled back. Without one, the rows
    already deleted stay deleted, committed or pending in the caller's
    transaction, which then decides. ``deleted`` names those rows.
    """
    if transaction:
        return "Nothing was deleted. "
    return (
        f"{deleted} were not rolled back: the delete ran without its own "
        "transaction, so the caller's transaction, if any, decides. "
    )


def _off_route_note(connection, diagram) -> str:
    """
    A note for a blocked delete whose diagram holds a part that references a sibling part off its route.

    ``"cascade"`` follows each part's route to its master only. A row whose
    reference to a sibling part names a row of another entity instance than its
    route does is not held, and blocks the delete of that sibling row. The note
    comes from the schema alone; no rows are read.
    """
    if diagram is None:
        return ""
    from .diagram import _traversal_schema

    nodes = set(diagram._restrictions)
    pairs = sorted({(fk.child, fk.parent) for fk in _traversal_schema(connection).off_route if fk.child in nodes})
    if not pairs:
        return ""
    listed = "; ".join(f"{child} references {parent}" for child, parent in pairs)
    return (
        f" A part in this delete also references another part of its master by a foreign key off its route to "
        f"the master ({listed}). A row whose referenced part row belongs to another entity instance than the "
        'master row it reaches by its route blocks the delete too: "cascade" follows each part\'s route only. '
        "Keeping the two consistent is a matter of schema design."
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

    keys = KeyLists(connection)
    diagram = None
    try:
        diagram = build()
        steps = diagram._delete_steps(keys)
        if prompt:
            for name, restriction in reversed(steps):
                count = 0 if restriction is None else keys.count(name, restriction)
                logger.info(f"{name} ({count} tuples)")
        deleted = {}
        for name, restriction in steps:
            deleted[name] = 0 if restriction is None else keys.delete(name, restriction)
            logger.info(f"Deleting {deleted[name]} rows from {name}")
        if expected is not None:
            _check_counts(deleted, expected, transaction)
    except IntegrityError as error:
        if transaction:
            connection.cancel_transaction()
        match = connection.adapter.parse_foreign_key_error(error.args[0]) if error.args else None
        child = f" from {match['child']}" if match else ""
        raise DataJointError(
            f"Delete blocked by a foreign key{child}. "
            + _delete_outcome(transaction)
            + "The likely causes are a row that another session inserted during the delete, or a table "
            "that references these rows in a schema that is not loaded or that this connection cannot "
            "see. Activate every dependent schema before deleting." + _off_route_note(connection, diagram)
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
            "the server may or may not have committed them. "
            + ("Closing the connection." if connection.adapter.connects_to_server else "Rolling back.")
        )
        _discard_transaction(connection)
        raise
    if prompt:
        logger.info("Delete committed.")
    return deleted
