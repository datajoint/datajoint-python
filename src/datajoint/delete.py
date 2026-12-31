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

A ``Deletion`` runs these steps one table at a time. ``delete_iter()`` hands it
to the caller; ``delete()`` runs it to its end.
"""

from __future__ import annotations

import decimal
import logging
import re
import uuid
from typing import Any

from . import foreign_key_catalog
from .errors import DataJointError, IntegrityError
from .expand import And, Keys, Passed, and_, compile_term
from .table import _cancel_interrupted_transaction, _discard_transaction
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


class Deletion:
    """
    One delete, run one table at a time: what ``delete_iter()`` returns.

    It is a context manager and an iterator. Entering the ``with`` block opens
    the transaction, builds the diagram, and reads the keys the delete needs.
    Each ``next()`` deletes from one table, leaves first, and returns the full
    table name and the number of rows deleted. Leaving the block commits if the
    iteration ran to its end, and otherwise rolls back. The locks that the deletes
    take are held until then.

    Parameters
    ----------
    connection : Connection
        The connection.
    build : callable
        Returns the diagram to delete. It is called inside the transaction.
    transaction : bool
        Open a transaction, or run inside the caller's transaction, if any,
        which then decides about the commit.
    expected : dict or None
        The counts to verify, by full table name.

    Attributes
    ----------
    rows : dict[str, int]
        The number of rows deleted from each table so far, by full table name;
        zeros once the delete is rolled back.
    """

    def __init__(self, connection, build, transaction: bool, expected: dict | None) -> None:
        self.rows: dict[str, int] = {}
        self._connection = connection
        self._build = build
        self._transaction = transaction
        self._expected = expected
        self._keys = KeyLists(connection)
        self._diagram: Any = None  # the Diagram, once built
        self._steps: list = []  # the DELETEs still to run, in order
        # "new", then "open" inside the block, "finished" once the iteration ended with the counts verified,
        # "stopped" if the delete failed or was cancelled there, and "closed" after the block
        self._state = "new"

    def __enter__(self) -> Deletion:
        if self._state != "new":
            raise DataJointError("This delete was already started. Call delete_iter() again for another delete.")
        if self._transaction:
            if self._connection.in_transaction:
                raise DataJointError(
                    "delete_iter() cannot open a transaction within an ongoing transaction. "
                    "Set transaction=False to delete within the ongoing transaction."
                )
        self._state = "open"
        try:
            if self._transaction:
                self._connection.start_transaction()
            self._diagram = self._build()
            self._steps = self._diagram._delete_steps(self._keys)
            return self
        except BaseException as error:
            self._fail(error)
            raise

    def __iter__(self) -> Deletion:
        return self

    def __next__(self) -> tuple[str, int]:
        if self._state in ("new", "closed"):
            raise DataJointError(
                "A delete runs only inside its with block: "
                "with table.delete_iter() as deletion: for table, rows in deletion: ..."
            )
        if self._state == "open":
            try:
                self._check_transaction()
                if self._steps:
                    name, restriction = self._steps[0]
                    self.rows[name] = 0 if restriction is None else self._keys.delete(name, restriction)
                    del self._steps[0]
                    return name, self.rows[name]
                if self._expected is not None:
                    _check_counts(self.rows, self._expected, self._transaction)
            except BaseException as error:
                self._fail(error)
                raise
            self._state = "finished"
        raise StopIteration

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        try:
            if exc_type is not None and self._state in ("open", "finished"):
                self._roll_back(interrupted=True)
            elif self._state == "open":  # the block ended before the iteration did
                self._roll_back()
            elif self._state == "finished" and self._transaction:
                self._commit()
        except BaseException:
            if self._transaction and self._connection._in_transaction:  # interrupted before the commit began
                _cancel_interrupted_transaction(self._connection)
            raise
        finally:
            self._state = "closed"
            self._keys = KeyLists(self._connection)  # frees the keys, if the caller keeps this object for its rows

    def cancel(self) -> None:
        """
        Roll back the delete at once.

        The iteration then stops, ``rows`` holds zeros, and leaving the block does
        nothing more.

        Raises
        ------
        DataJointError
            If the delete runs with ``transaction=False``: only the caller can
            roll back its own transaction. Also outside the ``with`` block.
        """
        if not self._transaction:
            raise DataJointError(
                "A delete with transaction=False cannot be cancelled: it has no transaction of its own to roll back. "
                "Roll back the enclosing transaction instead."
            )
        if self._state in ("new", "closed"):
            raise DataJointError("A delete can be cancelled only inside its with block.")
        if self._state in ("open", "finished"):
            self._roll_back()

    def _check_transaction(self) -> None:
        """Raise if the delete's own transaction ended inside the block: later deletes would commit one by one."""
        if self._transaction and not self._connection._in_transaction:
            raise DataJointError(
                "The transaction of this delete is no longer open: it was committed or rolled back "
                "inside the with block, or the connection was lost. The delete cannot continue."
            )

    def _roll_back(self, interrupted: bool = False) -> None:
        """
        End the delete and roll back its own transaction, if it has one.

        If the rollback fails, the connection is closed, so it is not left inside
        the transaction. ``interrupted`` means that an exception is on its way to
        the caller; the failure is then logged instead of raised.
        """
        try:
            if self._transaction and self._connection._in_transaction:
                if interrupted:
                    _cancel_interrupted_transaction(self._connection)
                else:
                    try:
                        self._connection.cancel_transaction()
                    except BaseException:
                        _discard_transaction(self._connection)
                        raise
        finally:
            self._state = "stopped"
            if self._transaction:
                self.rows = dict.fromkeys(self.rows, 0)

    def _commit(self) -> None:
        try:
            self._check_transaction()
            self._connection.commit_transaction()
        except BaseException as error:
            if not self._connection._in_transaction:  # it ended in the block, or the server rolled it back
                if isinstance(error, DataJointError):
                    self.rows = dict.fromkeys(self.rows, 0)
                raise
            # Ctrl-C or an error during COMMIT: the server may or may not have
            # committed, and the connection may be out of step with it
            logger.warning(
                f"Committing the deletes failed or was interrupted ({error!r}); "
                "the server may or may not have committed them. "
                + ("Closing the connection." if self._connection.adapter.connects_to_server else "Rolling back.")
            )
            _discard_transaction(self._connection)
            raise

    def _fail(self, error: BaseException) -> None:
        """Roll back after a step of the delete failed or was interrupted, and explain a foreign key that blocked it."""
        # KeyboardInterrupt (Ctrl-C) and SystemExit are not Exceptions
        self._roll_back(interrupted=not isinstance(error, Exception))
        if isinstance(error, IntegrityError):
            match = self._connection.adapter.parse_foreign_key_error(error.args[0]) if error.args else None
            child = f" from {match['child']}" if match else ""
            raise DataJointError(
                f"Delete blocked by a foreign key{child}. "
                + _delete_outcome(self._transaction)
                + "The likely causes are a row that another session inserted during the delete, or a table "
                "that references these rows in a schema that is not loaded or that this connection cannot "
                "see. Activate every dependent schema before deleting." + _off_route_note(self._connection, self._diagram)
            ) from None


def run_delete(connection, build, transaction: bool, prompt: bool | None, expected: dict | None) -> dict:
    """
    Delete the rows of a diagram in one transaction: run a ``Deletion`` to its end.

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
    prompt = connection._config["safemode"] if prompt is None else prompt
    if transaction and connection.in_transaction:
        if prompt:
            raise DataJointError(
                "Delete cannot use a transaction within an ongoing transaction. Set transaction=False or prompt=False."
            )
        transaction = False

    with Deletion(connection, build, transaction, expected) as deletion:
        if prompt:
            for name, restriction in reversed(deletion._steps):
                count = 0 if restriction is None else deletion._keys.count(name, restriction)
                logger.info(f"{name} ({count} tuples)")
        for name, rows in deletion:
            logger.info(f"Deleting {rows} rows from {name}")
        if not any(deletion.rows.values()):
            if prompt:
                logger.warning("Nothing to delete.")
            if transaction:
                deletion.cancel()
            return deletion.rows
        if not transaction:
            logger.info("Delete completed")
            return deletion.rows
        # Ctrl-C (KeyboardInterrupt) or end of input (EOFError) at the prompt leaves the block, which rolls back
        if prompt and user_choice("Commit deletes?", default="no") != "yes":
            deletion.cancel()
            logger.warning("Delete cancelled")
            return deletion.rows
    if prompt:
        logger.info("Delete committed.")
    return deletion.rows
