"""
Foreign keys recorded and checked by DataJoint.

Used by backends whose engine cannot provide what DataJoint's foreign keys mean
(``adapter.records_foreign_keys``), which is the in-memory backend: DuckDB
refuses a foreign key to a table in another schema, and refuses to delete a
referenced row even after the rows that refer to it were deleted earlier in the
same transaction, which a cascading delete does.

Each foreign key is recorded, one row per column pair, in a hidden table of the
database (``adapter.foreign_key_catalog``) when its table is declared. The
dependency graph is read from these records. The checks below run before the
write they guard, so a refused write leaves an open transaction usable:

- ``insert``, ``insert1`` and ``update1`` raise ``IntegrityError`` when a row
  refers to a parent row that does not exist. A row whose foreign-key
  attributes include a NULL is not checked, as on the servers. A reference to
  a singleton table, whose hidden attribute inserts never name, is checked
  against the singleton table's one row.
- ``insert(replace=True)`` raises ``IntegrityError`` when rows elsewhere refer
  to a row it would replace, as the servers' foreign keys refuse its delete.
  Replacing the row of a singleton table is refused when rows refer to it.
- ``delete_quick`` raises ``IntegrityError`` when rows elsewhere refer to the
  rows it would remove. ``delete`` removes the referring rows first, so its
  cascade passes the check.
- ``drop_quick`` and ``Schema.drop`` raise ``IntegrityError`` when a table
  elsewhere refers to what they would remove.
"""

from __future__ import annotations

import itertools
from collections import defaultdict
from typing import Any

from .declare import SINGLETON_ATTRIBUTE
from .errors import IntegrityError

# Distinct foreign-key values checked per query
_BATCH = 1000


def _catalog(connection) -> str:
    return connection.adapter.foreign_key_catalog


def _cache(connection) -> dict:
    """
    Recorded foreign keys already read, per query; cleared whenever the records change.

    Inside a transaction an empty dict is returned and nothing is kept: the records
    may change there and be restored by a rollback, which would leave the cache
    out of step with them.
    """
    if connection.in_transaction:
        return {}
    cache = getattr(connection, "_foreign_key_cache", None)
    if cache is None:
        cache = connection._foreign_key_cache = {}
    return cache


def clear_cache(connection) -> None:
    """Forget the foreign keys read so far: a table was declared or dropped."""
    connection._foreign_key_cache = {}


def _foreign_key_text(adapter, child: str, name: str, columns, parent: str, ref_columns) -> str:
    """``("s"."child", CONSTRAINT "name" FOREIGN KEY ("a") REFERENCES "s"."parent" ("a"))``"""
    q = adapter.quote_identifier
    return (
        f"({child}, CONSTRAINT {q(name)} FOREIGN KEY ({', '.join(q(c) for c in columns)}) "
        f"REFERENCES {parent} ({', '.join(q(c) for c in ref_columns)}))"
    )


def record(connection, full_table_name: str, foreign_keys: list[dict[str, Any]]) -> None:
    """
    Record the foreign keys of a newly declared table.

    Parameters
    ----------
    connection : Connection
        The database connection.
    full_table_name : str
        Quoted name of the referencing (child) table.
    foreign_keys : list[dict]
        One dict per foreign key with keys ``columns``, ``parent`` (quoted full
        table name) and ``ref_columns``, as ``adapter.split_foreign_keys`` returns them.
    """
    adapter = connection.adapter
    clear_cache(connection)
    child_schema, child_table = adapter.split_full_table_name(full_table_name)
    connection.query(
        f"DELETE FROM {_catalog(connection)} WHERE child_schema = %s AND child_table = %s", args=(child_schema, child_table)
    )
    rows = []
    for number, fk in enumerate(foreign_keys, start=1):
        parent_schema, parent_table = adapter.split_full_table_name(fk["parent"])
        name = f"{child_table}_ibfk_{number}"
        for ordinal, (column, ref_column) in enumerate(zip(fk["columns"], fk["ref_columns"]), start=1):
            rows.append((child_schema, child_table, name, ordinal, parent_schema, parent_table, column, ref_column))
    if rows:
        connection.query(
            f"INSERT INTO {_catalog(connection)} VALUES " + ", ".join(["(%s, %s, %s, %s, %s, %s, %s, %s)"] * len(rows)),
            args=list(itertools.chain.from_iterable(rows)),
        )


def forget_table(connection, schema_name: str, table_name: str) -> None:
    """Remove the records of a dropped table's foreign keys."""
    clear_cache(connection)
    connection.query(
        f"DELETE FROM {_catalog(connection)} WHERE child_schema = %s AND child_table = %s", args=(schema_name, table_name)
    )


def forget_schema(connection, schema_name: str) -> None:
    """Remove the records of the foreign keys of a dropped schema's tables."""
    clear_cache(connection)
    connection.query(f"DELETE FROM {_catalog(connection)} WHERE child_schema = %s", args=(schema_name,))


def _foreign_keys(connection, where: str, args: tuple) -> list[dict[str, Any]]:
    """Recorded foreign keys matching ``where``, with the referencing columns' types."""
    cache = _cache(connection)
    if (where, args) in cache:
        return cache[(where, args)]
    rows = connection.query(
        "SELECT f.child_schema, f.child_table, f.constraint_name, f.parent_schema, f.parent_table, "
        "f.column_name, f.referenced_column_name, c.data_type "
        f"FROM {_catalog(connection)} f LEFT JOIN duckdb_columns() c "
        "ON c.database_name = current_database() AND c.schema_name = f.child_schema "
        "AND c.table_name = f.child_table AND c.column_name = f.column_name "
        f"WHERE {where} ORDER BY f.child_schema, f.child_table, f.constraint_name, f.ordinal",
        args=args,
    ).fetchall()
    grouped: dict[tuple, dict[str, Any]] = defaultdict(lambda: dict(columns=[], ref_columns=[], types=[]))
    for child_schema, child_table, name, parent_schema, parent_table, column, ref_column, data_type in rows:
        fk = grouped[(child_schema, child_table, name)]
        fk.update(child=(child_schema, child_table), name=name, parent=(parent_schema, parent_table))
        fk["columns"].append(column)
        fk["ref_columns"].append(ref_column)
        fk["types"].append(data_type)
    cache[(where, args)] = result = list(grouped.values())
    return result


def _full_name(adapter, schema_table: tuple[str, str]) -> str:
    return adapter.make_full_table_name(*schema_table)


def _violation(adapter, fk: dict[str, Any], action: str) -> IntegrityError:
    text = _foreign_key_text(
        adapter,
        _full_name(adapter, fk["child"]),
        fk["name"],
        fk["columns"],
        _full_name(adapter, fk["parent"]),
        fk["ref_columns"],
    )
    return IntegrityError(f"{action}: a foreign key constraint fails {text}")


def _missing_parent_sql(adapter, fk: dict[str, Any], source: str) -> str:
    """SQL returning a row when a row of ``source`` (aliased v) refers to no parent row."""
    q = adapter.quote_identifier
    match = " AND ".join(f"p.{q(ref)} = v.{q(col)}" for col, ref in zip(fk["columns"], fk["ref_columns"]))
    not_null = " AND ".join(f"v.{q(col)} IS NOT NULL" for col in fk["columns"])
    return (
        f"SELECT 1 FROM {source} AS v WHERE {not_null} "
        f"AND NOT EXISTS (SELECT 1 FROM {_full_name(adapter, fk['parent'])} AS p WHERE {match}) LIMIT 1"
    )


def _check_values(connection, fk: dict[str, Any], keys: list[tuple]) -> None:
    """Raise if any of ``keys`` (values of the foreign-key columns) has no parent row."""
    adapter = connection.adapter
    q = adapter.quote_identifier
    casts = ", ".join(f"CAST(%s AS {data_type})" for data_type in fk["types"])
    columns = ", ".join(q(c) for c in fk["columns"])
    for start in range(0, len(keys), _BATCH):
        batch = keys[start : start + _BATCH]
        source = f"(VALUES {', '.join([f'({casts})'] * len(batch))}) AS v({columns})"
        # _missing_parent_sql aliases the source again; wrap it as a derived table
        sql = _missing_parent_sql(adapter, fk, f"(SELECT * FROM {source})")
        if connection.query(sql, args=list(itertools.chain.from_iterable(batch))).fetchone():
            raise _violation(adapter, fk, "Cannot add or update a child row")


def _is_singleton_reference(fk: dict[str, Any]) -> bool:
    """
    Whether ``fk`` refers to a singleton table.

    Its one column is hidden: inserts never name it, and its default, ``true``,
    matches the singleton table's one row. Such a row has a parent exactly when
    the singleton table has its row.
    """
    return fk["ref_columns"] == [SINGLETON_ATTRIBUTE]


def _check_singleton_row(connection, fk: dict[str, Any]) -> None:
    """Raise if the singleton table that ``fk`` refers to has no row."""
    adapter = connection.adapter
    if not connection.query(f"SELECT 1 FROM {_full_name(adapter, fk['parent'])} LIMIT 1").fetchone():
        raise _violation(adapter, fk, "Cannot add or update a child row")


def _child_foreign_keys(table) -> list[dict[str, Any]]:
    return _foreign_keys(table.connection, "f.child_schema = %s AND f.child_table = %s", (table.database, table.table_name))


def check_insert_rows(table, rows: list[dict[str, Any]]) -> None:
    """
    Check that the rows to insert refer to existing parent rows.

    Parameters
    ----------
    table : Table
        The table inserted into.
    rows : list[dict]
        Rows as ``Table`` prepares them, with keys ``names``, ``placeholders`` and
        ``values`` (encoded values, None where the placeholder is not ``%s``).
    """
    for fk in _child_foreign_keys(table):
        if _is_singleton_reference(fk):
            if rows:
                _check_singleton_row(table.connection, fk)
            continue
        keys = set()
        for row in rows:
            entry = dict(zip(row["names"], zip(row["placeholders"], row["values"])))
            key = []
            for column in fk["columns"]:
                placeholder, value = entry.get(column, (None, None))
                if placeholder != "%s" or value is None:
                    break  # NULL or default: not checked, as on the servers
                key.append(value)
            else:
                keys.add(tuple(key))
        if keys:
            _check_values(table.connection, fk, sorted(keys, key=repr))


def check_insert_query(table, fields: list[str], select_sql: str) -> None:
    """Check that the rows of an INSERT ... SELECT refer to existing parent rows."""
    for fk in _child_foreign_keys(table):
        if _is_singleton_reference(fk):
            if table.connection.query(f"SELECT 1 FROM ({select_sql}) AS v LIMIT 1").fetchone():
                _check_singleton_row(table.connection, fk)
        elif set(fk["columns"]) <= set(fields):  # columns left out are NULL or default
            if table.connection.query(_missing_parent_sql(table.adapter, fk, f"({select_sql})")).fetchone():
                raise _violation(table.adapter, fk, "Cannot add or update a child row")


def check_update(table, where: str, changes: dict[str, tuple[str, Any]]) -> None:
    """
    Check the foreign keys of a row that ``update1`` changes.

    Parameters
    ----------
    table : Table
        The table updated.
    where : str
        Condition selecting the row.
    changes : dict
        ``attribute -> (placeholder, value)`` for each updated attribute.
    """
    adapter = table.adapter
    q = adapter.quote_identifier
    for fk in _child_foreign_keys(table):
        if not set(fk["columns"]) & set(changes):
            continue
        current = table.connection.query(
            f"SELECT {', '.join(q(c) for c in fk['columns'])} FROM {table.full_table_name} WHERE {where}"
        ).fetchone()
        key = []
        for i, column in enumerate(fk["columns"]):
            placeholder, value = changes.get(column, ("%s", current[i] if current else None))
            if placeholder != "%s" or value is None:
                break
            key.append(value)
        else:
            _check_values(table.connection, fk, [tuple(key)])


def _parent_foreign_keys(table) -> list[dict[str, Any]]:
    """Recorded foreign keys of other tables that refer to ``table``."""
    return [
        fk
        for fk in _foreign_keys(
            table.connection, "f.parent_schema = %s AND f.parent_table = %s", (table.database, table.table_name)
        )
        if fk["child"] != (table.database, table.table_name)  # a table cannot refer to itself in DataJoint
    ]


def _referring_row_sql(adapter, fk: dict[str, Any], source: str) -> str:
    """SQL returning a row when a row of the child table refers to a row of ``source`` (aliased d)."""
    q = adapter.quote_identifier
    match = " AND ".join(f"d.{q(ref)} = c.{q(col)}" for col, ref in zip(fk["columns"], fk["ref_columns"]))
    return (
        f"SELECT 1 FROM {_full_name(adapter, fk['child'])} AS c WHERE EXISTS ("
        f"SELECT 1 FROM {source} AS d WHERE {match}) LIMIT 1"
    )


def _check_singleton_referenced(connection, fk: dict[str, Any]) -> None:
    """
    Raise if a row of the child table refers to the row of the singleton table that ``fk`` refers to.

    A replacing insert into a singleton table always overwrites its one row,
    whose hidden key inserts never name, so the referring rows are found
    through the row stored in the singleton table.
    """
    adapter = connection.adapter
    if connection.query(_referring_row_sql(adapter, fk, _full_name(adapter, fk["parent"]))).fetchone():
        raise _violation(adapter, fk, "Cannot delete or update a parent row")


def check_replace_rows(table, rows: list[dict[str, Any]]) -> None:
    """
    Raise if rows elsewhere refer to a row that ``insert(replace=True)`` would replace.

    A replacing insert deletes the old row before writing the new one, which the
    servers' foreign keys refuse when the old row is referenced; the in-memory
    backend refuses the same writes.

    Parameters
    ----------
    table : Table
        The table inserted into.
    rows : list[dict]
        Rows as ``Table`` prepares them (see ``check_insert_rows``).
    """
    adapter = table.adapter
    q = adapter.quote_identifier
    for fk in _parent_foreign_keys(table):
        if _is_singleton_reference(fk):
            if rows:
                _check_singleton_referenced(table.connection, fk)
            continue
        found: set[tuple] = set()
        for row in rows:
            entry = dict(zip(row["names"], zip(row["placeholders"], row["values"])))
            key = []
            for ref in fk["ref_columns"]:
                placeholder, value = entry.get(ref, (None, None))
                if placeholder != "%s" or value is None:
                    break  # a key attribute left out matches no existing row
                key.append(value)
            else:
                found.add(tuple(key))
        keys = sorted(found, key=repr)
        casts = ", ".join(f"CAST(%s AS {data_type})" for data_type in fk["types"])
        columns = ", ".join(q(ref) for ref in fk["ref_columns"])
        for start in range(0, len(keys), _BATCH):
            batch = keys[start : start + _BATCH]
            source = f"(SELECT * FROM (VALUES {', '.join([f'({casts})'] * len(batch))}) AS v({columns}))"
            sql = _referring_row_sql(adapter, fk, source)
            if table.connection.query(sql, args=list(itertools.chain.from_iterable(batch))).fetchone():
                raise _violation(adapter, fk, "Cannot delete or update a parent row")


def check_replace_query(table, fields: list[str], select_sql: str) -> None:
    """Raise if rows elsewhere refer to a row that an ``INSERT ... SELECT`` with replace would replace."""
    for fk in _parent_foreign_keys(table):
        if _is_singleton_reference(fk):
            if table.connection.query(f"SELECT 1 FROM ({select_sql}) AS v LIMIT 1").fetchone():
                _check_singleton_referenced(table.connection, fk)
        elif set(fk["ref_columns"]) <= set(fields):
            if table.connection.query(_referring_row_sql(table.adapter, fk, f"({select_sql})")).fetchone():
                raise _violation(table.adapter, fk, "Cannot delete or update a parent row")


def check_delete(table) -> None:
    """Raise if rows elsewhere refer to the rows that ``delete_quick`` would remove."""
    adapter = table.adapter
    q = adapter.quote_identifier
    for fk in _parent_foreign_keys(table):
        selected = ", ".join(q(ref) for ref in fk["ref_columns"])
        source = f"(SELECT {selected} FROM {table.full_table_name}{table.where_clause()})"
        if table.connection.query(_referring_row_sql(adapter, fk, source)).fetchone():
            raise _violation(adapter, fk, "Cannot delete or update a parent row")


def check_drop_table(connection, schema_name: str, table_name: str) -> None:
    """Raise if a table elsewhere refers to the table that ``drop_quick`` would remove."""
    for fk in _foreign_keys(connection, "f.parent_schema = %s AND f.parent_table = %s", (schema_name, table_name)):
        if fk["child"] != (schema_name, table_name):
            raise _violation(connection.adapter, fk, f"Cannot drop table {_full_name(connection.adapter, fk['parent'])}")


def check_drop_schema(connection, schema_name: str) -> None:
    """Raise if a table in another schema refers to a table of the schema to drop."""
    for fk in _foreign_keys(connection, "f.parent_schema = %s AND f.child_schema <> %s", (schema_name, schema_name)):
        raise _violation(connection.adapter, fk, f"Cannot drop schema {connection.adapter.quote_identifier(schema_name)}")
