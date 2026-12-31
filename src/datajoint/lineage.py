"""
Lineage management for semantic matching in DataJoint.

Lineage identifies the origin of an attribute - where it was first defined.
It is represented as a string in the format: schema_name.table_name.attribute_name

Semantic matching is applied to all binary operations that match attributes by name:
- Join (A * B): matches on homologous namesakes
- Restriction (A & B, A - B): matches on homologous namesakes
- Aggregation (A.aggr(B, ...)): requires homologous namesakes for grouping
- Union (A + B): matches primary keys, whose attributes should be homologous

If namesake attributes have different lineages (including either being None),
a join, restriction or aggregation raises a DataJointError. A union issues a
FutureWarning and returns its result unchanged; a later release will raise an error.

If the ~lineage table doesn't exist for a schema, a warning is issued and
semantic checking is disabled for operations involving that schema.

The ~lineage table stores lineage information for each schema, populated at table
declaration time. Use schema.rebuild_lineage() to restore lineage for legacy schemas.
"""

import logging

from .errors import DataJointError

# Jobs tables are named ``~~`` + the name of their table, without its tier prefix (see jobs.Job)
JOBS_TABLE_PREFIX = "~~"

logger = logging.getLogger(__name__.split(".")[0])


def ensure_lineage_table(connection, database):
    """
    Create the ~lineage table in the schema if it doesn't exist.

    Also creates the ``~gc_mark`` table that garbage collection keeps its
    labels in.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.
    """
    adapter = connection.adapter

    # Build fully qualified table name
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    # Build column definitions using adapter
    columns = [
        adapter.format_column_definition("table_name", "VARCHAR(64)", nullable=False, comment="table name within the schema"),
        adapter.format_column_definition("attribute_name", "VARCHAR(64)", nullable=False, comment="attribute name"),
        adapter.format_column_definition("lineage", "VARCHAR(255)", nullable=False, comment="origin: schema.table.attribute"),
    ]

    # Build PRIMARY KEY using adapter
    pk_cols = adapter.quote_identifier("table_name") + ", " + adapter.quote_identifier("attribute_name")
    pk_clause = f"PRIMARY KEY ({pk_cols})"

    sql = (
        f"CREATE TABLE IF NOT EXISTS {lineage_table} (\n"
        + ",\n".join(columns + [pk_clause])
        + f"\n) {adapter.table_options_clause()}"
    )

    connection.query(sql)

    # The garbage collection label table is created with ~lineage.
    from .gc_lock import ensure_gc_mark_table

    ensure_gc_mark_table(connection, database)


def lineage_table_exists(connection, database):
    """
    Check if the ~lineage table exists in the schema.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.

    Returns
    -------
    bool
        True if the table exists, False otherwise.
    """
    try:
        result = connection.query(connection.adapter.get_table_info_sql(database, "~lineage")).fetchone()
        return result is not None
    except Exception:
        # Schema or catalog query may fail on some backends
        return False


def get_lineage(connection, database, table_name, attribute_name):
    """
    Get the lineage for an attribute from the ~lineage table.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.
    table_name : str
        The table name.
    attribute_name : str
        The attribute name.

    Returns
    -------
    str or None
        The lineage string, or None if not found.
    """
    if not lineage_table_exists(connection, database):
        return None

    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    result = connection.query(
        f"""
        SELECT lineage FROM {lineage_table}
        WHERE table_name = %s AND attribute_name = %s
        """,
        args=(table_name, attribute_name),
    ).fetchone()
    return result[0] if result else None


def get_table_lineages(connection, database, table_name):
    """
    Get all lineages for a table from the ~lineage table.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.
    table_name : str
        The table name.

    Returns
    -------
    dict[str, str]
        Dict mapping attribute names to lineage strings.
    """
    if not lineage_table_exists(connection, database):
        return {}

    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    results = connection.query(
        f"""
        SELECT attribute_name, lineage FROM {lineage_table}
        WHERE table_name = %s
        """,
        args=(table_name,),
    ).fetchall()
    return {row[0]: row[1] for row in results}


def get_schema_lineages(connection, database):
    """
    Get all lineages for a schema from the ~lineage table.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.

    Returns
    -------
    dict[str, str]
        Dict mapping 'schema.table.attribute' to its lineage.
    """
    if not lineage_table_exists(connection, database):
        return {}

    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    results = connection.query(
        f"""
        SELECT table_name, attribute_name, lineage FROM {lineage_table}
        """,
    ).fetchall()

    return {f"{database}.{table}.{attr}": lineage for table, attr, lineage in results}


def insert_lineages(connection, database, entries):
    """
    Insert multiple lineage entries in the ~lineage table as a single transaction.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.
    entries : list[tuple[str, str, str]]
        List of (table_name, attribute_name, lineage) tuples.
    """
    if not entries:
        return
    ensure_lineage_table(connection, database)
    _write_lineages(connection, database, entries)


def _write_lineages(connection, database, entries):
    """Upsert lineage entries into an existing ~lineage table, in one statement."""
    if not entries:
        return
    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    # Build backend-agnostic upsert statement
    columns = ["table_name", "attribute_name", "lineage"]
    primary_key = ["table_name", "attribute_name"]

    sql = adapter.upsert_on_duplicate_sql(
        lineage_table,
        columns,
        primary_key,
        len(entries),
    )

    # Flatten the entries into a single args tuple
    args = tuple(val for entry in entries for val in entry)

    connection.query(sql, args=args)


def delete_table_lineages(connection, database, table_name):
    """
    Delete all lineage entries for a table.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.
    table_name : str
        The table name.
    """
    if not lineage_table_exists(connection, database):
        return

    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    connection.query(
        f"""
        DELETE FROM {lineage_table}
        WHERE table_name = %s
        """,
        args=(table_name,),
    )


def compute_schema_lineage(connection, database):
    """
    Derive the lineage of every key attribute in a schema from its primary and foreign keys.

    Reads the keys through the backend adapter, as ``Dependencies.load`` does, so it works on
    MySQL and PostgreSQL alike. Writes nothing.

    A primary-key attribute that no foreign key brings in originates in its own table. An
    attribute brought in by a foreign key takes the lineage of the attribute it references: for a
    parent in the same schema, that lineage is derived here; for a parent in another schema, it is
    read from that schema's ``~lineage`` table. These are the entries that declaring the tables
    writes, including the entries for the key of each jobs table (``~~name``).

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.

    Returns
    -------
    list[tuple[str, str, str]]
        Sorted ``(table_name, attribute_name, lineage)`` entries.

    Raises
    ------
    DataJointError
        If a referenced attribute in another schema has no lineage entry.
    """
    adapter = connection.adapter
    schemas_list = adapter.quote_string(database)
    # Both PyMySQL and psycopg use %s placeholders, so % is written as %%
    like_pattern = "'~%%'"

    # table -> primary-key columns. Jobs tables (``~~name``) are included: declaring a Compute or
    # Ingest table declares its jobs table too, and that writes lineage entries for the jobs
    # table's key, so a rebuild writes them back. A jobs table has no foreign keys, so each of its
    # key attributes originates in the jobs table itself. Other tables whose names start with
    # ``~`` (``~lineage``, and tables left by DataJoint 0.14) get no entries.
    pk_columns = {}
    for full_name, col in connection.query(adapter.load_primary_keys_sql(schemas_list, "'~lineage'")):
        _, table = adapter.split_full_table_name(full_name)
        if table.startswith("~") and not table.startswith(JOBS_TABLE_PREFIX):
            continue
        pk_columns.setdefault(table, set()).add(col)

    # (table, column) -> (parent_schema, parent_table, parent_column)
    fk_map = {}
    for row in connection.query(adapter.load_foreign_keys_sql(schemas_list, like_pattern), as_dict=True):
        row = {k.lower(): v for k, v in row.items()}
        child_schema, child_table = adapter.split_full_table_name(row["referencing_table"])
        # The query also returns the foreign keys that other schemas hold on this one
        if child_schema == database:
            ref_schema, ref_table = adapter.split_full_table_name(row["referenced_table"])
            fk_map[(child_table, row["column_name"])] = (ref_schema, ref_table, row["referenced_column_name"])

    lineage_cache = {}

    def resolve_lineage(table, col):
        """Resolve the lineage of one attribute, following foreign keys to its origin."""
        if (table, col) in lineage_cache:
            return lineage_cache[(table, col)]
        if (table, col) in fk_map:
            parent_schema, parent_table, parent_col = fk_map[(table, col)]
            if parent_schema == database:
                lineage = resolve_lineage(parent_table, parent_col)
            else:
                lineage = get_lineage(connection, parent_schema, parent_table, parent_col)
                if not lineage:
                    raise DataJointError(
                        f"Cannot rebuild lineage for `{database}`.`{table}`: "
                        f"referenced attribute `{parent_schema}`.`{parent_table}`.`{parent_col}` "
                        f"has no lineage. Rebuild lineage for schema `{parent_schema}` first."
                    )
        else:
            lineage = f"{database}.{table}.{col}"
        lineage_cache[(table, col)] = lineage
        return lineage

    # As at declaration: every primary-key attribute, and every attribute a foreign key brings in,
    # except the hidden attribute that references a singleton table
    key_attributes = {(table, col) for table, cols in pk_columns.items() for col in cols}
    key_attributes |= {(table, col) for table, col in fk_map if not col.startswith("_")}
    for table, col in key_attributes:
        resolve_lineage(table, col)

    return sorted((table, col, lineage) for (table, col), lineage in lineage_cache.items())


def rebuild_schema_lineage(connection, database):
    """
    Rebuild the ~lineage table for all tables in a schema.

    Derives the lineage of every key attribute from the schema's primary and
    foreign keys (see ``compute_schema_lineage``) and replaces the entries of
    the ``~lineage`` table with them. Use this to restore lineage after
    corruption, for schemas that predate the lineage system, or after a
    schema is renamed.

    Upstream schemas (referenced through cross-schema foreign keys) must
    have their lineage rebuilt first. If a referenced attribute in another
    schema has no lineage entry, a DataJointError is raised. The old entries
    are replaced in one transaction, only after all new entries are derived,
    so a failed rebuild leaves them unchanged.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema/database name.

    Returns
    -------
    list[tuple[str, str, str]]
        The ``(table_name, attribute_name, lineage)`` entries written.

    Raises
    ------
    DataJointError
        If a referenced attribute in another schema has no lineage entry.
    """
    # Created before the transaction: on MySQL, CREATE TABLE ends an open transaction
    ensure_lineage_table(connection, database)
    entries = compute_schema_lineage(connection, database)

    adapter = connection.adapter
    lineage_table = f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"

    def replace():
        connection.query(f"DELETE FROM {lineage_table}")
        _write_lineages(connection, database, entries)

    if connection.in_transaction:
        replace()
    else:
        with connection.transaction:
            replace()
    return entries
