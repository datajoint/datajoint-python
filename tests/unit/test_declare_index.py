"""Index declarations become separate CREATE INDEX statements on PostgreSQL (#1672)."""

import pytest

from datajoint.adapters import get_adapter
from datajoint.declare import declare

DEFINITION = """
item_id : int32
---
data = null : json
index(data.size:integer)
unique index(item_id, data.name:varchar(20))
index(item_id)
"""


@pytest.fixture
def index_ddl():
    *_, post_ddl = declare('"s"."indexed"', DEFINITION, {}, get_adapter("postgresql"))
    return [ddl for ddl in post_ddl if "INDEX" in ddl]


def test_json_path_index_keeps_the_expression(index_ddl):
    assert index_ddl[0].startswith('CREATE INDEX "idx_indexed_jsonb_extract_path_text_')
    assert index_ddl[0].endswith(""" ON "s"."indexed" (((jsonb_extract_path_text("data", 'size'))::bigint))""")


def test_index_mixing_columns_and_json_paths(index_ddl):
    assert index_ddl[1].startswith("CREATE UNIQUE INDEX ")
    assert index_ddl[1].endswith(""" ON "s"."indexed" ("item_id", ((jsonb_extract_path_text("data", 'name'))::varchar(20)))""")


def test_plain_column_index_is_unchanged(index_ddl):
    assert index_ddl[2] == 'CREATE INDEX "idx_indexed_item_id" ON "s"."indexed" ("item_id")'


@pytest.mark.parametrize("table", ["t", "_ephys_recording_probe_insertion"])
def test_expression_index_names_are_valid_and_distinct(table):
    adapter = get_adapter("postgresql")
    names = [
        adapter.create_index_ddl(f'"s"."{table}"', [expr]).split('"')[1]
        for expr in (
            "((jsonb_extract_path_text(\"data\", 'a'))::integer)",
            "((jsonb_extract_path_text(\"data\", 'b'))::integer)",
        )
    ]
    assert names[0] != names[1]
    for name in names:
        assert len(name) <= 63
        assert name.replace("_", "").isalnum()


# Index names on plain columns (#1825). PostgreSQL index names are unique within a
# schema and at most 63 characters long.

JOBS_INDEXES = (["status", "priority", "scheduled_time"], ["status", "completed_time", "duration"])


def _index_name(table, columns):
    return get_adapter("postgresql").create_index_ddl(f'"s"."{table}"', columns).split('"')[1]


@pytest.mark.parametrize(
    "table, columns, expected",
    [
        ("indexed", ["item_id"], "idx_indexed_item_id"),
        ("session", ["subject_id", "session_id"], "idx_session_subject_id_session_id"),
        ("~~session", ["status", "priority", "scheduled_time"], "idx_~~session_status_priority_scheduled_time"),
        # exactly 63 characters
        ("t" * 40, ["status", "priority"], "idx_" + "t" * 40 + "_status_priority"),
    ],
)
def test_index_names_that_fit_are_unchanged(table, columns, expected):
    assert _index_name(table, columns) == expected
    assert len(expected) <= 63


@pytest.mark.parametrize("n", [48, 49, 55, 61])
def test_jobs_index_names_on_long_tables_are_distinct(n):
    """The two jobs-table indexes used to get one name from 49 characters on."""
    table = "~~" + "x" * n
    names = [_index_name(table, columns) for columns in JOBS_INDEXES]
    assert names[0] != names[1]
    for name in names:
        assert len(name) <= 63
        assert name.startswith("idx_" + table[:20])


def test_long_column_lists_on_a_short_table_are_distinct():
    """Column lists that share their first 30 characters used to get one name."""
    shared = ["subject_id", "session_id", "scan_id"]  # "subject_id_session_id_scan_id_" is 30 characters
    names = [_index_name("scan", shared + [last]) for last in ("field_a", "field_b")]
    assert names == ["idx_scan_subject_id_session_id_scan_id_field_a", "idx_scan_subject_id_session_id_scan_id_field_b"]


def test_long_index_names_are_cut_with_a_hash():
    table = "~~" + "x" * 61
    name = _index_name(table, JOBS_INDEXES[0])
    assert len(name) == 63
    assert name[:54] == ("idx_" + table)[:54]
    assert name[54] == "_"
    assert all(c in "0123456789abcdef" for c in name[55:])
    # the hash covers the table name: tables that share the kept prefix get distinct names
    assert _index_name(table[:-1] + "y", JOBS_INDEXES[0]) != name


@pytest.mark.parametrize("n_columns", range(1, 12))
@pytest.mark.parametrize("table_length", [1, 30, 50, 63])
def test_index_names_never_exceed_63_and_are_deterministic(n_columns, table_length):
    table = "t" * table_length
    columns = [f"column_{i}" for i in range(n_columns)]
    name = _index_name(table, columns)
    assert len(name) <= 63
    assert name == _index_name(table, list(columns))
