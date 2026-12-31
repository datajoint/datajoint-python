"""
A diagram whose context lacks the table classes names its nodes ``schema.table``,
unquoted, and renders the same on every backend.

On PostgreSQL, whose quoted names are ``"schema"."table"``, such a diagram used
to raise a KeyError (#1535), then to fail in Graphviz or to render the pieces of
each name as separate nodes (#1692).
"""

import html
import re
import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_noctx_{backend}_{test_id}"[:64]
    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass


def test_diagram_renders_without_context(schema_by_backend):
    """With an empty context, nodes keep raw table names; rendering must still
    succeed (no KeyError) on both backends."""
    if not dj.diagram.diagram_active:
        pytest.skip("networkx/pydot not available")

    @schema_by_backend
    class Master(dj.Manual):
        definition = "master_id : int32"

        class Part(dj.Part):
            definition = "-> master\npart_id : int32"

    # Empty context => class-name resolution fails => raw table-name nodes.
    dot = dj.Diagram(schema_by_backend, context={}).make_dot()
    names = [n.get_name() for n in dot.get_nodes()]
    # The master's table appears as a node (by raw table name).
    assert any("master" in n.lower() for n in names), f"master node missing; nodes={names}"


@pytest.fixture
def pipeline(connection_by_backend, request):
    """
    The example of #1692 and a computed table with a part, in a schema whose name ends in ``request.param``.

    A dict, so that no test function has the classes among its variables, where a diagram would find them.
    """
    if not dj.diagram.diagram_active:
        pytest.skip("networkx/pydot not available")
    ending = getattr(request, "param", "")
    schema = dj.Schema(f"djtest_dot_{str(int(time.time() * 1000))[-8:]}{ending}", connection=connection_by_backend)

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Trial(dj.Part):
            definition = """
            -> master
            trial_id : int32
            """

    @schema
    class ProcessedData(dj.Entry):
        definition = """
        -> Session.Trial
        ---
        value : float64
        """

    @schema
    class Summary(dj.Compute):
        definition = """
        -> ProcessedData
        """

        class Item(dj.Part):
            definition = """
            -> master
            item_id : int32
            """

    yield dict(schema=schema, Session=Session, ProcessedData=ProcessedData, Summary=Summary)
    schema.drop(prompt=False)


TABLES = ["session", "session__trial", "processed_data", "__summary", "__summary__item"]
EDGES = [
    ("session", "session__trial"),
    ("session__trial", "processed_data"),
    ("processed_data", "__summary"),
    ("__summary", "__summary__item"),
]


def _drawn(svg, kind):
    """The titles and the texts of the ``kind`` elements ("node", "edge" or "cluster") of an SVG image."""
    groups = re.findall(rf'<g id="[^"]*" class="{kind}">(.*?)</g>\n(?=<|$)', svg, re.S)
    titles = [html.unescape(t) for g in groups for t in re.findall(r"<title>(.*?)</title>", g)]
    texts = [html.unescape(t) for g in groups for t in re.findall(r"<text[^>]*>(.*?)</text>", g)]
    return sorted(titles), sorted(texts)


def _check_rendering(diagram, schema_name):
    """The rendered image and the clusters of ``diagram`` hold the pipeline's tables under their unquoted names."""
    names = sorted(f"{schema_name}.{table}" for table in TABLES)
    svg = diagram._repr_svg_()
    assert _drawn(svg, "node") == (names, names)
    assert _drawn(svg, "edge")[0] == sorted(f"{schema_name}.{u}->{schema_name}.{v}" for u, v in EDGES)
    clusters, cluster_labels = _drawn(svg, "cluster")
    assert len(clusters) == 3 and cluster_labels == [schema_name]  # the schema and two master-part groups

    (schema_cluster,) = diagram.make_dot().get_subgraphs()
    groups = {
        frozenset(n.get_name() for n in c.get_nodes()) for c in schema_cluster.get_subgraphs() if "entity" in c.get_name()
    }
    assert groups == {
        frozenset(f'"{schema_name}.{table}"' for table in ("session", "session__trial")),
        frozenset(f'"{schema_name}.{table}"' for table in ("__summary", "__summary__item")),
    }
    assert [n.get_name() for n in schema_cluster.get_nodes()] == [f'"{schema_name}.processed_data"']


def test_cascade_renders_by_table_name(pipeline):
    diagram = pipeline["Session"]().cascade()
    _check_rendering(diagram, pipeline["schema"].database)


def test_trace_renders_by_table_name(pipeline):
    diagram = pipeline["Summary"]().trace()
    _check_rendering(diagram, pipeline["schema"].database)


# a hyphen and characters special in HTML; Graphviz's newline escape and a last backslash
@pytest.mark.parametrize("pipeline", ["", "-a<b>&c", "\\n\\"], indirect=True)
def test_empty_context_renders_by_table_name(pipeline, tmp_path):
    diagram = dj.Diagram(pipeline["schema"], context={})
    schema_name = pipeline["schema"].database
    if "\\" not in schema_name:
        _check_rendering(diagram, schema_name)
    else:  # Graphviz shows a node id's backslash doubled in the title; the text is the name
        names = sorted(f"{schema_name}.{table}" for table in TABLES)
        assert _drawn(diagram._repr_svg_(), "node")[1] == names
        assert _drawn(diagram._repr_svg_(), "cluster")[1] == [schema_name]
    diagram.save(str(tmp_path / "diagram.png"))
    assert (tmp_path / "diagram.png").read_bytes().startswith(b"\x89PNG")


def test_part_is_not_grouped_with_its_collapsed_schema(pipeline):
    """A collapsed schema is drawn under the schema's name, the prefix of the names of the tables still shown."""
    schema = pipeline["schema"]
    diagram = dj.Diagram(schema, context={}).collapse()
    diagram._expanded_nodes = {pipeline["Session"].Trial.full_table_name}
    nodes, _ = _drawn(diagram._repr_svg_(), "node")
    assert nodes == [schema.database, f"{schema.database}.session__trial"]
    assert "cluster_entity_" not in diagram.make_dot().to_string()
    assert "subgraph entity_" not in diagram.make_mermaid()


def test_mermaid_names_tables_without_quotes(pipeline):
    schema_name = pipeline["schema"].database
    mermaid = dj.Diagram(pipeline["schema"], context={}).make_mermaid()
    assert f'{schema_name}_session["{schema_name}.session"]:::manual' in mermaid
    assert f'{schema_name}___summary(["{schema_name}.__summary"]):::computed' in mermaid
    assert f"{schema_name}_session --> {schema_name}_session__trial" in mermaid
    assert mermaid.count("subgraph entity_") == 2
    assert "`" not in mermaid and '""' not in mermaid


def test_mermaid_ids_are_distinct(connection_by_backend):
    """``lab.mouse_weight`` and ``lab_mouse.weight``, or a table and a schema, do not share a Mermaid id."""
    lab = f"djtest_ids_{str(int(time.time() * 1000))[-8:]}"
    schemas = [dj.Schema(name, connection=connection_by_backend) for name in (lab, f"{lab}_mouse")]

    def declare(schema, name, definition):
        schema(type(name, (dj.Entry,), {"definition": definition}))

    try:
        declare(schemas[0], "Mouse", "mouse_id : int32")
        declare(schemas[0], "MouseWeight", "weight_id : int32")
        declare(schemas[1], "Weight", "other_id : int32")
        diagram = dj.Diagram(schemas[0], context={}) + dj.Diagram(schemas[1], context={})
        mermaid = diagram.make_mermaid()
        ids = re.findall(r"^ +(?:subgraph )?(\w+)\[", mermaid, re.M)
        assert len(ids) == len(set(ids)) == 5, mermaid  # two schemas and three tables
        for name in (f"{lab}.mouse", f"{lab}.mouse_weight", f"{lab}_mouse.weight"):
            assert mermaid.count(f'["{name}"]') == 1
    finally:
        for schema in schemas:
            schema.drop(prompt=False)
