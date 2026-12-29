from __future__ import annotations

import pytest

import daft


@pytest.fixture
def session():
    with daft.Session() as sess:
        sess.attach_catalog(daft.Catalog.from_pydict({}, name="mem"))
        sess.create_namespace("examples")
        yield sess


def test_script_with_catalog_and_views(session):
    result = session.sql("""
        USE mem.examples;
        CREATE TEMPORARY VIEW source_rows AS
            WITH vals AS (SELECT 3 AS n) SELECT n, 'a;b' AS label FROM vals;
        -- A semicolon in a comment ; doesn't end the query.
        CREATE TABLE dest AS SELECT * FROM source_rows;
        INSERT INTO dest (label, n)
            WITH vals AS (SELECT 4 AS x) SELECT 'c' AS item, x FROM vals;
        INSERT INTO dest SELECT n + 2 AS other, label FROM source_rows;
        SELECT * FROM mem.examples.dest ORDER BY n;
    """)
    assert result.to_pydict() == {"n": [3, 4, 5], "label": ["a;b", "c", "a;b"]}
    assert session.sql("CREATE TABLE IF NOT EXISTS dest AS SELECT 9 AS n") is None
    assert session.sql("SELECT COUNT(*) AS total FROM dest").to_pydict() == {"total": [3]}


def test_view_is_lazy_and_scoped(session):
    session.attach_view(daft.from_pydict({"x": [1, 2]}), "rows_in")
    assert session.sql("CREATE VIEW v AS SELECT x + 1 AS y FROM rows_in") is None
    assert "Project" in session.sql("SELECT * FROM v")._builder.pretty_print()
    with pytest.raises(Exception, match="already exists"):
        session.sql("CREATE VIEW v AS SELECT 0 AS y")
    assert session.sql("CREATE OR REPLACE TEMP VIEW v AS SELECT 7 AS y") is None
    assert session.sql("SELECT * FROM v").to_pydict() == {"y": [7]}
    with pytest.raises(Exception, match="Table not found"):
        daft.Session().sql("SELECT * FROM v")
    with pytest.raises(Exception, match="cannot modify"):
        session.sql("INSERT INTO v SELECT 1 AS y")


def test_script_failure_boundaries(session):
    with pytest.raises(Exception, match="Unsupported SQL|Invalid operation|SQL error"):
        session.sql("CREATE TABLE t AS SELECT 1 AS x; SELECT * FROM")
    assert not session.has_table("t")
    with pytest.raises(Exception, match="Table not found"):
        session.sql("CREATE TABLE t AS SELECT 1 AS x; SELECT * FROM missing; INSERT INTO t SELECT 2 AS x")
    assert session.sql("SELECT * FROM t").to_pydict() == {"x": [1]}


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO t SELECT 2 AS a",
        "INSERT INTO t (a, a) SELECT 2 AS x, 3 AS y",
        "INSERT INTO t (a, other) SELECT 2 AS x, 3 AS y",
        "INSERT OVERWRITE TABLE t SELECT 2 AS a, 3 AS b",
        "INSERT INTO t SELECT 2 AS a, 3 AS b RETURNING *",
        "CREATE MATERIALIZED VIEW v AS SELECT * FROM t",
        "CREATE VIEW mem.v AS SELECT * FROM t",
        "CREATE TABLE extra (a BIGINT) AS SELECT 1 AS a",
    ],
)
def test_unsupported_write_does_not_change_data(session, statement):
    session.sql("CREATE TABLE t AS SELECT 0 AS a, 1 AS b")
    with pytest.raises(Exception, match="Unsupported SQL|Invalid operation|SQL error"):
        session.sql(statement)
    assert session.sql("SELECT * FROM t").to_pydict() == {"a": [0], "b": [1]}


def test_final_query_and_statement_scope(session):
    assert session.sql("SELECT 1; SELECT 2 AS n").to_pydict() == {"n": [2]}
    with pytest.raises(Exception, match="Table not found"):
        session.sql("WITH c AS (SELECT 1 AS n) SELECT * FROM c; SELECT * FROM c")


def test_lance_namespace_script(tmp_path):
    if not hasattr(pytest.importorskip("daft_lance"), "write_lance"):
        pytest.skip("Lance namespace writes require daft-lance >= 0.6")
    import lance
    import lance_namespace as ln

    props = {"root": str(tmp_path)}
    client = ln.connect("dir", props)
    client.create_namespace(ln.CreateNamespaceRequest(id=["analytics"]))
    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", props, ["analytics"]), alias="store")
        result = s.sql("""
            USE store;
            CREATE TEMP VIEW totals AS SELECT 4 AS part, 'left' AS label;
            CREATE TABLE store.results AS SELECT * FROM totals;
            INSERT INTO results (label, part) SELECT 'right' AS tag, part + 1 AS idx FROM totals;
            SELECT * FROM results ORDER BY part;
        """)
        assert result.to_pydict() == {"part": [4, 5], "label": ["left", "right"]}
        assert s.sql("SHOW TABLES").to_pydict()["table"] == ["results"]

    saved = lance.dataset(namespace_client=client, table_id=["analytics", "results"])
    assert saved.to_table().to_pydict() == {"part": [4, 5], "label": ["left", "right"]}


def test_temp_table_is_materialized_without_catalog():
    with daft.Session() as s:
        s.sql("""
            CREATE VIEW original AS SELECT 3 AS n;
            CREATE TEMP TABLE cache AS SELECT * FROM original;
            CREATE TEMP TABLE IF NOT EXISTS cache AS SELECT 0 AS n;
            INSERT INTO cache SELECT 4 AS n;
        """)
        assert s.sql("SELECT * FROM cache ORDER BY n").to_pydict() == {"n": [3, 4]}
        assert s.current_catalog() is None
        with pytest.raises(Exception, match="already exists"):
            s.sql("CREATE TEMP TABLE cache AS SELECT 7 AS n")
    assert not daft.Session().has_table("cache")
