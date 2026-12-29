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
        "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT * FROM t",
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


@pytest.fixture
def lance_root(tmp_path):
    """Properties and client of a directory Lance namespace on local disk."""
    if not hasattr(pytest.importorskip("daft_lance"), "write_lance"):
        pytest.skip("Lance namespace writes require daft-lance >= 0.6")
    import lance_namespace as ln

    props = {"root": str(tmp_path)}
    return props, ln.connect("dir", props)


def lance_rows(client, *table_id):
    import lance

    return lance.dataset(namespace_client=client, table_id=list(table_id)).to_table().to_pylist()


def lance_tables(client):
    import lance_namespace as ln

    return client.list_tables(ln.ListTablesRequest(id=[])).tables


def test_lance_namespace_script(lance_root):
    import lance
    import lance_namespace as ln

    props, client = lance_root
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


def test_qualified_name_prefers_the_current_catalog():
    """A namespace of the current catalog is searched before a catalog alias."""
    home = daft.Catalog.from_pydict({"sink.results": {"id": [100]}}, name="home")
    sink = daft.Catalog.from_pydict({}, name="sink")
    with daft.Session() as s:
        s.attach_catalog(home)
        s.attach_catalog(sink)
        s.sql("USE home")

        # The name already denotes home's table, so CREATE does not make a second one.
        for statement in ["CREATE TABLE sink.results AS SELECT 1 AS id", "CREATE TABLE sink.results (id BIGINT)"]:
            with pytest.raises(Exception, match="Table with name sink.results already exists"):
                s.sql(statement)
        assert s.sql("CREATE TABLE IF NOT EXISTS sink.results AS SELECT 1 AS id") is None
        assert sink.list_tables() == []

        s.sql("INSERT INTO sink.results SELECT 2 AS id")
        assert s.sql("SELECT * FROM sink.results ORDER BY id").to_pydict() == {"id": [2, 100]}
        assert s.get_table("sink.results").read().count_rows() == 2
        assert home.get_table("sink.results").read().sort("id").to_pydict() == {"id": [2, 100]}
        assert sink.list_tables() == []

        # A name the current catalog does not hold falls through to the alias.
        result = s.sql("""
            CREATE TABLE sink.other AS SELECT 1 AS id;
            INSERT INTO sink.other SELECT 3 AS id;
            SELECT * FROM sink.other ORDER BY id;
        """)
        assert result.to_pydict() == {"id": [1, 3]}
        assert sink.get_table("other").read().sort("id").to_pydict() == {"id": [1, 3]}
        assert home.list_tables() == [daft.catalog.Identifier("sink", "results")]


def test_use_selects_the_catalog_a_qualified_name_reads():
    home = daft.Catalog.from_pydict({"sink.results": {"id": [100]}}, name="home")
    sink = daft.Catalog.from_pydict({}, name="sink")
    with daft.Session() as s:
        s.attach_catalog(home)
        s.attach_catalog(sink)

        result = s.sql("""
            USE sink;
            CREATE TABLE sink.results AS SELECT 1 AS id;
            INSERT INTO sink.results SELECT 3 AS id;
            SELECT * FROM sink.results ORDER BY id;
        """)
        assert result.to_pydict() == {"id": [1, 3]}
        assert sink.get_table("results").read().sort("id").to_pydict() == {"id": [1, 3]}
        assert s.sql("SELECT * FROM results ORDER BY id").to_pydict() == {"id": [1, 3]}
        assert home.get_table("sink.results").read().to_pydict() == {"id": [100]}

        # Back in home the same name is home's namespace again. Three parts name either table.
        s.sql("USE home; INSERT INTO sink.results SELECT 2 AS id; INSERT INTO home.sink.results SELECT 4 AS id")
        assert s.sql("SELECT * FROM sink.results ORDER BY id").to_pydict() == {"id": [2, 4, 100]}
        assert sink.get_table("results").read().count_rows() == 2

        # USE home.sink sets the namespace, so the bare name reaches the same table.
        s.sql("USE home.sink; INSERT INTO results SELECT 5 AS id")
        assert s.sql("SELECT COUNT(*) AS n FROM results").to_pydict() == {"n": [4]}
        assert s.sql("SELECT COUNT(*) AS n FROM home.sink.results").to_pydict() == {"n": [4]}
        with pytest.raises(Exception, match="Table with name other.missing not found"):
            s.sql("INSERT INTO other.missing SELECT 1 AS id")


def test_create_table_refuses_a_name_that_resolves_elsewhere(session):
    session.sql("USE mem.examples; CREATE TEMP TABLE t AS SELECT 1 AS x")
    with pytest.raises(Exception, match="Table with name t already exists"):
        session.sql("CREATE TABLE t AS SELECT 2 AS x")
    assert session.sql("CREATE TABLE IF NOT EXISTS t AS SELECT 2 AS x") is None
    assert not session.get_catalog("mem").has_table("examples.t")
    assert session.sql("SELECT * FROM t").to_pydict() == {"x": [1]}

    # A qualified name skips temporary tables for every statement.
    session.sql("CREATE TABLE examples.t AS SELECT 3 AS x; INSERT INTO examples.t SELECT 4 AS x")
    assert session.sql("SELECT * FROM mem.examples.t ORDER BY x").to_pydict() == {"x": [3, 4]}
    with pytest.raises(Exception, match="already exists"):
        session.sql("CREATE TABLE mem.examples.t AS SELECT 5 AS x")
    with pytest.raises(Exception, match="Catalog with name missing not found"):
        session.sql("CREATE TABLE missing.examples.t AS SELECT 5 AS x")


def test_lance_alias_matching_a_namespace(lance_root):
    props, client = lance_root
    home = daft.Catalog.from_pydict({"sink.results": {"id": [100]}}, name="home")
    with daft.Session() as s:
        s.attach_catalog(home)
        s.attach_catalog(daft.Catalog.from_lance("dir", props), alias="sink")
        s.sql("USE home")
        with pytest.raises(Exception, match="Table with name sink.results already exists"):
            s.sql("CREATE TABLE sink.results AS SELECT 1 AS id")
        assert s.sql("CREATE TABLE IF NOT EXISTS sink.results AS SELECT 1 AS id") is None
        s.sql("INSERT INTO sink.results SELECT 2 AS id")
        assert s.sql("SELECT * FROM sink.results ORDER BY id").to_pydict() == {"id": [2, 100]}
        assert lance_tables(client) == []

        # A table home does not hold is created in Lance, and later statements find it there.
        s.sql("CREATE TABLE sink.other AS SELECT 1 AS id; INSERT INTO sink.other SELECT 3 AS id")
        assert s.sql("SELECT * FROM sink.other ORDER BY id").to_pydict() == {"id": [1, 3]}
        assert lance_tables(client) == ["other"]

        s.sql("USE sink; CREATE TABLE sink.results AS SELECT 1 AS id; INSERT INTO sink.results SELECT 2 AS id")
        assert s.sql("SELECT * FROM sink.results ORDER BY id").to_pydict() == {"id": [1, 2]}
    assert sorted(lance_rows(client, "results"), key=lambda row: row["id"]) == [{"id": 1}, {"id": 2}]
    assert sorted(lance_rows(client, "other"), key=lambda row: row["id"]) == [{"id": 1}, {"id": 3}]
    assert home.get_table("sink.results").read().sort("id").to_pydict() == {"id": [2, 100]}


@daft.func
def fail_on_two(x: int) -> int:
    if x == 2:
        raise ValueError("deliberate failure")
    return x


FAILING_CTAS = "CREATE TABLE {} retry AS SELECT fail_on_two(id) AS value FROM source"
VALID_CTAS = "CREATE TABLE {} retry AS SELECT id AS value FROM source"


@pytest.mark.parametrize("clause", ["", "IF NOT EXISTS"])
def test_failed_ctas_leaves_no_memory_table(session, clause):
    session.sql("USE mem.examples")
    session.attach_view(daft.from_pydict({"id": [1, 2, 3]}), "source")
    session.attach_function(fail_on_two, "fail_on_two")
    with pytest.raises(Exception, match="deliberate failure"):
        session.sql(FAILING_CTAS.format(clause))
    assert not session.has_table("retry")
    assert session.get_catalog("mem").list_tables("examples.retry") == []

    assert session.sql(VALID_CTAS.format(clause)) is None
    assert session.sql("SELECT * FROM retry ORDER BY value").to_pydict() == {"value": [1, 2, 3]}
    assert session.sql(VALID_CTAS.format("IF NOT EXISTS")) is None
    assert session.sql("SELECT COUNT(*) AS n FROM retry").to_pydict() == {"n": [3]}
    with pytest.raises(Exception, match="already exists"):
        session.sql(VALID_CTAS.format(""))


@pytest.mark.parametrize("clause", ["", "IF NOT EXISTS"])
def test_failed_ctas_leaves_no_lance_table(lance_root, clause):
    props, client = lance_root
    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", props), alias="sink")
        s.attach_function(fail_on_two, "fail_on_two")
        s.attach_view(daft.from_pydict({"id": [1, 2, 3]}), "source")
        with pytest.raises(Exception, match="deliberate failure"):
            s.sql(FAILING_CTAS.format(clause))
        assert not s.has_table("retry")
        assert lance_tables(client) == []

        assert s.sql(VALID_CTAS.format(clause)) is None
        assert s.sql("SELECT * FROM retry ORDER BY value").to_pydict() == {"value": [1, 2, 3]}
        assert s.sql(VALID_CTAS.format("IF NOT EXISTS")) is None
        with pytest.raises(Exception, match="already exists"):
            s.sql(VALID_CTAS.format(""))
        assert s.sql("CREATE TABLE none AS SELECT id FROM source WHERE id > 3") is None
        assert s.sql("SELECT * FROM none").to_pydict() == {"id": []}
    assert sorted(row["value"] for row in lance_rows(client, "retry")) == [1, 2, 3]
    assert lance_rows(client, "none") == []


def test_or_replace_view_keeps_tables():
    with daft.Session() as s:
        s.sql("CREATE TEMP TABLE tmp AS SELECT 1 AS id")
        s.attach_table(daft.Table.from_pydict("attached", {"id": [2]}), "attached")
        for name in ["tmp", "attached"]:
            with pytest.raises(Exception, match=f"Cannot replace {name} with a view because it is a table"):
                s.sql(f"CREATE OR REPLACE VIEW {name} AS SELECT 5 AS id")
            with pytest.raises(Exception, match="already exists"):
                s.sql(f"CREATE VIEW {name} AS SELECT 5 AS id")
        assert s.sql("SELECT * FROM tmp").to_pydict() == {"id": [1]}
        assert s.sql("SELECT * FROM attached").to_pydict() == {"id": [2]}
        s.sql("INSERT INTO tmp SELECT 3 AS id")
        assert s.sql("SELECT * FROM tmp ORDER BY id").to_pydict() == {"id": [1, 3]}

        # Views are still replaced, whether SQL or the DataFrame API created them.
        s.attach_view(daft.from_pydict({"id": [7]}), "frame")
        s.sql("CREATE VIEW v AS SELECT 8 AS id")
        for name in ["frame", "v"]:
            assert s.sql(f"CREATE OR REPLACE VIEW {name} AS SELECT 9 AS id") is None
            assert s.sql(f"SELECT * FROM {name}").to_pydict() == {"id": [9]}
