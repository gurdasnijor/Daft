from __future__ import annotations

import json

import pytest

import daft
from daft import Catalog, Session
from daft.catalog import Identifier

DEFINITION = "daft.mv.definition"

# Set by a test to make the UDF below fail on that value.
FAIL_ON: set[int] = set()
CALLS: list[int] = []


@daft.func
def tag(x: int) -> str:
    CALLS.append(x)
    if x in FAIL_ON:
        raise ValueError(f"tag failed on {x}")
    return f"row-{x}"


@pytest.fixture(autouse=True)
def reset_udf_state():
    FAIL_ON.clear()
    CALLS.clear()


@pytest.fixture(params=["memory", "lance"])
def sess(request, tmp_path):
    """A session whose current catalog `home` is a memory catalog or a Lance directory namespace on local disk."""
    if request.param == "lance":
        pytest.importorskip("daft_lance")
        home = Catalog.from_lance("dir", {"root": str(tmp_path / "home")})
    else:
        home = Catalog.from_pydict({}, name="mem")
    with Session() as s:
        s.attach_catalog(home, alias="home")
        s.attach_function(tag)
        s.sql("CREATE TABLE src AS SELECT 1 AS id, 'a' AS s UNION ALL SELECT 2 AS id, 'b' AS s")
        yield s


def is_lance(s: Session) -> bool:
    return type(s.get_catalog("home")).__name__ == "LanceCatalog"


def rows(s: Session, name: str = "v") -> dict:
    return s.sql(f"SELECT * FROM {name} ORDER BY id").to_pydict()


def definition(s: Session, name: str = "v") -> dict:
    return json.loads(s.get_table(name).properties()[DEFINITION])


def test_refresh_leaves_a_view_whose_sources_have_not_changed(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, tag(id) AS t FROM src")
    created = definition(sess)
    CALLS.clear()
    sess.sql("REFRESH MATERIALIZED VIEW v")
    if not is_lance(sess):
        # A memory table has no versions, so the view cannot tell and rebuilds.
        assert sorted(CALLS) == [1, 2]
        return
    assert CALLS == []
    assert definition(sess) == created
    assert sess.get_table("v").version() == "1"

    sess.sql("REFRESH MATERIALIZED VIEW v FULL")
    assert sorted(CALLS) == [1, 2]
    assert definition(sess)["generation"] != created["generation"]

    CALLS.clear()
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s; REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW v")
    assert sorted(CALLS) == [1, 2, 3]
    assert rows(sess)["t"] == ["row-1", "row-2", "row-3"]


def test_refresh_leaves_the_views_that_read_an_unchanged_view(sess: Session):
    sess.sql("""
        CREATE TABLE other AS SELECT 1 AS id;
        CREATE MATERIALIZED VIEW v AS SELECT id FROM src;
        CREATE MATERIALIZED VIEW above AS SELECT v.id, tag(v.id) AS t FROM v JOIN other o ON o.id = v.id
    """)
    CALLS.clear()
    sess.sql("REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW above")
    if is_lance(sess):
        assert CALLS == []
        assert [sess.get_table(name).version() for name in ("v", "above")] == ["1", "1"]
    # A change to either table the upper view reads, directly or through the lower view, refreshes it.
    sess.sql("INSERT INTO other SELECT 2 AS id; REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW above")
    assert rows(sess, "above") == {"id": [1, 2], "t": ["row-1", "row-2"]}
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s; INSERT INTO other SELECT 3 AS id")
    sess.sql("REFRESH MATERIALIZED VIEW above; REFRESH MATERIALIZED VIEW v")
    assert rows(sess, "above") == {"id": [1, 2, 3], "t": ["row-1", "row-2", "row-3"]}


def test_refresh_rebuilds_over_a_source_created_again_at_the_same_version(sess: Session):
    sess.sql("""
        CREATE TABLE one AS SELECT 1 AS id;
        CREATE TABLE two AS SELECT 1 AS id, 'a' AS s;
        CREATE MATERIALIZED VIEW v AS SELECT one.id, two.s FROM one JOIN two ON one.id = two.id
    """)
    if is_lance(sess):
        assert definition(sess)["sources"] == {"home.one": "1", "home.two": "1"}
        assert sorted(definition(sess)["source_snapshots"]) == ["home.one", "home.two"]
    sess.drop_table("two")
    sess.sql("CREATE TABLE two AS SELECT 1 AS id, 'b' AS s")
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [1], "s": ["b"]}
    if is_lance(sess):
        assert definition(sess)["sources"] == {"home.one": "1", "home.two": "1"}


def test_refresh_rebuilds_a_view_that_reads_no_table(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT 1 AS id")
    created = definition(sess)
    assert created["sources"] == {}
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert definition(sess)["generation"] != created["generation"]


def test_create_is_stale_until_refresh(sess: Session):
    assert sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, upper(s) AS s FROM src WHERE id > 0") is None
    assert rows(sess) == {"id": [1, 2], "s": ["A", "B"]}

    created = definition(sess)
    assert created["format"] == 1
    assert created["query"] == "SELECT id, upper(s) AS s FROM src WHERE id > 0"
    assert created["catalog"] == "home"
    assert created["namespace"] == []
    assert list(created["sources"]) == ["home.src"]

    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    assert rows(sess) == {"id": [1, 2], "s": ["A", "B"]}

    assert sess.sql("REFRESH MATERIALIZED VIEW v") is None
    assert rows(sess) == {"id": [1, 2, 3], "s": ["A", "B", "C"]}

    refreshed = definition(sess)
    assert refreshed["query"] == created["query"]
    # A rebuild replaces every row, so readers following the view must start over.
    assert refreshed["generation"] != created["generation"]
    assert refreshed["refreshed_at"] >= created["refreshed_at"]


def test_source_versions_are_recorded(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    table = sess.get_table("v")
    before = definition(sess)["sources"]["home.src"]
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s; REFRESH MATERIALIZED VIEW v")
    after = definition(sess)["sources"]["home.src"]
    if is_lance(sess):
        assert sess.get_table("src").version() == after
        assert int(after) == int(before) + 1
        # The create and the refresh are one commit each.
        assert table.version() == "2"
    else:
        assert before is None and after is None
        assert table.version() is None


def test_failed_refresh_keeps_rows_definition_and_version(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, tag(id) AS label FROM src")
    assert rows(sess) == {"id": [1, 2], "label": ["row-1", "row-2"]}
    table = sess.get_table("v")
    properties, version = table.properties(), table.version()

    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    FAIL_ON.add(3)
    with pytest.raises(Exception, match="tag failed on 3"):
        sess.sql("REFRESH MATERIALIZED VIEW v")

    assert rows(sess) == {"id": [1, 2], "label": ["row-1", "row-2"]}
    assert sess.get_table("v").properties() == properties
    assert sess.get_table("v").version() == version

    FAIL_ON.clear()
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [1, 2, 3], "label": ["row-1", "row-2", "row-3"]}


def test_failed_create_leaves_no_view(sess: Session):
    FAIL_ON.add(2)
    with pytest.raises(Exception, match="tag failed on 2"):
        sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, tag(id) AS label FROM src")
    assert not sess.has_table("v")
    FAIL_ON.clear()
    sess.sql("CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT id, tag(id) AS label FROM src")
    assert rows(sess) == {"id": [1, 2], "label": ["row-1", "row-2"]}


def test_refresh_reads_the_sources_it_was_created_with(sess: Session):
    """Unqualified names in the query keep their meaning under a later USE."""
    other = Catalog.from_pydict({"src": {"id": [100], "s": ["other"]}}, name="other")
    sess.attach_catalog(other, alias="other")
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, s FROM src")

    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    sess.sql("USE other")
    assert sess.sql("SELECT * FROM src").to_pydict() == {"id": [100], "s": ["other"]}
    sess.sql("REFRESH MATERIALIZED VIEW home.v")
    assert rows(sess, "home.v") == {"id": [1, 2, 3], "s": ["a", "b", "c"]}
    # The refresh did not change the session's own current catalog.
    assert sess.sql("SELECT * FROM src").to_pydict() == {"id": [100], "s": ["other"]}


def test_refresh_needs_the_creating_catalog_alias(sess: Session, tmp_path):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    with Session() as later:
        later.attach_catalog(sess.get_catalog("home"), alias="store")
        with pytest.raises(Exception, match="has not attached a catalog under that name"):
            later.sql("REFRESH MATERIALIZED VIEW store.v")
        assert later.sql("SELECT * FROM store.v ORDER BY id").to_pydict() == {"id": [1, 2]}


def test_writes_to_a_view_are_refused(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, s FROM src")
    extra = daft.from_pydict({"id": [9], "s": ["z"]})
    with pytest.raises(Exception, match="materialized view"):
        sess.sql("INSERT INTO v SELECT 9 AS id, 'z' AS s")
    with pytest.raises(Exception, match="materialized view"):
        sess.get_table("v").append(extra)
    with pytest.raises(Exception, match="materialized view|Overwriting Lance tables is unsupported"):
        sess.get_table("v").overwrite(extra)
    with pytest.raises(Exception, match="already exists"):
        sess.sql("CREATE TABLE v AS SELECT 1 AS id")
    with pytest.raises(Exception, match="already exists"):
        sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    assert rows(sess) == {"id": [1, 2], "s": ["a", "b"]}
    assert DEFINITION in sess.get_table("v").properties()


def test_create_refuses_a_name_that_is_a_table(sess: Session):
    with pytest.raises(Exception, match="already exists"):
        sess.sql("CREATE MATERIALIZED VIEW src AS SELECT 1 AS id")
    # IF NOT EXISTS skips, and leaves the plain table as it was.
    assert sess.sql("CREATE MATERIALIZED VIEW IF NOT EXISTS src AS SELECT 1 AS id") is None
    assert DEFINITION not in sess.get_table("src").properties()
    assert rows(sess, "src") == {"id": [1, 2], "s": ["a", "b"]}


def test_drop(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    first = definition(sess)["generation"]

    with pytest.raises(Exception, match="src is not a materialized view"):
        sess.sql("DROP MATERIALIZED VIEW src")
    with pytest.raises(Exception, match="src is not a materialized view"):
        sess.sql("DROP MATERIALIZED VIEW IF EXISTS src")
    assert rows(sess, "src") == {"id": [1, 2], "s": ["a", "b"]}
    with pytest.raises(Exception, match="not found"):
        sess.sql("DROP MATERIALIZED VIEW missing")
    assert sess.sql("DROP MATERIALIZED VIEW IF EXISTS missing") is None

    assert sess.sql("DROP MATERIALIZED VIEW v") is None
    assert not sess.has_table("v")
    with pytest.raises(Exception, match="not found"):
        sess.sql("REFRESH MATERIALIZED VIEW v")

    # A view created again under the same name shares nothing with the old one.
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id + 10 AS id FROM src")
    assert rows(sess) == {"id": [11, 12]}
    assert definition(sess)["generation"] != first


def test_refresh_and_drop_refuse_tables_that_are_not_views(sess: Session):
    sess.sql("CREATE TEMP TABLE held AS SELECT 1 AS id")
    for name in ("src", "held"):
        with pytest.raises(Exception, match=f"{name} is not a materialized view"):
            sess.sql(f"REFRESH MATERIALIZED VIEW {name}")
    with pytest.raises(Exception, match="held is not a materialized view"):
        sess.sql("DROP MATERIALIZED VIEW held")
    assert sess.sql("SELECT * FROM held").to_pydict() == {"id": [1]}


def test_query_must_read_catalog_tables_only(sess: Session):
    sess.sql("CREATE TEMP TABLE held AS SELECT 1 AS id; CREATE VIEW lazy AS SELECT id FROM src")
    for relation in ("held", "lazy"):
        with pytest.raises(Exception, match=f"can read only catalog tables.*{relation}"):
            sess.sql(f"CREATE MATERIALIZED VIEW v AS SELECT id FROM {relation}")
    frame = daft.from_pydict({"id": [1]})
    with pytest.raises(Exception, match="can read only catalog tables.*frame"):
        daft.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM frame", frame=frame)
    assert not sess.has_table("v")
    # A CTE inside the query is part of the definition and is fine.
    sess.sql("CREATE MATERIALIZED VIEW v AS WITH big AS (SELECT id FROM src WHERE id > 1) SELECT id FROM big")
    assert rows(sess) == {"id": [2]}
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s; REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [2, 3]}


def test_refresh_fails_when_the_query_no_longer_fits_the_view(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT * FROM src")
    sess.drop_table("src")
    sess.sql("CREATE TABLE src AS SELECT 1 AS id, 2.5 AS s, true AS extra")
    with pytest.raises(Exception) as error:
        sess.sql("REFRESH MATERIALIZED VIEW v")
    message = str(error.value)
    assert "s is String in the view and Float64 in the query" in message
    assert "extra is not in the view" in message
    assert rows(sess) == {"id": [1, 2], "s": ["a", "b"]}

    sess.drop_table("src")
    with pytest.raises(Exception, match="src"):
        sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [1, 2], "s": ["a", "b"]}


def test_show_materialized_views(sess: Session):
    assert sess.sql("SHOW MATERIALIZED VIEWS").to_pydict()["name"] == []
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    sess.sql("CREATE MATERIALIZED VIEW w AS SELECT s FROM src")
    for statement in ("SHOW MATERIALIZED VIEWS", "SHOW MATERIALIZED VIEWS IN home"):
        shown = sess.sql(statement).sort("name").to_pydict()
        assert shown["catalog"] == ["home", "home"]
        assert shown["name"] == ["v", "w"]
        assert shown["query"] == ["SELECT id FROM src", "SELECT s FROM src"]
        assert all(shown["refreshed_at"])
    assert sorted(sess.sql("SHOW TABLES").to_pydict()["table"]) == ["src", "v", "w"]


def test_script_with_refresh(sess: Session):
    result = sess.sql("""
        CREATE MATERIALIZED VIEW v AS SELECT id FROM src;
        INSERT INTO src SELECT 3 AS id, 'c' AS s;
        REFRESH MATERIALIZED VIEW v;
        refresh materialized view home.v full;
        SELECT * FROM v ORDER BY id
    """)
    assert result.to_pydict() == {"id": [1, 2, 3]}
    # `refresh` is still an ordinary name everywhere else.
    assert sess.sql("SELECT id AS refresh FROM v ORDER BY refresh").to_pydict() == {"refresh": [1, 2, 3]}


def test_script_syntax_error_runs_nothing(sess: Session):
    with pytest.raises(Exception, match="SQL error at Line"):
        sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src; REFRESH MATERIALIZED VIEW; SELECT 1")
    assert not sess.has_table("v")
    with pytest.raises(Exception, match="SQL error at Line"):
        sess.sql("REFRESH MATERIALIZED VIEW v FULL extra")


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW v WITH (gpu_class = 'a10') AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW v WITH (incremental_key = '') AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW v (a) AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW v AS SELECT id FROM src WITH NO DATA",
        "DROP MATERIALIZED VIEW v CASCADE",
        "ALTER MATERIALIZED VIEW v RENAME TO w",
    ],
)
def test_unsupported_forms_are_rejected(sess: Session, statement: str):
    with pytest.raises(Exception, match="Unsupported SQL|SQL error at Line"):
        sess.sql(statement)
    assert not sess.has_table("v")


def test_view_over_a_view(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW labels AS SELECT id, tag(id) AS label FROM src")
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT count(*) AS id FROM labels")
    assert list(definition(sess)["sources"]) == ["home.labels"]
    assert rows(sess) == {"id": [2]}
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [2]}
    sess.sql("REFRESH MATERIALIZED VIEW labels; REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [3]}


def test_view_over_several_tables_reads_each_at_its_latest(sess: Session):
    sess.sql("CREATE TABLE names AS SELECT 1 AS id, 'one' AS name UNION ALL SELECT 2 AS id, 'two' AS name")
    sess.sql("CREATE TABLE sizes AS SELECT 1 AS id, 10 AS size UNION ALL SELECT 2 AS id, 20 AS size")
    sess.sql(
        """
        CREATE MATERIALIZED VIEW v AS
        SELECT a.id, a.s, n.name, z.size FROM src a JOIN names n ON a.id = n.id JOIN sizes z ON a.id = z.id
        """
    )
    assert sorted(definition(sess)["sources"]) == ["home.names", "home.sizes", "home.src"]
    assert rows(sess) == {"id": [1, 2], "s": ["a", "b"], "name": ["one", "two"], "size": [10, 20]}
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    sess.sql("INSERT INTO names SELECT 3 AS id, 'three' AS name")
    sess.sql("INSERT INTO sizes SELECT 3 AS id, 30 AS size")
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess) == {"id": [1, 2, 3], "s": ["a", "b", "c"], "name": ["one", "two", "three"], "size": [10, 20, 30]}
    if is_lance(sess):
        recorded = definition(sess)["sources"]
        assert {name: sess.get_table(name.removeprefix("home.")).version() for name in recorded} == recorded
    # A source that is gone is reported by name, as before.
    sess.get_catalog("home").drop_table("sizes")
    with pytest.raises(Exception, match="sizes"):
        sess.sql("REFRESH MATERIALIZED VIEW v")
    assert rows(sess)["id"] == [1, 2, 3]


def test_python_api(sess: Session):
    view = sess.create_materialized_view("v", "SELECT id, s FROM src")
    assert view.name == "v"
    assert view.read().sort("id").to_pydict() == {"id": [1, 2], "s": ["a", "b"]}
    assert view.definition["query"] == "SELECT id, s FROM src"
    assert sess.list_materialized_views() == [Identifier("home", "v")]

    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    generation = view.definition["generation"]
    view.refresh()
    assert view.read().sort("id").to_pydict() == {"id": [1, 2, 3], "s": ["a", "b", "c"]}
    assert view.definition["generation"] != generation

    assert sess.open_materialized_view("home.v").definition == view.definition
    assert sess.create_materialized_view("v", "SELECT 0 AS id", if_not_exists=True).definition == view.definition
    with pytest.raises(ValueError, match="src is not a materialized view"):
        sess.open_materialized_view("src")
    with pytest.raises(Exception, match="already exists"):
        sess.create_materialized_view("v", "SELECT 0 AS id")

    sess.drop_materialized_view("v")
    sess.drop_materialized_view("v", if_exists=True)
    assert sess.list_materialized_views() == []
    with pytest.raises(Exception, match="not found"):
        sess.drop_materialized_view("v")


def test_newer_definition_format_is_refused(sess: Session):
    """A view written by a later Daft is not refreshed or listed by guesswork."""
    home = sess.get_catalog("home")
    frame = daft.from_pydict({"id": [1]})
    home._create_table_as(Identifier("future"), frame, {DEFINITION: json.dumps({"format": 3, "plan": "..."})})
    assert sess.sql("SELECT * FROM future").to_pydict() == {"id": [1]}
    with pytest.raises(Exception, match="uses definition format 3"):
        sess.sql("REFRESH MATERIALIZED VIEW future")
    with pytest.raises(Exception, match="uses definition format 3"):
        sess.sql("SHOW MATERIALIZED VIEWS")


class PlainCatalog(Catalog):
    """A catalog that keeps the default hooks, so it cannot store table properties."""

    def __init__(self):
        self.inner = Catalog.from_pydict({}, name="inner")

    name = "plain"

    def _create_table(self, ident, schema, properties=None, partition_fields=None):
        return self.inner._create_table(ident, schema, properties, partition_fields)

    def _has_table(self, ident):
        return self.inner._has_table(ident)

    def _get_table(self, ident):
        return self.inner._get_table(ident)

    def _list_tables(self, pattern=None):
        return self.inner._list_tables(pattern)

    def _drop_table(self, ident):
        return self.inner._drop_table(ident)

    def _unsupported(self, *args, **kwargs):
        raise NotImplementedError

    _create_function = _create_namespace = _drop_namespace = _get_function = _unsupported
    _has_namespace = _list_namespaces = _unsupported


def test_catalog_without_properties_cannot_hold_a_view():
    with Session() as s:
        s.attach_catalog(PlainCatalog(), alias="plain")
        s.sql("CREATE TABLE src AS SELECT 1 AS id")
        with pytest.raises(Exception, match="cannot store table properties"):
            s.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
        assert not s.has_table("v")
        assert s.sql("SHOW MATERIALIZED VIEWS").to_pydict()["name"] == []


def test_lance_view_keeps_types_and_other_properties(tmp_path):
    """Lance stores the definition as schema metadata, replaced with the rows in one commit."""
    pytest.importorskip("daft_lance")
    import lance

    home = Catalog.from_lance("dir", {"root": str(tmp_path)})
    with Session() as s:
        s.attach_catalog(home, alias="home")
        s.sql("""
            CREATE TABLE src AS SELECT 1 AS id, 'a' AS s, 1.5 AS f, [1, 2] AS xs, true AS ok;
            CREATE MATERIALIZED VIEW v AS SELECT * FROM src;
            INSERT INTO src SELECT 2 AS id, 'b' AS s, 2.5 AS f, [3] AS xs, false AS ok;
            REFRESH MATERIALIZED VIEW v
        """)
        expected = {"id": [1, 2], "s": ["a", "b"], "f": [1.5, 2.5], "xs": [[1, 2], [3]], "ok": [True, False]}
        assert rows(s) == expected

    stored = lance.dataset(namespace_client=home.client, table_id=["v"])
    assert stored.version == 2
    assert stored.to_table().sort_by("id").to_pydict() == expected
    assert json.loads(stored.schema.metadata[DEFINITION.encode()])["query"] == "SELECT * FROM src"
