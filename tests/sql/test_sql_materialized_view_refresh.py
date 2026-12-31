from __future__ import annotations

import json
import threading
import time

import pytest

import daft
from daft import Catalog, Session

DEFINITION = "daft.mv.definition"

# Set by a test to make the UDF below fail on that value.
FAIL_ON: set[int] = set()


@daft.func
def tag(x: int) -> str:
    if x in FAIL_ON:
        raise ValueError(f"tag failed on {x}")
    return f"row-{x}"


# A view's function sets its own event and waits for the other view's, so two
# refreshes get past it only while both are running.
ARRIVED = {"a": threading.Event(), "b": threading.Event()}
MEETING = {"on": False, "timeout": 20.0}


def meet(name: str, other: str, x: int) -> int:
    if MEETING["on"]:
        ARRIVED[name].set()
        if not ARRIVED[other].wait(timeout=MEETING["timeout"]):
            raise TimeoutError(f"the refresh of {other} did not start while {name} was running")
    return x


@daft.func
def meet_a(x: int) -> int:
    return meet("a", "b", x)


@daft.func
def meet_b(x: int) -> int:
    return meet("b", "a", x)


@daft.func
def slowly(x: int) -> int:
    time.sleep(0.2)
    return x


# The values the function below was called with.
SEEN: list[int] = []


@daft.func
def seen(x: int) -> int:
    SEEN.append(x)
    return x


@pytest.fixture(autouse=True)
def reset_udf_state():
    FAIL_ON.clear()
    SEEN.clear()
    MEETING.update(on=False, timeout=20.0)
    for event in ARRIVED.values():
        event.clear()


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


def ids(s: Session, name: str = "v") -> list[int]:
    return s.sql(f"SELECT id FROM {name} ORDER BY id").to_pydict()["id"]


def definition(s: Session, name: str = "v") -> dict:
    return json.loads(s.get_table(name).properties()[DEFINITION])


def statuses(results) -> dict[str, str]:
    return {result.name: result.status for result in results}


# settings on create


def test_settings_default_to_manual_refresh(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    assert definition(sess)["auto_refresh_enabled"] is False
    assert definition(sess)["auto_refresh_interval_seconds"] is None


def test_create_with_settings(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW v
        WITH (auto_refresh_enabled = true, AUTO_REFRESH_INTERVAL_SECONDS = 300)
        AS SELECT id FROM src
    """)
    assert definition(sess)["auto_refresh_enabled"] is True
    assert definition(sess)["auto_refresh_interval_seconds"] == 300
    assert ids(sess) == [1, 2]


@pytest.mark.parametrize(
    "options, message",
    [
        ("auto_refresh_enabled = 'yes'", "auto_refresh_enabled must be true or false"),
        ("auto_refresh_enabled = 1", "auto_refresh_enabled must be true or false"),
        ("auto_refresh_interval_seconds = 1.5", "whole number of seconds"),
        ("auto_refresh_interval_seconds = '300'", "whole number of seconds"),
        ("auto_refresh_interval_seconds = -5", "Expected <option> = <value>"),
        ("auto_refresh_enabled = true, auto_refresh_enabled = false", "more than once"),
        ("incremental_key = 42", "nonempty quoted column name"),
        ("incremental_key = 'id', incremental_key = 's'", "more than once"),
        ("gpu_class = 'a10'", "MATERIALIZED VIEW has no option gpu_class"),
    ],
)
def test_create_rejects_bad_settings_and_creates_nothing(sess: Session, options: str, message: str):
    with pytest.raises(Exception, match=message):
        sess.sql(f"CREATE MATERIALIZED VIEW v WITH ({options}) AS SELECT id FROM src")
    assert not sess.has_table("v")


# ALTER


def test_alter_changes_only_the_settings(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    before = definition(sess)
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")

    assert sess.sql("ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = true") is None
    after = definition(sess)
    assert after == {**before, "auto_refresh_enabled": True}
    # A setting does not refresh the view.
    assert ids(sess) == [1, 2]

    sess.sql("alter materialized view home.v set auto_refresh_interval_seconds = 60, auto_refresh_enabled = false")
    assert definition(sess) == {**before, "auto_refresh_enabled": False, "auto_refresh_interval_seconds": 60}
    assert ids(sess) == [1, 2]

    # The view still refreshes, and still refuses writes.
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert ids(sess) == [1, 2, 3]
    assert definition(sess)["auto_refresh_interval_seconds"] == 60
    with pytest.raises(Exception, match="REFRESH MATERIALIZED VIEW"):
        sess.sql("INSERT INTO v SELECT 9 AS id")


def test_alter_in_a_script(sess: Session):
    result = sess.sql("""
        CREATE MATERIALIZED VIEW v AS SELECT id FROM src;
        ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = true;
        SELECT count(*) AS n FROM v;
    """)
    assert result.to_pydict() == {"n": [2]}
    assert definition(sess)["auto_refresh_enabled"] is True


def test_alter_keeps_fields_it_does_not_know(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    table = sess.get_table("v")
    stored = definition(sess)
    stored["from_a_later_build"] = {"key": "id", "snapshot": [1, 2]}
    table._set_properties({**table.properties(), DEFINITION: json.dumps(stored)}, table.version())

    sess.sql("ALTER MATERIALIZED VIEW v SET auto_refresh_interval_seconds = 5")
    assert definition(sess) == {**stored, "auto_refresh_interval_seconds": 5}


@pytest.mark.parametrize(
    "statement, message",
    [
        ("ALTER MATERIALIZED VIEW src SET auto_refresh_enabled = true", "src is not a materialized view"),
        ("ALTER MATERIALIZED VIEW missing SET auto_refresh_enabled = true", "missing"),
        ("ALTER MATERIALIZED VIEW v SET incremental_key = 'id'", "MATERIALIZED VIEW has no option incremental_key"),
        ("ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = maybe", "Expected <option> = <value>"),
        ("ALTER MATERIALIZED VIEW v auto_refresh_enabled = true", "SET"),
        ("ALTER MATERIALIZED VIEW v SET", "."),
    ],
)
def test_alter_errors_change_nothing(sess: Session, statement: str, message: str):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    before = definition(sess)
    with pytest.raises(Exception, match=message):
        sess.sql(statement)
    assert definition(sess) == before
    assert sess.get_table("src").properties().get(DEFINITION) is None


def test_alter_query_keeps_the_rows_and_later_refreshes_run_it(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id, tag(id) AS s FROM src")
    before = definition(sess)
    rows = sess.sql("SELECT * FROM v ORDER BY id").to_pydict()

    assert sess.sql("ALTER MATERIALIZED VIEW v AS SELECT id, upper(tag(id)) AS s FROM src") is None
    # Only the query changed. The view still records where it read its source.
    assert definition(sess) == {**before, "query": "SELECT id, upper(tag(id)) AS s FROM src"}
    # Nothing ran: the rows are the ones the first query returned.
    assert sess.sql("SELECT * FROM v ORDER BY id").to_pydict() == rows == {"id": [1, 2], "s": ["row-1", "row-2"]}

    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert sess.sql("SELECT s FROM v ORDER BY id").to_pydict() == {"s": ["ROW-1", "ROW-2"]}
    assert definition(sess)["query"] == "SELECT id, upper(tag(id)) AS s FROM src"


def test_alter_query_in_a_script_keeps_the_settings(sess: Session):
    result = sess.sql("""
        CREATE MATERIALIZED VIEW v WITH (auto_refresh_interval_seconds = 60) AS SELECT id FROM src;
        alter materialized view home.v as SELECT id FROM src WHERE id > 1;
        SELECT count(*) AS n FROM v;
    """)
    assert result.to_pydict() == {"n": [2]}
    assert definition(sess)["query"] == "SELECT id FROM src WHERE id > 1"
    assert definition(sess)["auto_refresh_interval_seconds"] == 60


def test_alter_query_to_another_source_reads_it_on_the_next_refresh(sess: Session):
    sess.sql("CREATE TABLE other AS SELECT 7 AS id")
    sess.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true) AS SELECT id FROM src")

    sess.sql("ALTER MATERIALIZED VIEW v AS SELECT id FROM other")
    # The view has read nothing of its new source.
    assert definition(sess)["sources"] == {"home.other": None}
    assert ids(sess) == [1, 2]

    (result,) = sess.refresh_materialized_views()
    assert result.status == "refreshed"
    assert ids(sess) == [7]


def test_alter_query_keeps_fields_it_does_not_know(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    table = sess.get_table("v")
    stored = definition(sess)
    stored["from_a_later_build"] = {"key": "id", "snapshot": [1, 2]}
    table._set_properties({**table.properties(), DEFINITION: json.dumps(stored)}, table.version())

    sess.sql("ALTER MATERIALIZED VIEW v AS SELECT id FROM src WHERE id > 0")
    assert definition(sess) == {**stored, "query": "SELECT id FROM src WHERE id > 0"}


@pytest.mark.parametrize(
    "statement, message",
    [
        ("ALTER MATERIALIZED VIEW v AS SELECT id, s FROM src", "s is not in the view"),
        ("ALTER MATERIALIZED VIEW v AS SELECT s FROM src", "id is missing from the query"),
        ("ALTER MATERIALIZED VIEW v AS SELECT s AS id FROM src", "id is .* in the view and .* in the query"),
        ("ALTER MATERIALIZED VIEW v AS SELECT id FROM missing", "missing"),
        ("ALTER MATERIALIZED VIEW src AS SELECT id FROM src", "src is not a materialized view"),
        ("ALTER MATERIALIZED VIEW v AS", "."),
        ("ALTER MATERIALIZED VIEW v AS SELECT id FROM src SET auto_refresh_enabled = true", "."),
    ],
)
def test_alter_query_errors_change_nothing(sess: Session, statement: str, message: str):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    before = definition(sess)
    with pytest.raises(Exception, match=message):
        sess.sql(statement)
    assert definition(sess) == before
    assert ids(sess) == [1, 2]
    assert sess.get_table("src").properties().get(DEFINITION) is None


def test_alter_on_lance_is_one_commit_that_keeps_the_rows(tmp_path):
    lance = pytest.importorskip("lance")
    pytest.importorskip("daft_lance")

    with Session() as s:
        s.attach_catalog(Catalog.from_lance("dir", {"root": str(tmp_path)}), alias="home")
        s.sql("CREATE TABLE src AS SELECT 1 AS id, 'a' AS s; CREATE MATERIALIZED VIEW v AS SELECT * FROM src")
        table = s.get_table("v")
        dataset = table._dataset()
        version, fragments = dataset.version, [f.fragment_id for f in dataset.get_fragments()]

        s.sql("ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = true")
        altered = lance.dataset(dataset.uri)
        assert altered.version == version + 1
        assert [f.fragment_id for f in altered.get_fragments()] == fragments
        assert altered.to_table().to_pydict() == {"id": [1], "s": ["a"]}

        # A write that read the properties before another commit is refused.
        with pytest.raises(ValueError, match="changed from version"):
            table._set_properties({DEFINITION: "{}"}, str(version))
        assert lance.dataset(dataset.uri).version == version + 1
        assert definition(s)["auto_refresh_enabled"] is True


# scheduled refresh


def test_refresh_due_skips_views_that_are_not_enabled(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")

    (result,) = sess.refresh_materialized_views()
    assert (result.name, result.status, result.detail) == ("home.v", "skipped", "auto refresh is disabled")
    assert ids(sess) == [1, 2]


def test_refresh_due_waits_for_the_interval(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW v
        WITH (auto_refresh_enabled = true, auto_refresh_interval_seconds = 3600)
        AS SELECT id FROM src
    """)
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")

    (result,) = sess.refresh_materialized_views()
    assert result.status == "skipped"
    assert "3600 second interval ends at" in result.detail
    assert ids(sess) == [1, 2]

    sess.sql("ALTER MATERIALIZED VIEW v SET auto_refresh_interval_seconds = 1")
    time.sleep(1.1)
    (result,) = sess.refresh_materialized_views()
    assert result.status == "refreshed"
    assert result.detail is None
    assert ids(sess) == [1, 2, 3]


def test_refresh_due_follows_source_versions(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
    before = definition(sess)

    (result,) = sess.refresh_materialized_views()
    if is_lance(sess):
        # Nothing changed in the source, so nothing is written.
        assert (result.status, result.detail) == ("skipped", "no source has changed since the last refresh")
        assert definition(sess) == before
    else:
        # A memory table has no version, so it always counts as changed.
        assert result.status == "refreshed"
        assert definition(sess)["generation"] != before["generation"]

    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    (result,) = sess.refresh_materialized_views()
    assert result.status == "refreshed"
    assert result.seconds > 0
    assert ids(sess) == [1, 2, 3]

    if is_lance(sess):
        (result,) = sess.refresh_materialized_views()
        assert result.status == "skipped"


def test_refresh_all_ignores_the_settings(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")

    results = sess.refresh_materialized_views(due_only=False)
    assert statuses(results) == {"home.v": "refreshed"}
    assert ids(sess) == [1, 2, 3]


def test_refresh_handles_a_view_after_the_views_it_reads(sess: Session):
    # Named so that listing order is the wrong order.
    sess.sql("""
        CREATE MATERIALIZED VIEW z_base WITH (auto_refresh_enabled = true) AS SELECT id FROM src;
        CREATE MATERIALIZED VIEW a_top WITH (auto_refresh_enabled = true) AS SELECT id, id * 10 AS big FROM z_base;
        INSERT INTO src SELECT 3 AS id, 'c' AS s;
    """)
    results = sess.refresh_materialized_views()
    assert [(result.name, result.status) for result in results] == [
        ("home.z_base", "refreshed"),
        ("home.a_top", "refreshed"),
    ]
    assert sess.sql("SELECT * FROM a_top ORDER BY id").to_pydict() == {"id": [1, 2, 3], "big": [10, 20, 30]}


def test_one_failed_view_does_not_stop_the_others(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW bad WITH (auto_refresh_enabled = true) AS SELECT id, tag(id) AS t FROM src;
        CREATE MATERIALIZED VIEW good WITH (auto_refresh_enabled = true) AS SELECT id FROM src;
        INSERT INTO src SELECT 3 AS id, 'c' AS s;
    """)
    before = definition(sess, "bad")
    FAIL_ON.add(3)

    results = {result.name: result for result in sess.refresh_materialized_views()}
    assert statuses(results.values()) == {"home.bad": "failed", "home.good": "refreshed"}
    assert "tag failed on 3" in results["home.bad"].detail
    # The failed view keeps its rows and its definition.
    assert ids(sess, "bad") == [1, 2]
    assert definition(sess, "bad") == before
    assert ids(sess, "good") == [1, 2, 3]

    FAIL_ON.clear()
    assert statuses(sess.refresh_materialized_views())["home.bad"] == "refreshed"
    assert ids(sess, "bad") == [1, 2, 3]


def test_refresh_reports_a_view_it_cannot_read(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
    sess.sql("CREATE MATERIALIZED VIEW w WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
    table = sess.get_table("v")
    newer = {**definition(sess), "format": 99}
    table._set_properties({**table.properties(), DEFINITION: json.dumps(newer)}, table.version())
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")

    results = {result.name: result for result in sess.refresh_materialized_views()}
    assert results["home.v"].status == "failed"
    assert "definition format 99" in results["home.v"].detail
    assert results["home.w"].status == "refreshed"
    assert ids(sess, "v") == [1, 2]


def test_refresh_ignores_plain_tables_and_needs_a_current_catalog(sess: Session):
    assert sess.refresh_materialized_views() == []
    assert sess.refresh_materialized_views(due_only=False) == []

    sess.set_catalog(None)
    with pytest.raises(Exception, match="No catalog is currently set"):
        sess.refresh_materialized_views()


def test_refresh_plans_each_view_under_its_own_catalog_and_namespace(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    other = Catalog.from_pydict({"src": {"id": [100]}}, name="other")
    sess.attach_catalog(other, alias="other")

    # The scheduler's session reads the views of `home`, whatever else is attached.
    assert statuses(sess.refresh_materialized_views()) == {"home.v": "refreshed"}
    assert ids(sess) == [1, 2, 3]


# Python API


def test_python_settings_and_alter(sess: Session):
    view = sess.create_materialized_view(
        "v", "SELECT id FROM src", auto_refresh_enabled=True, auto_refresh_interval_seconds=60
    )
    assert view.definition["auto_refresh_enabled"] is True
    assert view.definition["auto_refresh_interval_seconds"] == 60

    view.alter(auto_refresh_enabled=False)
    assert view.definition["auto_refresh_enabled"] is False
    assert view.definition["auto_refresh_interval_seconds"] == 60

    view.alter(auto_refresh_interval_seconds=0, auto_refresh_enabled=True)
    assert view.definition["auto_refresh_interval_seconds"] == 0

    with pytest.raises(ValueError, match="at least one setting"):
        view.alter()

    plain = sess.create_materialized_view("plain", "SELECT id FROM src")
    assert plain.definition["auto_refresh_enabled"] is False


def test_failed_view_blocks_only_its_dependents(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW bad AS SELECT id, tag(id) AS t FROM src;
        CREATE MATERIALIZED VIEW child AS SELECT id FROM bad;
        CREATE MATERIALIZED VIEW leaf AS SELECT id FROM child;
        CREATE MATERIALIZED VIEW other AS SELECT id FROM src;
        INSERT INTO src SELECT 3 AS id, 'c' AS s;
    """)
    before = {name: definition(sess, name) for name in ("child", "leaf")}
    FAIL_ON.add(3)
    results = {r.name: r for r in sess.refresh_materialized_views(due_only=False)}
    assert statuses(results.values()) == {
        "home.bad": "failed",
        "home.child": "skipped",
        "home.leaf": "skipped",
        "home.other": "refreshed",
    }
    assert "home.bad" in results["home.child"].detail
    assert "home.child" in results["home.leaf"].detail
    for name, old in before.items():
        assert definition(sess, name) == old
    FAIL_ON.clear()
    assert all(r.status == "refreshed" for r in sess.refresh_materialized_views(due_only=False))
    assert ids(sess, "leaf") == [1, 2, 3]


def test_cycle_from_recreated_view_is_reported_before_evaluation(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW a AS SELECT id FROM src;
        CREATE MATERIALIZED VIEW b AS SELECT id FROM a;
        DROP MATERIALIZED VIEW a;
        CREATE MATERIALIZED VIEW a AS SELECT id FROM b;
        CREATE MATERIALIZED VIEW other AS SELECT id FROM src;
    """)
    before = {name: definition(sess, name) for name in ("a", "b")}
    results = {r.name: r for r in sess.refresh_materialized_views(due_only=False)}
    assert results["home.other"].status == "refreshed"
    for name, old in before.items():
        result = results["home." + name]
        assert result.status == "failed"
        assert "cycle" in result.detail
        assert definition(sess, name) == old


# refreshing views together


def meeting_views(sess: Session, settings: str = "") -> None:
    sess.attach_function(meet_a)
    sess.attach_function(meet_b)
    sess.sql(f"CREATE MATERIALIZED VIEW a {settings} AS SELECT meet_a(id) AS id FROM src")
    sess.sql(f"CREATE MATERIALIZED VIEW b {settings} AS SELECT meet_b(id) AS id FROM src")
    MEETING["on"] = True


def test_refreshes_of_unrelated_views_run_together(sess: Session):
    meeting_views(sess)
    counted = sess.sql("""
        INSERT INTO src SELECT 3 AS id, 'c' AS s;
        REFRESH MATERIALIZED VIEW a;
        REFRESH MATERIALIZED VIEW b;
        SELECT count(*) AS n FROM a
    """)
    assert counted.to_pydict() == {"n": [3]}
    assert ids(sess, "a") == ids(sess, "b") == [1, 2, 3]


def test_a_deeply_nested_view_refreshes_with_other_views(sess: Session):
    """Planning recurses as deep as the query nests, so a refresh in a group needs the stack a refresh alone has."""
    depth = 24
    steps = ", ".join(
        f"c{i} AS (SELECT a.id + 1 AS id, a.s FROM c{i - 1} a JOIN src b ON b.s = a.s)" for i in range(1, depth + 1)
    )
    sess.sql(f"CREATE MATERIALIZED VIEW deep AS WITH c0 AS (SELECT id, s FROM src), {steps} SELECT id FROM c{depth}")
    sess.sql("CREATE MATERIALIZED VIEW flat AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s; REFRESH MATERIALIZED VIEW deep")
    assert ids(sess, "deep") == [depth + 1, depth + 2, depth + 3]
    sess.sql("""
        INSERT INTO src SELECT 4 AS id, 'd' AS s;
        REFRESH MATERIALIZED VIEW deep;
        REFRESH MATERIALIZED VIEW flat
    """)
    assert ids(sess, "deep") == [depth + 1, depth + 2, depth + 3, depth + 4]
    assert ids(sess, "flat") == [1, 2, 3, 4]


def test_refreshes_with_a_statement_between_them_run_one_at_a_time(sess: Session):
    meeting_views(sess)
    MEETING["timeout"] = 0.5
    with pytest.raises(Exception, match="the refresh of b did not start"):
        sess.sql("REFRESH MATERIALIZED VIEW a; SELECT 1 AS x; REFRESH MATERIALIZED VIEW b")


@pytest.mark.parametrize("order", [("lower", "upper"), ("upper", "lower")])
def test_refreshes_keep_a_view_after_the_view_it_reads(sess: Session, order):
    sess.attach_function(slowly)
    sess.sql("CREATE MATERIALIZED VIEW lower AS SELECT slowly(id) AS id FROM src")
    sess.sql("CREATE MATERIALIZED VIEW upper AS SELECT id FROM lower")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    sess.sql(f"REFRESH MATERIALIZED VIEW {order[0]}; REFRESH MATERIALIZED VIEW {order[1]}")
    assert ids(sess, "upper") == [1, 2, 3]


def test_a_view_named_twice_is_refreshed_once(sess: Session):
    sess.attach_function(seen)
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT seen(id) AS id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    SEEN.clear()
    sess.sql("REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW home.v")
    assert ids(sess) == [1, 2, 3]
    assert sorted(SEEN) == [1, 2, 3]


def test_views_that_read_each_other_in_a_cycle_are_not_refreshed_together(sess: Session):
    sess.sql("""
        CREATE MATERIALIZED VIEW a AS SELECT id FROM src;
        CREATE MATERIALIZED VIEW b AS SELECT id FROM a;
        DROP MATERIALIZED VIEW a;
        CREATE MATERIALIZED VIEW a AS SELECT id FROM b;
    """)
    before = {name: definition(sess, name) for name in ("a", "b")}
    with pytest.raises(Exception, match="cycle"):
        sess.sql("REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert {name: definition(sess, name) for name in ("a", "b")} == before
    # Named alone, a view of the cycle reads the other's stored rows.
    sess.sql("REFRESH MATERIALIZED VIEW a")
    assert ids(sess, "a") == [1, 2]


def test_a_failed_refresh_stops_the_script_after_its_group(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW bad AS SELECT id, tag(id) AS t FROM src")
    sess.sql("CREATE MATERIALIZED VIEW good AS SELECT id FROM src")
    sess.sql("CREATE MATERIALIZED VIEW later AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    FAIL_ON.add(3)
    with pytest.raises(Exception, match="tag failed on 3"):
        sess.sql("""
            REFRESH MATERIALIZED VIEW bad;
            REFRESH MATERIALIZED VIEW good;
            SELECT 1 AS x;
            REFRESH MATERIALIZED VIEW later
        """)
    assert ids(sess, "bad") == [1, 2]
    assert ids(sess, "good") == [1, 2, 3]
    assert ids(sess, "later") == [1, 2]


def test_a_view_is_not_refreshed_over_a_view_whose_refresh_failed(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW lower AS SELECT id, tag(id) AS t FROM src")
    sess.sql("CREATE MATERIALIZED VIEW upper AS SELECT id, tag(id) AS t FROM lower")
    before = definition(sess, "upper")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    FAIL_ON.add(3)
    with pytest.raises(Exception, match="tag failed on 3"):
        sess.sql("REFRESH MATERIALIZED VIEW upper; REFRESH MATERIALIZED VIEW lower")
    assert definition(sess, "upper") == before


def test_a_missing_view_stops_the_group_before_any_refresh(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    with pytest.raises(Exception, match="nope"):
        sess.sql("REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW nope")
    assert ids(sess) == [1, 2]


def test_scheduled_pass_refreshes_unrelated_views_together(sess: Session):
    meeting_views(sess, "WITH (auto_refresh_enabled = true)")
    sess.sql("INSERT INTO src SELECT 3 AS id, 'c' AS s")
    assert statuses(sess.refresh_materialized_views()) == {"home.a": "refreshed", "home.b": "refreshed"}
    assert ids(sess, "a") == ids(sess, "b") == [1, 2, 3]
