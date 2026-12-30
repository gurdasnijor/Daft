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


def ids(s: Session, name: str = "v") -> list[int]:
    return s.sql(f"SELECT id FROM {name} ORDER BY id").to_pydict()["id"]


def definition(s: Session, name: str = "v") -> dict:
    return json.loads(s.get_table(name).properties()[DEFINITION])


@pytest.mark.parametrize(
    "options, message",
    [
        ("incremental_key = 42", "nonempty quoted column name"),
        ("incremental_key = 'id', incremental_key = 's'", "more than once"),
        ("gpu_class = 'a10'", "MATERIALIZED VIEW has no option gpu_class"),
    ],
)
def test_create_rejects_bad_settings_and_creates_nothing(sess: Session, options: str, message: str):
    with pytest.raises(Exception, match=message):
        sess.sql(f"CREATE MATERIALIZED VIEW v WITH ({options}) AS SELECT id FROM src")
    assert not sess.has_table("v")


def test_regular_refresh_rebuilds_even_when_sources_are_unchanged(sess: Session):
    sess.sql("CREATE MATERIALIZED VIEW v AS SELECT id FROM src")
    before = definition(sess)
    sess.sql("REFRESH MATERIALIZED VIEW v")
    assert definition(sess)["generation"] != before["generation"]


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
    refresh = """
        REFRESH MATERIALIZED VIEW leaf;
        REFRESH MATERIALIZED VIEW child;
        REFRESH MATERIALIZED VIEW bad;
        REFRESH MATERIALIZED VIEW other
    """
    with pytest.raises(Exception, match="tag failed on 3"):
        sess.sql(refresh)
    assert ids(sess, "other") == [1, 2, 3]
    for name, old in before.items():
        assert definition(sess, name) == old
    FAIL_ON.clear()
    sess.sql(refresh)
    assert ids(sess, "leaf") == [1, 2, 3]


def meeting_views(sess: Session) -> None:
    sess.attach_function(meet_a)
    sess.attach_function(meet_b)
    sess.sql("CREATE MATERIALIZED VIEW a AS SELECT meet_a(id) AS id FROM src")
    sess.sql("CREATE MATERIALIZED VIEW b AS SELECT meet_b(id) AS id FROM src")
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
