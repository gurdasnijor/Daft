from __future__ import annotations

import json
from pathlib import Path

import pytest

import daft

lance = pytest.importorskip("lance")
daft_lance = pytest.importorskip("daft_lance")

from tests.conftest import get_tests_daft_runner_name

pytestmark = [
    pytest.mark.skipif(get_tests_daft_runner_name() != "native", reason="Native runner only"),
    pytest.mark.skipif(not hasattr(daft_lance, "read_lance_changes"), reason="Requires reads of the rows added"),
]

CALLS: list[int] = []


@daft.func
def track_id(i: int) -> int:
    CALLS.append(i)
    if i == 999:
        raise ValueError("failed while evaluating row")
    return i


@pytest.fixture
def session(tmp_path):
    CALLS.clear()
    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", {"root": str(tmp_path)}), alias="home")
        s.attach_function(track_id)
        s.sql("CREATE TABLE src AS SELECT 1 AS id UNION ALL SELECT 2 AS id")
        yield s


def definition(s, name="a"):
    return json.loads(s.get_table(name).properties()["daft.mv.definition"])


def create(s, name="a", src="src"):
    s.sql(
        f"CREATE MATERIALIZED VIEW {name} WITH (incremental_key = 'id') AS SELECT track_id(id) AS id FROM {src} WHERE id > 0"
    )


def count_lookups(s, monkeypatch):
    """Records each dataset the catalog opens and each namespace lookup it makes, by table name."""
    opened, lookups = [], []
    init = lance.LanceDataset.__init__

    def counted_open(self, *args, **kwargs):
        # Opened through the namespace by table ID, or at the location the namespace gave.
        table_id = kwargs.get("table_id")
        opened.append(table_id[-1] if table_id else Path(str(args[0] if args else kwargs["uri"])).stem)
        init(self, *args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "__init__", counted_open)
    namespace = type(s.get_table("src").catalog.client)
    for method in ("describe_table", "table_exists"):

        def counted(self, request, *args, _method=method, _original=getattr(namespace, method), **kwargs):
            lookups.append((_method, request.id[-1]))
            return _original(self, request, *args, **kwargs)

        monkeypatch.setattr(namespace, method, counted)
    return opened, lookups


def test_alter_query_keeps_keyed_rows_and_evaluates_only_added_rows(session):
    s = session
    create(s)
    assert sorted(CALLS) == [1, 2]
    before = definition(s)
    CALLS.clear()

    query = "SELECT track_id(id) AS id FROM src WHERE id <> 3"
    s.sql(f"ALTER MATERIALIZED VIEW a AS {query}")
    # The view still records where it read its source, so a refresh goes on from there.
    assert definition(s) == {**before, "query": query}
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == []

    s.sql("INSERT INTO src SELECT 3 AS id UNION ALL SELECT 4 AS id; REFRESH MATERIALIZED VIEW a")
    # The new query ran, and only on the rows added to the source.
    assert CALLS == [4]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 4]}
    assert definition(s)["generation"] == before["generation"]


@pytest.mark.parametrize("refreshed", [False, True], ids=["as_created", "after_a_refresh"])
def test_alter_query_to_another_source_adds_only_the_keys_the_view_lacks(session, refreshed):
    s = session
    s.sql("CREATE TABLE other AS SELECT 2 AS id UNION ALL SELECT 5 AS id")
    s.sql("CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS SELECT id, track_id(id) AS t FROM src")
    if refreshed:
        # The view's last commit is now a refresh, which records the source it read.
        s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    held = s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"]
    CALLS.clear()

    s.sql("ALTER MATERIALIZED VIEW a AS SELECT id, track_id(id) AS t FROM other")
    stored = definition(s)
    assert stored["sources"] == {"home.other": None}
    assert "source_snapshot" not in stored
    assert CALLS == []

    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [5]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [*held, 5]}
    # The refresh recorded its new source, so the next one has nothing to do.
    assert definition(s)["sources"] == {"home.other": "1"}
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [5]


def test_alter_query_refuses_a_query_a_keyed_view_cannot_refresh(session):
    s = session
    create(s)
    before = definition(s)
    with pytest.raises(Exception, match="map-only"):
        s.sql("ALTER MATERIALIZED VIEW a AS SELECT max(id) AS id FROM src")
    assert definition(s) == before


def test_stacked_views(session):
    s = session
    create(s)
    create(s, "b", "a")
    assert sorted(CALLS) == [1, 1, 2, 2]
    original = definition(s)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert CALLS == [3, 3]
    assert definition(s)["generation"] == original["generation"]
    assert definition(s)["sources"] == {"home.src": "2"}
    assert s.sql("SELECT id FROM b ORDER BY id").to_pydict()["id"] == [1, 2, 3]
    s.sql("REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert CALLS == [3, 3]
    assert s.get_table("a").version() == "2"
    s.sql("INSERT INTO src SELECT -1 AS id; REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert CALLS == [3, 3]
    assert definition(s)["sources"] == {"home.src": "3"}
    assert definition(s, "b")["sources"] == {"home.a": "3"}
    s.sql("INSERT INTO src SELECT 4 AS id; REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert CALLS == [3, 3, 4, 4]
    assert s.sql("SELECT id FROM b ORDER BY id").to_pydict()["id"] == [1, 2, 3, 4]


def test_rebuild_starts_fresh_generation(session):
    s = session
    create(s)
    create(s, "b", "a")
    before = definition(s)
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert definition(s)["generation"] != before["generation"]
    CALLS.clear()
    with pytest.raises(Exception, match="FULL"):
        s.sql("REFRESH MATERIALIZED VIEW b")
    assert CALLS == []
    s.sql("REFRESH MATERIALIZED VIEW b FULL")
    assert sorted(CALLS) == [1, 2]
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW b")
    assert CALLS == [3, 3]


def test_refresh_failure_keeps_rows_and_progress(session):
    s = session
    create(s)
    before = definition(s)
    s.sql("INSERT INTO src SELECT 999 AS id")
    for _ in range(2):
        with pytest.raises(Exception, match="failed while evaluating row"):
            s.sql("REFRESH MATERIALIZED VIEW a")
        assert definition(s) == before
        assert s.get_table("a").version() == "1"
    assert CALLS.count(999) == 2


def test_source_delete_stops_before_udf(session):
    s = session
    create(s)
    CALLS.clear()
    s.get_table("src")._dataset().delete("id = 1")
    with pytest.raises(Exception, match="FULL"):
        s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == []
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert CALLS == [2]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT id FROM src LIMIT 1",
        "SELECT id, count(*) FROM src GROUP BY id",
        # A refresh evaluates only the new rows, so these would count or compare within them.
        "SELECT id, count(id) OVER (PARTITION BY id) AS n FROM src",
        "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM src) WHERE rn = 1",
        "SELECT id FROM src WHERE id IN (SELECT max(id) FROM src)",
    ],
)
def test_unsafe_queries_do_not_create_view(session, query):
    with pytest.raises(Exception, match="map-only|one catalog source"):
        session.sql(f"CREATE MATERIALIZED VIEW a WITH (incremental_key='id') AS {query}")
    assert not session.has_table("a")


# views that leave out the keys they hold


def keyed(s, name="a", src="src"):
    """A view whose key is a column of its source, so a refresh can leave out held keys there."""
    s.sql(
        f"CREATE MATERIALIZED VIEW {name} WITH (incremental_key = 'id') AS SELECT id, track_id(id) AS seen FROM {src}"
    )


def view_ids(s, name="a"):
    return s.sql(f"SELECT id FROM {name} ORDER BY id").to_pydict()["id"]


def test_view_over_a_join_calls_its_function_for_new_keys_only(session):
    s = session
    s.sql("CREATE TABLE labels AS SELECT 1 AS id, 'a' AS label UNION ALL SELECT 2 AS id, 'b' AS label")
    s.sql("""
        CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS
        SELECT s.id, track_id(s.id) AS seen, l.label FROM src s JOIN labels l ON s.id = l.id
    """)
    assert sorted(CALLS) == [1, 2]
    assert "source_snapshot" not in definition(s)
    CALLS.clear()
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == []
    # A row of one table alone does not join, so it adds nothing.
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == []
    assert definition(s)["sources"] == {"home.labels": "1", "home.src": "2"}
    s.sql("INSERT INTO labels SELECT 3 AS id, 'c' AS label; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    assert s.sql("SELECT id, seen, label FROM a ORDER BY id").to_pydict() == {
        "id": [1, 2, 3],
        "seen": [1, 2, 3],
        "label": ["a", "b", "c"],
    }
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert sorted(CALLS) == [1, 2, 3, 3]


def test_view_keeps_what_it_computed_when_its_source_is_rebuilt(session, monkeypatch):
    s = session
    keyed(s)
    CALLS.clear()
    # Lance is asked for the rows added to the source only while appends are all that happened to it.
    added = []
    read_lance_changes = daft_lance.read_lance_changes

    def counted(**options):
        added.append((options["begin_version"], options["end_version"]))
        return read_lance_changes(**options)

    monkeypatch.setattr(daft_lance, "read_lance_changes", counted)
    s.drop_table("src")
    s.sql("CREATE TABLE src AS SELECT 2 AS id UNION ALL SELECT 3 AS id")
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    # A refresh only adds rows: 1 is no longer in the source and stays.
    assert view_ids(s) == [1, 2, 3]
    s.get_table("src")._dataset().delete("id = 2")
    s.sql("INSERT INTO src SELECT 4 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3, 4]
    assert view_ids(s) == [1, 2, 3, 4]
    assert added == []
    s.sql("INSERT INTO src SELECT 5 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3, 4, 5]
    assert added == [(3, 4)]
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert view_ids(s) == [3, 4, 5]


def test_view_over_a_rebuilt_view_calls_its_function_for_new_keys_only(session):
    s = session
    s.sql("CREATE MATERIALIZED VIEW ranked AS SELECT id, row_number() OVER (ORDER BY id) AS place FROM src")
    keyed(s, src="ranked")
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW ranked; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    assert view_ids(s) == [1, 2, 3]


def test_key_computed_in_a_regular_view_below(session):
    s = session
    s.sql(
        "CREATE MATERIALIZED VIEW parts AS SELECT id * 10 + row_number() OVER (PARTITION BY id ORDER BY id) AS id FROM src"
    )
    keyed(s, src="parts")
    assert sorted(CALLS) == [11, 21]
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW parts; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [31]
    assert view_ids(s) == [11, 21, 31]


@daft.func
def pair(i: int) -> list[int]:
    CALLS.append(i)
    return [i, -i]


def test_rows_of_one_key_are_added_together_and_once(session):
    s = session
    s.attach_function(pair)
    s.sql("""
        CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS
        WITH paired AS (SELECT id, pair(id) AS items FROM src)
        SELECT id, unnest(items) AS item FROM paired
    """)
    CALLS.clear()
    s.get_table("src")._dataset().delete("id = 1")
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    assert s.sql("SELECT id, item FROM a ORDER BY id, item").to_pydict() == {
        "id": [1, 1, 2, 2, 3, 3],
        "item": [-1, 1, -2, 2, -3, 3],
    }


DOWN: set[int] = set()


@daft.func(on_error="ignore")
def flaky(i: int) -> int:
    CALLS.append(i)
    if i in DOWN:
        raise RuntimeError("model down")
    return i


def test_key_whose_row_the_query_left_out_is_computed_again_when_keys_are_compared(session):
    s = session
    s.attach_function(flaky)
    DOWN.update({2, 3})
    try:
        s.sql("""
            CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS
            SELECT id, seen FROM (SELECT id, flaky(id) AS seen FROM src) WHERE seen IS NOT NULL
        """)
        assert view_ids(s) == [1]
        CALLS.clear()
        # A row that was added before is not new, so the rows added to the source do not bring 2 back.
        s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
        assert CALLS == [3]
    finally:
        DOWN.clear()
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    # Once the source is no longer append-only the refresh compares keys, and calls for the two it lacks.
    s.get_table("src")._dataset().delete("id = 1")
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert sorted(CALLS) == [2, 3, 3]
    assert view_ids(s) == [1, 2, 3]


def test_view_over_a_table_without_stable_row_ids(session, tmp_path):
    import pyarrow as pa

    lance.write_dataset(pa.table({"id": [1, 2]}), tmp_path / "plain.lance")
    keyed(session, src="plain")
    CALLS.clear()
    lance.write_dataset(pa.table({"id": [3]}), tmp_path / "plain.lance", mode="append")
    session.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    assert view_ids(session) == [1, 2, 3]


def test_scheduled_pass_adds_new_keys_of_a_join(session):
    s = session
    s.sql("CREATE TABLE labels AS SELECT 1 AS id, 'a' AS label UNION ALL SELECT 2 AS id, 'b' AS label")
    s.sql("""
        CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id', auto_refresh_enabled = true) AS
        SELECT s.id, track_id(s.id) AS seen, l.label FROM src s JOIN labels l ON s.id = l.id
    """)
    CALLS.clear()
    assert [(r.name, r.status) for r in s.refresh_materialized_views()] == [("home.a", "skipped")]
    s.sql("INSERT INTO src SELECT 3 AS id; INSERT INTO labels SELECT 3 AS id, 'c' AS label")
    assert [(r.name, r.status, r.detail) for r in s.refresh_materialized_views()] == [("home.a", "refreshed", None)]
    assert [(r.name, r.status) for r in s.refresh_materialized_views()] == [("home.a", "skipped")]
    assert CALLS == [3]
    assert view_ids(s) == [1, 2, 3]


@pytest.mark.parametrize(
    "query",
    [
        # The key is computed, so no table holds it.
        "SELECT track_id(s.id) AS id FROM src s JOIN labels l ON s.id = l.lid",
        # A left join returns a row with a null key for each row of src it does not match.
        "SELECT l.lid AS id FROM src s LEFT JOIN labels l ON s.id = l.lid",
    ],
)
def test_join_whose_key_is_not_a_column_of_a_table_does_not_create_view(session, query):
    session.sql("CREATE TABLE labels AS SELECT 1 AS lid")
    CALLS.clear()
    with pytest.raises(Exception, match="Select incremental_key 'id' from a table unchanged"):
        session.sql(f"CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS {query}")
    assert CALLS == []
    assert not session.has_table("a")


def test_empty_baseline_keeps_progress_in_the_view(session, tmp_path):
    s = session
    s.sql("CREATE TABLE blank (id BIGINT)")
    create(s, src="blank")
    s.sql("INSERT INTO blank SELECT 12 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [12]
    s.sql("INSERT INTO blank SELECT 13 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [12, 13]
    assert definition(s)["sources"] == {"home.blank": "3"}
    # Progress lives in the view's own Lance commits. Nothing is kept beside the tables.
    assert not list(tmp_path.rglob(".daft-checkpoints"))


def test_tables_are_created_with_stable_row_ids(session):
    s = session
    s.sql("CREATE TABLE declared (id BIGINT)")
    create(s)
    for name in ("src", "declared", "a"):
        assert s.get_table(name)._dataset().has_stable_row_ids, name


def test_source_without_stable_row_ids_is_refused(session, tmp_path):
    import pyarrow as pa

    lance.write_dataset(pa.table({"id": [1, 2]}), tmp_path / "plain.lance")
    with pytest.raises(Exception, match="stable row IDs, and 'plain' does not have them"):
        create(session, src="plain")
    assert CALLS == []
    assert not session.has_table("a")


def test_key_must_be_a_column_of_the_view(session):
    with pytest.raises(Exception, match="incremental_key 'id' must be a column of the materialized view"):
        session.sql("CREATE MATERIALIZED VIEW a WITH (incremental_key = 'id') AS SELECT id AS other FROM src")
    assert not session.has_table("a")


def test_refresh_does_not_add_a_key_the_view_holds(session):
    s = session
    create(s)
    key = s.get_table("a")._dataset().schema.field("id")
    assert not key.nullable and key.metadata[b"lance-schema:unenforced-primary-key"] == b"true"
    s.sql("INSERT INTO src SELECT 2 AS id UNION ALL SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 3]}
    # The key is not enforced: a rebuild stores every row the query yields.
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 2, 3]}
    s.sql("INSERT INTO src SELECT 2 AS id UNION ALL SELECT 4 AS id; REFRESH MATERIALIZED VIEW a")
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 2, 3, 4]}


def unlocked(monkeypatch, s):
    """Refresh as on object storage, where no file lock keeps two writers apart."""
    from contextlib import nullcontext

    monkeypatch.setattr(type(s.get_table("a")), "_view_lock", lambda self: nullcontext())


def test_refresh_that_loses_the_commit_race_adds_nothing(session, tmp_path, monkeypatch):
    s = session
    create(s)
    unlocked(monkeypatch, s)
    s.sql("INSERT INTO src SELECT 3 AS id")
    commit = lance.LanceDataset.commit
    raced = []

    def another_refresh_commits_first(*args, **kwargs):
        if not raced:
            raced.append(True)
            with daft.Session() as other:
                other.attach_catalog(daft.Catalog.from_lance("dir", {"root": str(tmp_path)}), alias="home")
                other.attach_function(track_id)
                other.sql("REFRESH MATERIALIZED VIEW a")
        return commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(another_refresh_commits_first))
    CALLS.clear()
    with pytest.raises(Exception, match="Concurrent refresh"):
        s.sql("REFRESH MATERIALIZED VIEW a")
    # Both refreshes evaluated the row. Lance accepted one commit.
    assert CALLS == [3, 3]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 3]}
    assert definition(s)["sources"] == {"home.src": "2"}
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 3]}


def test_refresh_interrupted_before_its_commit_is_repeated(session, monkeypatch):
    s = session
    create(s)
    before = definition(s)
    s.sql("INSERT INTO src SELECT 3 AS id")
    commit = lance.LanceDataset.commit
    interrupted = []

    def stop_once(*args, **kwargs):
        if not interrupted:
            interrupted.append(True)
            raise RuntimeError("process stopped before the commit")
        return commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(stop_once))
    CALLS.clear()
    with pytest.raises(Exception, match="process stopped before the commit"):
        s.sql("REFRESH MATERIALIZED VIEW a")
    # The rows were written but never committed: the view and its progress are unchanged.
    assert definition(s) == before
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2]}
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3, 3]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 3]}


def test_incremental_source_recreated_under_same_name(session):
    s = session
    create(s)
    create(s, "b", "a")
    s.sql("DROP MATERIALIZED VIEW a")
    create(s)
    CALLS.clear()
    with pytest.raises(Exception, match="FULL"):
        s.sql("REFRESH MATERIALIZED VIEW b")
    assert CALLS == []


def test_duplicate_key_in_a_later_append_is_not_added(session):
    create(session)
    CALLS.clear()
    session.sql("INSERT INTO src SELECT 1 AS id; REFRESH MATERIALIZED VIEW a")
    # The new source row is evaluated. The view already holds its key and keeps one row.
    assert CALLS == [1]
    assert definition(session)["sources"] == {"home.src": "2"}
    assert session.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2]}


def test_unknown_key_fails_before_evaluation(session):
    with pytest.raises(Exception, match="incremental_key"):
        session.sql(
            "CREATE MATERIALIZED VIEW a WITH (incremental_key = 'missing') AS SELECT track_id(id) AS id FROM src"
        )
    assert CALLS == []
    assert not session.has_table("a")


RACE: list = []


@daft.func
def racing_id(i: int) -> int:
    # The first refresh to reach a row lets another one commit before it does.
    if RACE:
        RACE.pop()()
    return i


def test_rebuild_that_loses_to_another_rebuild_reports_a_concurrent_refresh(session, tmp_path):
    s = session
    s.attach_function(racing_id)
    s.sql("CREATE MATERIALIZED VIEW r AS SELECT racing_id(id) AS id FROM src")
    s.sql("INSERT INTO src SELECT 3 AS id")

    def another_rebuild():
        with daft.Session() as other:
            other.attach_catalog(daft.Catalog.from_lance("dir", {"root": str(tmp_path)}), alias="home")
            other.attach_function(racing_id)
            other.sql("REFRESH MATERIALIZED VIEW r")

    RACE.append(another_rebuild)
    # Lance refuses the second overwrite. The view keeps the rows of the first.
    with pytest.raises(Exception, match="Concurrent refresh changed the view"):
        s.sql("REFRESH MATERIALIZED VIEW r")
    assert s.sql("SELECT id FROM r ORDER BY id").to_pydict() == {"id": [1, 2, 3]}
    s.sql("REFRESH MATERIALIZED VIEW r")
    assert s.sql("SELECT id FROM r ORDER BY id").to_pydict() == {"id": [1, 2, 3]}


def test_competing_refresh_is_rejected_before_udf(session):
    import fcntl
    import os

    s = session
    create(s)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    directory = os.open(s.get_table("a")._dataset().uri, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        with pytest.raises(Exception, match="Concurrent refresh"):
            s.sql("REFRESH MATERIALIZED VIEW a")
        assert CALLS == []
        assert s.get_table("a").version() == "1"
    finally:
        os.close(directory)
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]


def test_failed_full_refresh_keeps_previous_generation(session):
    s = session
    create(s)
    old = definition(s)
    s.sql("INSERT INTO src SELECT 999 AS id")
    with pytest.raises(Exception, match="failed while evaluating row"):
        s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert definition(s) == old
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2]


@pytest.mark.parametrize("key", [None, "id"])
def test_lance_view_without_refresh_settings(session, key):
    view = session.create_materialized_view("a", "SELECT id FROM src", incremental_key=key)
    # The named-refresh release wrote neither scheduling field to Lance.
    stored = view.definition
    del stored["auto_refresh_enabled"]
    del stored["auto_refresh_interval_seconds"]
    view.table._dataset().update_schema_metadata({"daft.mv.definition": json.dumps(stored)})

    session.sql("INSERT INTO src SELECT 3 AS id")
    session.sql("CREATE MATERIALIZED VIEW IF NOT EXISTS a WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
    (result,) = session.refresh_materialized_views()
    assert result.status == "skipped", result.detail
    assert view.definition == stored
    assert session.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2]

    session.sql("REFRESH MATERIALIZED VIEW a")
    assert session.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2, 3]
    session.sql("INSERT INTO src SELECT 4 AS id")
    (result,) = session.refresh_materialized_views()
    assert result.status == "skipped", result.detail
    session.sql("ALTER MATERIALIZED VIEW a SET auto_refresh_enabled = true")
    (result,) = session.refresh_materialized_views()
    assert result.status == "refreshed", result.detail
    assert session.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2, 3, 4]


def test_scheduled_refresh_across_settings_changes(session):
    s = session
    first = s.create_materialized_view(
        "a",
        "SELECT track_id(id) AS id FROM src",
        incremental_key="id",
        auto_refresh_enabled=True,
        auto_refresh_interval_seconds=0,
    )
    s.sql("""
        CREATE MATERIALIZED VIEW b
        WITH (auto_refresh_enabled = true, incremental_key = 'id')
        AS SELECT track_id(id) AS id FROM a
    """)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    result = s.refresh_materialized_views()
    assert [(r.name, r.status) for r in result] == [("home.a", "refreshed"), ("home.b", "refreshed")]
    assert CALLS == [3, 3]
    initial = first.definition
    first.alter(auto_refresh_enabled=False)
    assert first.definition == {**initial, "auto_refresh_enabled": False}
    first.alter(auto_refresh_enabled=True)
    assert first.definition == initial
    results = s.refresh_materialized_views()
    assert not any(r.status == "failed" for r in results)
    assert CALLS == [3, 3]
    s.sql("INSERT INTO src SELECT 4 AS id")
    assert [r.status for r in s.refresh_materialized_views()] == ["refreshed", "refreshed"]
    assert [r.status for r in s.refresh_materialized_views()] == ["skipped", "skipped"]
    assert CALLS == [3, 3, 4, 4]
    assert first.definition["generation"] == initial["generation"]
    assert first.definition["sources"] == {"home.src": "3"}
    assert s.sql("SELECT id FROM b ORDER BY id").to_pydict()["id"] == [1, 2, 3, 4]
    first.refresh(full=True)
    assert first.definition["generation"] != initial["generation"]
    assert first.definition["auto_refresh_enabled"] is True


def test_alter_excludes_another_incremental_writer(session):
    s = session
    create(s)
    table = s.get_table("a")
    before = table.version()
    props = table.properties()
    with table._view_lock(), pytest.raises(Exception, match="Concurrent refresh"):
        s.sql("ALTER MATERIALIZED VIEW a SET auto_refresh_enabled = true")
    assert table.version() == before
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    with pytest.raises(ValueError, match="changed from version"):
        table._set_properties(props, before)
    assert definition(s)["sources"] == {"home.src": "2"}


def test_scheduler_detects_recreated_source_at_same_version(session):
    s = session
    create(s)
    create(s, "b", "a")
    s.sql("ALTER MATERIALIZED VIEW b SET auto_refresh_enabled = true; DROP MATERIALIZED VIEW a")
    create(s)
    CALLS.clear()
    results = {r.name: r for r in s.refresh_materialized_views()}
    assert results["home.b"].status == "failed"
    assert "FULL" in results["home.b"].detail
    assert CALLS == []


def test_scheduled_pass_refreshes_views_of_one_source_together(session):
    # The pass holds one table object for `src`, and the two refreshes read it at the same time.
    s = session
    for name in ("a", "b"):
        create(s, name)
        s.sql(f"ALTER MATERIALIZED VIEW {name} SET auto_refresh_enabled = true")
    for i in range(3, 11):
        s.sql(f"INSERT INTO src SELECT {i} AS id")
        results = sorted((r.name, r.status, r.detail) for r in s.refresh_materialized_views())
        assert results == [("home.a", "refreshed", None), ("home.b", "refreshed", None)]
        assert sorted((r.name, r.status) for r in s.refresh_materialized_views()) == [
            ("home.a", "skipped"),
            ("home.b", "skipped"),
        ]
    for name in ("a", "b"):
        assert s.sql(f"SELECT id FROM {name} ORDER BY id").to_pydict()["id"] == list(range(1, 11))
    assert sorted(CALLS) == sorted([*range(1, 11)] * 2)


def test_unchanged_scheduled_pass_opens_each_table_once(session, monkeypatch):
    s = session
    create(s)
    s.sql("""
        ALTER MATERIALIZED VIEW a SET auto_refresh_enabled = true;
        CREATE MATERIALIZED VIEW total WITH (auto_refresh_enabled = true) AS SELECT count(*) AS n FROM a
    """)
    CALLS.clear()
    opened, _ = count_lookups(s, monkeypatch)
    results = s.refresh_materialized_views()
    assert [(r.name, r.status) for r in results] == [("home.a", "skipped"), ("home.total", "skipped")]
    assert CALLS == []
    assert sorted(opened) == ["a", "src", "total"]

    monkeypatch.undo()
    s.sql("INSERT INTO src SELECT 3 AS id")
    results = s.refresh_materialized_views()
    assert [(r.name, r.status) for r in results] == [("home.a", "refreshed"), ("home.total", "refreshed")]
    assert CALLS == [3]
    assert s.sql("SELECT n FROM total").to_pydict()["n"] == [3]


def test_refresh_with_nothing_new_opens_each_table_once(session, monkeypatch):
    s = session
    create(s)
    CALLS.clear()
    opened, lookups = count_lookups(s, monkeypatch)
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == []
    assert sorted(opened) == ["a", "src"]
    # Each table is described once: not asked for first, and not described again to open it.
    assert sorted(lookups) == [("describe_table", "a"), ("describe_table", "src")]
    assert s.get_table("a").version() == "1"

    monkeypatch.undo()
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2, 3]


def test_select_asks_the_namespace_about_a_table_once(session, monkeypatch):
    s = session
    _, lookups = count_lookups(s, monkeypatch)
    assert s.sql("SELECT id FROM src ORDER BY id").to_pydict() == {"id": [1, 2]}
    # Naming the table finds it, and the read goes to the location that lookup returned.
    assert lookups == [("describe_table", "src")]


def test_a_missing_table_is_reported_as_not_found(session):
    with pytest.raises(Exception, match="Table not found: missing"):
        session.sql("SELECT * FROM missing")


def test_refresh_with_a_new_row_loads_each_table_once(session, monkeypatch):
    s = session
    create(s)
    s.sql("INSERT INTO src SELECT 3 AS id")
    CALLS.clear()
    catalog = type(s.get_catalog("home"))
    loaded = []
    get_table = catalog._get_table

    def counted(self, ident):
        loaded.append(str(ident))
        return get_table(self, ident)

    monkeypatch.setattr(catalog, "_get_table", counted)
    s.sql("REFRESH MATERIALIZED VIEW a")
    # The query is planned over the source the version check already loaded.
    assert sorted(loaded) == ["a", "src"]
    assert CALLS == [3]
    assert definition(s)["sources"] == {"home.src": "2"}


def test_held_table_reads_the_version_it_reports(session):
    s = session
    held = s.get_table("src")
    assert held.version() == "1"
    other = s.get_table("src")._dataset()
    other.insert(daft.from_pydict({"id": [3]}).to_arrow().cast(other.schema))
    other.add_columns({"extra": "id + 1"})

    assert held.version() == "1"
    assert held.schema().column_names() == ["id"]
    assert held.read().to_pydict() == {"id": [1, 2]}
    # A statement looks the table up again.
    assert s.sql("SELECT * FROM src ORDER BY id").to_pydict() == {"id": [1, 2, 3], "extra": [2, 3, 4]}
    # The object's own write moves it forward.
    held.append(daft.from_pydict({"id": [4], "extra": [5]}))
    assert held.version() == "4"
    assert sorted(held.read().to_pydict()["id"]) == [1, 2, 3, 4]


def test_oversized_interval_never_panics(session):
    session.sql("""
        CREATE MATERIALIZED VIEW a WITH (
            auto_refresh_enabled = true, auto_refresh_interval_seconds = 18446744073709551615
        ) AS SELECT id FROM src
    """)
    (result,) = session.refresh_materialized_views()
    assert result.status == "failed"
    assert "supported date range" in result.detail


@pytest.mark.parametrize("as_uri", [False, True])
def test_scheduled_refresh_in_child_namespace(tmp_path, as_uri):
    import lance_namespace as ln

    root = tmp_path / "data % # ü"
    root.mkdir()
    properties = {"root": root.as_uri() if as_uri else str(root)}
    namespace = ["analytics"]
    ln.connect("dir", properties).create_namespace(ln.CreateNamespaceRequest(id=namespace))

    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", properties, namespace), alias="store")
        s.use("store")
        s.sql("""
            CREATE TABLE src AS SELECT 1 AS id;
            CREATE MATERIALIZED VIEW v WITH (incremental_key='id', auto_refresh_enabled=true)
            AS SELECT id FROM store.src WHERE id > 0;
            INSERT INTO store.src SELECT 2 AS id
        """)
        (result,) = s.refresh_materialized_views()
        assert result.status == "refreshed", result.detail
        view = s.open_materialized_view("v")
        generation = view.definition["generation"]
        view.alter(auto_refresh_interval_seconds=0)
        s.sql("INSERT INTO store.src SELECT -1 AS id; REFRESH MATERIALIZED VIEW v")
        assert view.definition["generation"] == generation
        assert view.definition["sources"] == {"store.src": "3"}
        assert s.sql("SELECT id FROM store.v ORDER BY id").to_pydict() == {"id": [1, 2]}
        assert list(tmp_path.rglob(".daft-checkpoints")) == []


@pytest.mark.parametrize("compacted", ["view", "source"])
def test_table_read_between_the_two_commits_of_a_compaction(session, monkeypatch, compacted):
    """A compaction reserves fragment IDs in one commit and rewrites in the next. A reader can arrive between them."""
    s = session
    s.sql("CREATE MATERIALIZED VIEW events WITH (incremental_key='id') AS SELECT id FROM src")
    create(s, "a", "events")
    s.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW events")
    if compacted == "view":
        s.sql("REFRESH MATERIALIZED VIEW a; INSERT INTO src SELECT 4 AS id; REFRESH MATERIALIZED VIEW events")
    name = "a" if compacted == "view" else "events"
    table = type(s.get_table(name))
    dataset = s.get_table(name)._dataset()
    dataset.optimize.compact_files()
    rewrite = dataset.latest_version
    assert isinstance(dataset.read_transaction(rewrite).operation, lance.LanceOperation.Rewrite)
    assert type(dataset.read_transaction(rewrite - 1).operation) is lance.LanceOperation.BaseOperation
    opened = table._dataset

    def between_the_commits(self, version=None):
        asked = rewrite - 1 if self.name == name and version is None else version
        return opened(self, asked)

    CALLS.clear()
    with monkeypatch.context() as m:
        m.setattr(table, "_dataset", between_the_commits)
        assert s.get_table(name).version() == str(rewrite - 1)
        definition(s, name)
        s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == ([4] if compacted == "view" else [3])
    rows = [1, 2, 3, 4] if compacted == "view" else [1, 2, 3]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == rows
    s.sql("INSERT INTO src SELECT 5 AS id; REFRESH MATERIALIZED VIEW events; REFRESH MATERIALIZED VIEW a")
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [*rows, 5]


@pytest.mark.parametrize("source_is_view", [False, True])
@pytest.mark.parametrize("operation", ["compact", "index"])
def test_maintenance_between_refreshes_preserves_progress(session, source_is_view, operation):
    s = session
    if source_is_view:
        s.sql("CREATE MATERIALIZED VIEW events WITH (incremental_key='id') AS SELECT id FROM src")
    source = "events" if source_is_view else "src"
    s.sql(f"""
        CREATE MATERIALIZED VIEW a WITH (incremental_key='id', auto_refresh_enabled=true)
        AS SELECT track_id(id) AS id FROM {source}
    """)
    generation = definition(s)["generation"]
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    if source_is_view:
        s.sql("REFRESH MATERIALIZED VIEW events")
    dataset = s.get_table(source)._dataset()
    assert dataset.has_stable_row_ids
    if operation == "compact":
        dataset.optimize.compact_files()
    else:
        dataset.create_scalar_index("id", "BTREE")
    result = {r.name: r for r in s.refresh_materialized_views()}["home.a"]
    assert result.status == "refreshed", result.detail
    assert CALLS == [3]
    assert definition(s)["generation"] == generation
    assert definition(s)["sources"] == {f"home.{source}": str(dataset.version)}
    assert all(r.status == "skipped" for r in s.refresh_materialized_views())
    s.sql("INSERT INTO src SELECT 4 AS id")
    if source_is_view:
        s.sql("REFRESH MATERIALIZED VIEW events")
    s.sql("REFRESH MATERIALIZED VIEW a")
    assert CALLS == [3, 4]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict()["id"] == [1, 2, 3, 4]


def test_compaction_cannot_hide_a_delete(session):
    s = session
    create(s)
    before = definition(s)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    dataset = s.get_table("src")._dataset()
    dataset.delete("id = 1")
    dataset.optimize.compact_files()
    with pytest.raises(Exception, match="FULL"):
        s.sql("REFRESH MATERIALIZED VIEW a")
    assert definition(s) == before
    assert CALLS == []


def test_expired_source_history_needs_an_explicit_rebuild(session):
    from datetime import timedelta

    s = session
    create(s)
    before = definition(s)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    s.get_table("src")._dataset().cleanup_old_versions(older_than=timedelta(0))
    with pytest.raises(Exception, match=r"version 1.*FULL"):
        s.sql("REFRESH MATERIALIZED VIEW a")
    assert definition(s) == before
    assert CALLS == []
    s.sql("REFRESH MATERIALIZED VIEW a FULL")
    assert sorted(CALLS) == [1, 2, 3]


def test_append_during_compaction_is_processed_once(session):
    from lance.optimize import Compaction

    s = session
    create(s)
    CALLS.clear()
    s.sql("INSERT INTO src SELECT 3 AS id")
    source = s.get_table("src")
    snapshot = source._dataset()
    planned = Compaction.plan(snapshot, options={})
    rewrites = [task.execute(snapshot) for task in planned.tasks]
    assert rewrites
    s.sql("INSERT INTO src SELECT 4 AS id")
    Compaction.commit(source._dataset(), rewrites)
    s.sql("REFRESH MATERIALIZED VIEW a; REFRESH MATERIALIZED VIEW a")
    assert sorted(CALLS) == [3, 4]
    assert s.sql("SELECT id FROM a ORDER BY id").to_pydict() == {"id": [1, 2, 3, 4]}


def test_pending_rows_skip_a_later_key_committed_first(session):
    """The source and sink run locally. The two-worker interruption check lives in examples/modal."""
    from daft.catalog._lance_refresh import pending, stage_keys

    s = session
    s.sql("CREATE MATERIALIZED VIEW a WITH (incremental_key='item') AS SELECT id AS item FROM src")
    s.sql("INSERT INTO src SELECT 3 AS id")
    s.sql("INSERT INTO src SELECT 4 AS id")
    source = s.get_table("src")._dataset()
    target = s.get_table("a")._dataset()

    def remaining(view):
        rows = pending(source, view, 1, "id", "item", None)
        return rows.select(rows["id"].alias("item"))

    # Commit the later key first, with the source position still at v1.
    later = remaining(target).where(daft.col("item") == 4)
    (tx,) = stage_keys(later, target, "item", None)
    assert lance.dataset(target.uri).count_rows() == 2
    target = lance.LanceDataset.commit(target, tx)
    assert remaining(target).to_pydict() == {"item": [3]}
    (tx,) = stage_keys(remaining(target), target, "item", None)
    target = lance.LanceDataset.commit(target, tx)
    assert remaining(target).to_pydict() == {"item": []}
    assert sorted(target.to_table().column("item").to_pylist()) == [1, 2, 3, 4]


def test_pending_rows_cannot_split_a_duplicate_key(session):
    from daft.catalog._lance_refresh import pending

    s = session
    s.sql("CREATE MATERIALIZED VIEW a WITH (incremental_key='id') AS SELECT id FROM src")
    s.sql("INSERT INTO src SELECT 3 AS id UNION ALL SELECT 3 AS id")
    source = s.get_table("src")._dataset()
    target = s.get_table("a")._dataset()
    with pytest.raises(ValueError, match="one input row"):
        pending(source, target, 1, "id", "id", None)
    assert target.count_rows() == 2
