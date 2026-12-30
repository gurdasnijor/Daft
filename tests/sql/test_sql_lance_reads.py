"""Reads of a Lance catalog table through SQL."""

from __future__ import annotations

import pytest

import daft

pytest.importorskip("lance")
pytest.importorskip("daft_lance")

from tests.conftest import get_tests_daft_runner_name

pytestmark = pytest.mark.skipif(get_tests_daft_runner_name() != "native", reason="Native runner only")


@pytest.fixture
def session(tmp_path):
    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", {"root": str(tmp_path)}), alias="home")
        # Three writes, so three fragments.
        s.sql("CREATE TABLE t AS SELECT 1 AS id")
        s.sql("INSERT INTO t SELECT 2 AS id")
        s.sql("INSERT INTO t SELECT 3 AS id")
        yield s


@pytest.mark.parametrize("sql", ["SELECT count(*) FROM t", "SELECT count(*) AS n FROM t"])
def test_count_star_is_answered_by_the_table_and_not_by_reading_its_fragments(session, capsys, sql):
    df = session.sql(sql)
    df.explain(show_all=True)
    plan = capsys.readouterr().out
    # SQL names the count, and the count still reaches the scan, as `DataFrame.count_rows()` does.
    assert "Aggregation pushdown = count(" in plan
    assert "Num Scan Tasks = 1" in plan
    assert list(df.to_pydict().values()) == [[3]]


def test_count_star_over_a_filter_counts_the_rows_that_pass(session):
    assert session.sql("SELECT count(*) AS n FROM t WHERE id > 1").to_pydict() == {"n": [2]}


def other_catalog(tmp_path):
    """The same tables through another catalog object, as another process sees them."""
    return daft.Catalog.from_lance("dir", {"root": str(tmp_path)})


def ids(s, table="t"):
    return s.sql(f"SELECT id FROM {table} ORDER BY id").to_pydict()["id"]


def test_a_table_the_catalog_holds_is_read_at_its_latest_version(session, tmp_path, monkeypatch):
    assert ids(session) == [1, 2, 3]
    other_catalog(tmp_path).get_table("t").append(daft.from_pydict({"id": [4]}))

    client = type(session.get_table("t").catalog.client)
    described = []
    describe = client.describe_table
    monkeypatch.setattr(
        client, "describe_table", lambda self, r, *a, **k: described.append(r.id) or describe(self, r, *a, **k)
    )
    # The namespace is not asked again where the table is, and the read sees the append.
    assert ids(session) == [1, 2, 3, 4]
    assert described == []


def test_a_table_dropped_elsewhere_is_not_found(session, tmp_path):
    assert ids(session) == [1, 2, 3]
    other_catalog(tmp_path).drop_table("t")
    with pytest.raises(Exception, match="Table not found: t"):
        session.sql("SELECT * FROM t")


def test_a_table_created_again_elsewhere_is_read_as_it_is_now(session, tmp_path):
    assert ids(session) == [1, 2, 3]
    other = other_catalog(tmp_path)
    other.drop_table("t")
    with daft.Session() as s:
        s.attach_catalog(other, alias="home")
        s.sql("CREATE TABLE t AS SELECT 7 AS id, 'seven' AS name")
    assert session.sql("SELECT * FROM t").to_pydict() == {"id": [7], "name": ["seven"]}
    session.sql("INSERT INTO t SELECT 8 AS id, 'eight' AS name")
    assert ids(session) == [7, 8]


def test_sessions_that_share_a_catalog_read_and_write_at_the_same_time(session, tmp_path):
    """A server attaches one catalog to a session for each request, and runs the requests on threads."""
    from concurrent.futures import ThreadPoolExecutor

    catalog = session.get_catalog("home")
    session.sql("CREATE TABLE u AS SELECT 0 AS id")

    def request(number: int) -> list[int]:
        with daft.Session() as s:
            s.attach_catalog(catalog, alias="home")
            if number % 2:
                s.sql(f"INSERT INTO u SELECT {number} AS id")
            seen = ids(s, "u")
            # A read sees whole commits, and a session sees its own write.
            assert seen[0] == 0 and (number in seen or not number % 2)
            return ids(s)

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(request, range(1, 25)))
    assert results == [[1, 2, 3]] * 24
    assert ids(session, "u") == [0, *range(1, 25, 2)]
