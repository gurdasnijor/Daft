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
