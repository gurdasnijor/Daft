"""Native materialized views in an S3-backed Lance directory namespace."""

from __future__ import annotations

import json

import pytest

import daft
from tests.conftest import get_tests_daft_runner_name

from .conftest import minio_create_bucket

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(get_tests_daft_runner_name() != "native", reason="Incremental views require the native runner"),
]


def test_s3_incremental_refresh_in_child_namespace(minio_io_config):
    ln = pytest.importorskip("lance_namespace")
    daft_lance = pytest.importorskip("daft_lance")
    if not hasattr(daft_lance, "read_lance_changes"):
        pytest.skip("Requires daft-lance with reads of the rows added")

    config = minio_io_config.s3
    with minio_create_bucket(minio_io_config) as bucket:
        props = {"root": f"s3://{bucket}/catalog"}
        ns = ["analytics"]
        with daft.planning_config_ctx(default_io_config=minio_io_config):
            catalog = daft.Catalog.from_lance("dir", props, ns)
        catalog.client.create_namespace(ln.CreateNamespaceRequest(id=ns))
        with daft.Session() as session:
            session.attach_catalog(catalog, alias="store")
            session.sql("""
                CREATE TABLE src AS SELECT 1 AS id;
                CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id')
                AS SELECT id FROM store.src WHERE id > 0;
                INSERT INTO src SELECT 2 AS id
            """)
            generation = json.loads(session.get_table("v").properties()["daft.mv.definition"])["generation"]
            session.sql("REFRESH MATERIALIZED VIEW v")
            session.sql("INSERT INTO src SELECT 3 AS id; REFRESH MATERIALIZED VIEW v")
            session.sql("INSERT INTO src SELECT -1 AS id; REFRESH MATERIALIZED VIEW v")
            before = json.loads(session.get_table("v").properties()["daft.mv.definition"])
            assert before["sources"] == {"store.src": "4"}
            assert before["generation"] == generation
            assert config.key_id not in json.dumps(before)
            assert config.access_key not in json.dumps(before)
            assert config.endpoint_url not in json.dumps(before)

        with daft.Session() as reopened:
            with daft.planning_config_ctx(default_io_config=minio_io_config):
                reopened.attach_catalog(daft.Catalog.from_lance("dir", props, ns), alias="store")
            table = reopened.get_table("v")
            assert json.loads(table.properties()["daft.mv.definition"]) == before
            version = table.version()
            reopened.sql("REFRESH MATERIALIZED VIEW v")
            assert reopened.get_table("v").version() == version
            assert reopened.sql("SELECT id FROM v ORDER BY id").to_pydict()["id"] == [1, 2, 3]
