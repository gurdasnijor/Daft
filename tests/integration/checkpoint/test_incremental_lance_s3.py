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
    pytest.importorskip("daft_lance")
    from daft_lance import lance_data_sink

    if not hasattr(lance_data_sink, "DAFT_CHECKPOINT_IDS"):
        pytest.skip("Requires daft-lance with transaction properties")

    config = minio_io_config.s3
    with minio_create_bucket(minio_io_config) as bucket:
        props = {
            "root": f"s3://{bucket}/catalog",
            "storage.aws_endpoint": config.endpoint_url,
            "storage.aws_region": "us-east-1",
            "storage.aws_allow_http": "true",
            "storage.aws_access_key_id": config.key_id,
            "storage.aws_secret_access_key": config.access_key,
        }
        ns = ["analytics"]
        ln.connect("dir", props).create_namespace(ln.CreateNamespaceRequest(id=ns))
        with daft.Session() as session:
            session.attach_catalog(daft.Catalog.from_lance("dir", props, ns), alias="store")
            session.sql("""
                CREATE TABLE src AS SELECT 1 AS id;
                CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true)
                AS SELECT id FROM store.src WHERE id > 0;
                INSERT INTO src SELECT 2 AS id
            """)
            view = session.open_materialized_view("v")
            generation = view.definition["generation"]
            (first,) = session.refresh_materialized_views()
            assert first.status == "refreshed", first.detail
            view.alter(auto_refresh_interval_seconds=0)
            session.sql("INSERT INTO src SELECT 3 AS id")
            (second,) = session.refresh_materialized_views()
            assert second.status == "refreshed", second.detail
            session.sql("INSERT INTO src SELECT -1 AS id; REFRESH MATERIALIZED VIEW v")
            before = view.definition
            assert before["sources"] == {"store.src": "4"}
            assert before["generation"] == generation
            assert config.key_id not in json.dumps(before)
            assert config.access_key not in json.dumps(before)

        with daft.Session() as reopened:
            reopened.attach_catalog(daft.Catalog.from_lance("dir", props, ns), alias="store")
            assert reopened.open_materialized_view("v").definition == before
            (unchanged,) = reopened.refresh_materialized_views()
            assert unchanged.status == "skipped", unchanged.detail
            assert reopened.sql("SELECT id FROM v ORDER BY id").to_pydict()["id"] == [1, 2, 3]
