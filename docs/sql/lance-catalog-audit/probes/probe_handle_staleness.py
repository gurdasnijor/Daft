"""Probe: what a held Lance table object and a scheduled pass report after outside changes.

A table object is held while someone else writes to the table. A scheduled
pass meets a view it cannot plan, a chain of views, and an incremental view
whose checkpoint files are gone.

Run once per build (main wheel, PR wheel) and compare the outputs.

Local S3-compatible server only (see audit_lib). Bypasses: real latency, real
concurrency (the "other writer" is PyLance in the same process, between calls).
"""

from __future__ import annotations

import audit_lib as A
import lance
import pyarrow as pa

import daft

A.configure()
A.install_open_counter()
print(A.versions())
root = A.new_root("stale")
catalog = A.lance_catalog(root, "scenes")
storage = catalog._storage_options


def other_writer_appends(name: str, value: int) -> None:
    ds = lance.dataset(namespace_client=catalog.client, table_id=["scenes", name], storage_options=storage)
    lance.write_dataset(pa.table({"id": pa.array([value], pa.int64())}), ds, mode="append")


def other_writer_adds_column(name: str) -> None:
    ds = lance.dataset(namespace_client=catalog.client, table_id=["scenes", name], storage_options=storage)
    ds.add_columns({"extra": "id + 100"})


@daft.func
def tag(i: int) -> int:
    return i


def statuses(results):  # type: ignore[no-untyped-def]
    return [(r.name.split(".")[-1], r.status, (r.detail or "")[:160]) for r in results]


with daft.Session() as s:
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    s.attach_function(tag)
    s.sql("CREATE TABLE src AS SELECT 1 AS id")

    print("\n===== 1. one table object, held across another writer's commits =====")
    t = catalog.get_table("src")
    print("held object: version()", t.version(), " schema", t.schema().column_names(), " rows", t.read().count_rows())
    other_writer_appends("src", 2)
    other_writer_adds_column("src")
    fresh = catalog.get_table("src")
    print("after another writer appended a row and added a column:")
    print("   held object:  version()", t.version(), " schema()", t.schema().column_names())
    print("   held object:  read() columns", t.read().column_names, " rows", t.read().count_rows())
    print("   fresh object: version()", fresh.version(), " schema()", fresh.schema().column_names())
    print(
        "   held object agrees with itself (schema() == read() columns):",
        t.schema().column_names() == t.read().column_names,
    )

    print("\n===== 2. a view whose query this session cannot plan =====")
    s.sql("CREATE TABLE src2 AS SELECT 1 AS id")
    s.sql("CREATE MATERIALIZED VIEW uses_udf WITH (auto_refresh_enabled = true) AS SELECT tag(id) AS id FROM src2")

with daft.Session() as other:
    # A second session, as a scheduler process would be, without the function attached.
    other.attach_catalog(catalog, alias="store")
    other.use("store")
    print("scheduled pass, nothing changed, function not attached:", statuses(other.refresh_materialized_views()))
    other.sql("INSERT INTO src2 SELECT 2 AS id")
    print("scheduled pass, one new row, function not attached:   ", statuses(other.refresh_materialized_views()))

with daft.Session() as s:
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    s.attach_function(tag)
    print("\n===== 3. a temporary table with the same name as a view's source =====")
    s.sql("CREATE TABLE src3 AS SELECT 1 AS id")
    s.sql("CREATE MATERIALIZED VIEW over_src3 WITH (auto_refresh_enabled = true) AS SELECT id FROM src3")
    s.create_temp_table("src3", daft.from_pydict({"id": [999]}))
    print(
        "scheduled pass, catalog source unchanged, temp table shadows it:",
        [x for x in statuses(s.refresh_materialized_views()) if x[0] == "over_src3"],
    )
    print("   rows of over_src3:", catalog.get_table("over_src3").read().to_pydict())
    other_writer_appends("src3", 2)
    print(
        "scheduled pass, catalog source has one new row, temp table shadows it:",
        [x for x in statuses(s.refresh_materialized_views()) if x[0] == "over_src3"],
    )
    print("   rows of over_src3:", catalog.get_table("over_src3").read().sort("id").to_pydict())

    print("\n===== 4. a chain of views refreshed in one scheduled pass =====")
    # full2 reads full1 reads src4; inc_top reads inc (incremental) reads src4.
    s.sql("CREATE TABLE src4 AS SELECT 1 AS id")
    s.sql("CREATE MATERIALIZED VIEW full1 WITH (auto_refresh_enabled = true) AS SELECT id FROM src4")
    s.sql("CREATE MATERIALIZED VIEW full2 WITH (auto_refresh_enabled = true) AS SELECT id FROM full1")
    s.sql(
        "CREATE MATERIALIZED VIEW inc WITH (auto_refresh_enabled = true, incremental_key = 'id') AS SELECT id FROM src4"
    )
    s.sql("CREATE MATERIALIZED VIEW inc_top WITH (auto_refresh_enabled = true) AS SELECT count(*) AS n FROM inc")
    chain = ("full1", "full2", "inc", "inc_top")
    s.sql("INSERT INTO src4 SELECT 2 AS id")
    print("one pass after one new row:", [x[:2] for x in statuses(s.refresh_materialized_views()) if x[0] in chain])
    print(
        "   full2 rows:",
        catalog.get_table("full2").read().sort("id").to_pydict(),
        " inc_top:",
        catalog.get_table("inc_top").read().to_pydict(),
    )
    print("second pass, nothing new:  ", [x[:2] for x in statuses(s.refresh_materialized_views()) if x[0] in chain])

    print("\n===== 5. an incremental view whose checkpoint files are gone =====")
    import json

    from pyarrow import fs

    s.sql("CREATE TABLE src5 AS SELECT 1 AS id")
    s.sql(
        "CREATE MATERIALIZED VIEW inc5 WITH (auto_refresh_enabled = true, incremental_key = 'id') AS SELECT id FROM src5"
    )
    s.sql("INSERT INTO src5 SELECT 2 AS id")
    print("pass after one new row:", [x[:2] for x in statuses(s.refresh_materialized_views()) if x[0] == "inc5"])
    generation = json.loads(catalog.get_table("inc5").properties()["daft.mv.definition"])["generation"]
    s3 = fs.S3FileSystem(
        endpoint_override=A.ENDPOINT.removeprefix("http://"),
        scheme="http",
        access_key=A.KEY,
        secret_key=A.SECRET,
        region="us-east-1",
    )
    prefix = root.removeprefix("s3://") + "/.daft-checkpoints/" + generation.replace("-", "")
    before = len(s3.get_file_info(fs.FileSelector(prefix, recursive=True)))
    s3.delete_dir_contents(prefix)
    print(f"deleted {before} checkpoint objects under .daft-checkpoints/<generation>")
    print(
        "scheduled pass, source unchanged, checkpoints gone:",
        [x for x in statuses(s.refresh_materialized_views()) if x[0] == "inc5"],
    )
    s.sql("INSERT INTO src5 SELECT 3 AS id")
    print(
        "scheduled pass, one new row, checkpoints gone:     ",
        [x for x in statuses(s.refresh_materialized_views()) if x[0] == "inc5"],
    )
    print("   rows of inc5:", catalog.get_table("inc5").read().sort("id").to_pydict())
