"""Probe: what reading one small table costs through each read path.

The question is whether the seconds a statement takes on an object store come
from Daft's own table readers or from the fork's Lance catalog. The same rows
are stored four ways under one new prefix: Parquet files, a Delta Lake table, a
Lance dataset addressed by URI, and a Lance table in a child namespace of a
`dir` namespace (the catalog's layout). Each is read whole, by the library
alone and through Daft. Everything is written before anything is measured.

Runs on stock Daft from PyPI and on the fork. The two catalog rows need
`daft.Catalog.from_lance`, which only the fork has, and are skipped elsewhere.

Each read runs `repeats` times in one process. Printed per read: S3 requests
received per run (0 on a store without a counter), the first wall time, which
may pay for a new connection, and the median and maximum of the rest.

    probe_stock_read_paths.py [repeats] [files]

`files` is the number of Parquet files, Delta files and Lance fragments each
table has (default 1).

See audit_lib for the store this runs against.
"""

from __future__ import annotations

import importlib.metadata
import statistics
import sys
import time
from typing import Any

import audit_lib as A
import daft_lance
import lance
import lance_namespace as ln
import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet as pq

import daft
from daft.io.object_store_options import io_config_to_storage_options

repeats = int(sys.argv[1]) if len(sys.argv) > 1 else 6
files = int(sys.argv[2]) if len(sys.argv) > 2 else 1
ROWS = 1000

A.configure()
print(A.versions())
try:
    import deltalake

    print(f"deltalake {importlib.metadata.version('deltalake')}")
except ImportError:
    deltalake = None  # type: ignore[assignment]
    print("deltalake not installed: Delta Lake rows skipped")
root = A.new_root("stock")
print(f"root: {root}   {files} file(s) per table, {ROWS} rows each\n")

io = A.io_config()
options = io_config_to_storage_options(io, root) or {}
parts = [
    pa.table({"id": list(range(i * ROWS, (i + 1) * ROWS)), "name": [f"row-{n}" for n in range(ROWS)]})
    for i in range(files)
]

# Parquet: plain files, no table format.
fs = pyarrow.fs.S3FileSystem(
    access_key=A.KEY,
    secret_key=A.SECRET,
    endpoint_override=A.ENDPOINT,
    region=A.REGION,
    scheme="https" if A.ENDPOINT.startswith("https") else "http",
)
pq_dir = f"{root}/parquet"
for i, part in enumerate(parts):
    pq.write_table(part, f"{pq_dir[5:]}/part-{i}.parquet", filesystem=fs)

# Delta Lake: one commit per file.
delta_uri = f"{root}/delta"
delta_options = {**options, "aws_s3_allow_unsafe_rename": "true"}
if deltalake is not None:
    for part in parts:
        deltalake.write_deltalake(delta_uri, part, mode="append", storage_options=delta_options)

# Lance by URI: one fragment per file.
lance_uri = f"{root}/by_uri.lance"
for i, part in enumerate(parts):
    lance.write_dataset(part, lance_uri, storage_options=options, mode="append" if i else "create")

# Lance in a child namespace of a `dir` namespace, as the catalog lays tables out.
ns_properties = {"root": f"{root}/ns", **{f"storage.{k}": v for k, v in options.items()}}
client = ln.connect("dir", ns_properties)
client.create_namespace(ln.CreateNamespaceRequest(id=["scenes"]))
table_id = ["scenes", "t"]
for i, part in enumerate(parts):
    lance.write_dataset(
        part, namespace_client=client, table_id=table_id, storage_options=options, mode="append" if i else "create"
    )

expected = ROWS * files
print(f"{'read':<62} {'requests':>8} {'first_s':>8} {'median_s':>8} {'max_s':>8}  rows")


def run(label: str, fn: Any) -> None:
    time.sleep(0.3)
    before = sum(A.s3_requests().values())
    walls, rows = [], None
    for _ in range(repeats):
        started = time.monotonic()
        try:
            rows = fn()
        except Exception as e:
            print(f"{label:<62} FAILED {type(e).__name__}: {str(e)[:200]}")
            sys.stdout.flush()
            return
        walls.append(time.monotonic() - started)
    time.sleep(0.3)
    used = (sum(A.s3_requests().values()) - before) / repeats
    rest = walls[1:] or walls
    note = "" if rows == expected else f"  WRONG, expected {expected}"
    print(f"{label:<62} {used:>8.1f} {walls[0]:>8.3f} {statistics.median(rest):>8.3f} {max(rest):>8.3f}  {rows}{note}")
    sys.stdout.flush()


def count(df: daft.DataFrame) -> int:
    return len(df.collect())


run(
    "Parquet: pyarrow alone, the files by name",
    lambda: sum(pq.read_table(f"{pq_dir[5:]}/part-{i}.parquet", filesystem=fs).num_rows for i in range(files)),
)
run(
    "Parquet: daft.read_parquet, the files by name",
    lambda: count(daft.read_parquet([f"{pq_dir}/part-{i}.parquet" for i in range(files)], io_config=io)),
)
run("Parquet: daft.read_parquet, the directory", lambda: count(daft.read_parquet(f"{pq_dir}/", io_config=io)))
if deltalake is not None:
    run(
        "Delta Lake: deltalake alone",
        lambda: (deltalake.DeltaTable(delta_uri, storage_options=delta_options).to_pyarrow_table().num_rows),
    )
    run("Delta Lake: daft.read_deltalake", lambda: count(daft.read_deltalake(delta_uri, io_config=io)))
run("Lance by URI: PyLance alone", lambda: lance.dataset(lance_uri, storage_options=options).to_table().num_rows)
run("Lance by URI: daft_lance.read_lance", lambda: count(daft_lance.read_lance(lance_uri, io_config=io)))
run(
    "Lance in a namespace: PyLance alone",
    lambda: (lance.dataset(namespace_client=client, table_id=table_id, storage_options=options).to_table().num_rows),
)
run(
    "Lance in a namespace: daft_lance.read_lance",
    lambda: count(
        daft_lance.read_lance(io_config=io, table_id=table_id, namespace_impl="dir", namespace_properties=ns_properties)
    ),
)

if hasattr(daft.Catalog, "from_lance"):
    catalog = daft.Catalog.from_lance("dir", {"root": f"{root}/ns"}, ["scenes"])
    session = daft.Session()
    session.attach_catalog(catalog, alias="scenes")
    session.set_catalog("scenes")
    run("Lance catalog (fork): SELECT * FROM t", lambda: len(session.sql("SELECT * FROM t").collect()))
    run("Lance catalog (fork): catalog.get_table('t').read()", lambda: count(catalog.get_table("t").read()))
else:
    print("Lance catalog rows skipped: this Daft has no Catalog.from_lance")
