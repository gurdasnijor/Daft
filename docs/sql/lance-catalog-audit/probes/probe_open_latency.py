"""Probe: what one namespace lookup, one dataset open and one transaction read cost.

PyLance and lance-namespace alone, no Daft statement. A table of one row in a
child namespace of a `dir` namespace, as the catalog lays tables out. Each
operation runs `repeats` times; the first is printed apart because it may pay
for a new connection. Printed per operation: S3 requests received (0 on a store
without a counter) and wall time.

    probe_open_latency.py [repeats]

See audit_lib for the store this runs against.
"""

from __future__ import annotations

import statistics
import sys
import time
from typing import Any

import audit_lib as A
import lance
import lance_namespace as ln
import pyarrow as pa

repeats = int(sys.argv[1]) if len(sys.argv) > 1 else 10
A.configure()
print(A.versions())
root = A.new_root("latency")
catalog = A.lance_catalog(root, "scenes")
client, options = catalog.client, catalog._storage_options  # type: ignore[attr-defined]
table_id = ["scenes", "t"]
lance.write_dataset(
    pa.table({"id": [1]}), namespace_client=client, table_id=table_id, storage_options=options, mode="create"
)
held = lance.dataset(namespace_client=client, table_id=table_id, storage_options=options)
uri = held.uri
lance.write_dataset(pa.table({"id": [2]}), uri, storage_options=options, mode="append")
print(f"root: {root}\n")
print(f"{'operation':<58} {'requests':>8} {'first_s':>8} {'median_s':>8} {'max_s':>8}")


def run(label: str, fn: Any) -> None:
    time.sleep(0.3)
    before = sum(A.s3_requests().values())
    walls = []
    for _ in range(repeats):
        started = time.monotonic()
        fn()
        walls.append(time.monotonic() - started)
    time.sleep(0.3)
    used = (sum(A.s3_requests().values()) - before) / repeats
    rest = walls[1:] or walls
    print(f"{label:<58} {used:>8.1f} {walls[0]:>8.3f} {statistics.median(rest):>8.3f} {max(rest):>8.3f}")
    sys.stdout.flush()


session = lance.Session()
run("namespace table_exists", lambda: client.table_exists(ln.TableExistsRequest(id=table_id)))
run("namespace describe_table", lambda: client.describe_table(ln.DescribeTableRequest(id=table_id)))
run("open by URI", lambda: lance.dataset(uri, storage_options=options))
run("open by URI, one shared lance.Session", lambda: lance.dataset(uri, storage_options=options, session=session))
run("open by URI at a version", lambda: lance.dataset(uri, storage_options=options, version=1))
run(
    "open through the namespace (as LanceTable._dataset)",
    lambda: lance.dataset(namespace_client=client, table_id=table_id, storage_options=options),
)
run(
    "open through the namespace, one shared lance.Session",
    lambda: lance.dataset(namespace_client=client, table_id=table_id, storage_options=options, session=session),
)
run("held handle: checkout_latest", lambda: held.checkout_latest())
latest = held.version
run("held handle: read_transaction(latest)", lambda: held.read_transaction(latest))
run("held handle: read_transaction(latest - 1)", lambda: held.read_transaction(latest - 1))
run("held handle: checkout_version(latest - 1)", lambda: held.checkout_version(latest - 1))
run("held handle: count_rows", lambda: held.count_rows())

print("\nnamespace lookups as the namespace gains tables (requests per call):")
print(f"{'tables in the namespace':<26} {'table_exists':>12} {'describe_table':>14} {'median_s':>9}")
for n in range(2, 13):
    lance.write_dataset(
        pa.table({"id": [1]}),
        namespace_client=client,
        table_id=["scenes", f"t{n}"],
        storage_options=options,
        mode="create",
    )
    if n not in (2, 3, 4, 6, 8, 12):
        continue
    time.sleep(0.3)
    a = sum(A.s3_requests().values())
    for _ in range(5):
        client.table_exists(ln.TableExistsRequest(id=table_id))
    time.sleep(0.3)
    b = sum(A.s3_requests().values())
    walls = []
    for _ in range(5):
        started = time.monotonic()
        client.describe_table(ln.DescribeTableRequest(id=table_id))
        walls.append(time.monotonic() - started)
    time.sleep(0.3)
    c = sum(A.s3_requests().values())
    print(f"{n:<26} {(b - a) / 5:>12.1f} {(c - b) / 5:>14.1f} {statistics.median(walls):>9.3f}")
