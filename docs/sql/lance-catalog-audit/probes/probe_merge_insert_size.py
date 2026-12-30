"""Probe: does a keyed `merge_insert` cost more with more rows, or with more fragments?

PyLance alone on the S3 server, no Daft. Builds a table of N keys spread over F
fragments, then publishes one new row with `merge_insert` on the primary key
from a fresh handle, as an incremental refresh does. Reports the requests the
server received, the bytes it sent back, and the wall time, for a range of N
and F, with and without a BTREE index on the key. A plain append to the same
table is the baseline.

    probe_merge_insert_size.py

Local S3-compatible server only (see audit_lib): request and byte counts carry
over to a real store, wall times do not. Keys are 8-byte integers; a string
key column is larger in proportion. One new row per publish.
"""

from __future__ import annotations

import re
import time
import urllib.request

import audit_lib as A
import lance
import pyarrow as pa

PK = {"lance-schema:unenforced-primary-key": "true"}
schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata=PK), pa.field("payload", pa.string())])
options = {
    "endpoint_url": A.ENDPOINT,
    "access_key_id": A.KEY,
    "secret_access_key": A.SECRET,
    "region": "us-east-1",
    "allow_http": "true",
}


def sent_bytes() -> int:
    text = urllib.request.urlopen(A.METRICS, timeout=5).read().decode()
    found = re.search(rf'^SeaweedFS_s3_bucket_traffic_sent_bytes_total\{{bucket="{A.BUCKET}"\}} (\S+)', text, re.M)
    return int(float(found.group(1))) if found else 0


def rows(start: int, stop: int) -> pa.Table:
    return pa.table({"id": pa.array(range(start, stop), pa.int64()), "payload": ["p"] * (stop - start)}, schema=schema)


def cost(fn) -> str:  # type: ignore[no-untyped-def]
    time.sleep(0.4)
    requests, sent, began = A.s3_requests(), sent_bytes(), time.monotonic()
    fn()
    wall = time.monotonic() - began
    time.sleep(0.4)
    delta = A.s3_requests() - requests
    return f"{sum(delta.values()):8d}  {delta['GET']:5d}  {(sent_bytes() - sent) / 1024:12,.0f}  {wall:6.2f}"


def run(n: int, fragments: int, index: bool) -> None:
    uri = A.new_root("mergesize") + "/t.lance"
    per_file = n // fragments
    for start in range(0, n, per_file):
        lance.write_dataset(
            rows(start, start + per_file),
            uri,
            mode="append" if start else "create",
            storage_options=options,
            enable_stable_row_ids=True,
            max_rows_per_file=per_file,
        )
    ds = lance.dataset(uri, storage_options=options)
    if index:
        ds.create_scalar_index("id", "BTREE")
    assert ds.count_rows() == n and len(ds.get_fragments()) == fragments, (ds.count_rows(), len(ds.get_fragments()))
    merged = cost(
        lambda: (
            lance.dataset(uri, storage_options=options)
            .merge_insert("id")
            .when_not_matched_insert_all()
            .execute(rows(n, n + 1))
        )
    )
    held = cost(
        lambda: (
            lance.dataset(uri, storage_options=options)
            .merge_insert("id")
            .when_not_matched_insert_all()
            .execute(rows(n, n + 1))
        )
    )
    appended = cost(lambda: lance.write_dataset(rows(n + 1, n + 2), uri, mode="append", storage_options=options))
    assert lance.dataset(uri, storage_options=options).count_rows() == n + 2
    label = f"{n:>9,}  {fragments:>9}  {'BTREE' if index else 'none':>5}"
    print(f"{label}  merge_insert, new key    {merged}")
    print(f"{label}  merge_insert, held key   {held}")
    print(f"{label}  append                   {appended}")


print("pylance", lance.__version__)
print("\n     rows  fragments  index  publish one row          requests    GET  KiB from server  wall s")
for n, fragments in (
    (1_000, 1),
    (100_000, 1),
    (1_000_000, 1),
    (4_000_000, 1),
    (1_000_000, 10),
    (1_000_000, 40),
    (4_000_000, 40),
):
    run(n, fragments, index=False)
for n, fragments in ((4_000_000, 1), (4_000_000, 40)):
    run(n, fragments, index=True)
