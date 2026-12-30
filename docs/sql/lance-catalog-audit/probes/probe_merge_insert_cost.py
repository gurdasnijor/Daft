"""Probe: what publishing one new row costs as a keyed Lance table grows.

PyLance alone on the S3 server, no Daft. Compares the two ways a refresh could
publish its rows: a plain append (what the incremental path does today, and
which lets two writers duplicate rows) and `merge_insert` on a declared
primary key (which does not). Each round publishes one row from a fresh
handle, as a refresh in a new process would.

    probe_merge_insert_cost.py [rounds]

Local S3-compatible server only (see audit_lib). One-row batches into a table
of at most a few dozen rows: this shows how the request count grows with the
number of fragments, not what a large table costs in bytes or time.
"""

from __future__ import annotations

import sys

import audit_lib as A
import lance
import pyarrow as pa

rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 40
PK = {"lance-schema:unenforced-primary-key": "true"}
schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata=PK), pa.field("payload", pa.string())])
options = {
    "endpoint_url": A.ENDPOINT,
    "access_key_id": A.KEY,
    "secret_access_key": A.SECRET,
    "region": "us-east-1",
    "allow_http": "true",
}
print("pylance", lance.__version__)


def rows(*ids: int) -> pa.Table:
    return pa.table({"id": pa.array(ids, pa.int64()), "payload": [f"row {i}" for i in ids]}, schema=schema)


def run(label: str, publish, maintain=None) -> None:  # type: ignore[no-untyped-def]
    uri = A.new_root("mergecost") + "/t.lance"
    lance.write_dataset(rows(0), uri, storage_options=options, enable_stable_row_ids=True)
    shown = {1, 2, 5, 10, 20, 30, 40, rounds}
    print(f"\n===== {label} =====\nround  requests  GET  LIST  PUT  fragments")
    first = last = 0
    for r in range(1, rounds + 1):
        before = A.s3_requests()
        publish(lance.dataset(uri, storage_options=options), r)
        delta = A.s3_requests() - before
        total = sum(delta.values())
        first, last = first or total, total
        if maintain is not None and r % 10 == 0:
            maintain(lance.dataset(uri, storage_options=options))
        if r in shown:
            ds = lance.dataset(uri, storage_options=options)
            print(
                f"{r:5d}  {total:8d}  {delta['GET']:3d}  {delta['LIST']:4d}  {delta['PUT']:3d}  {len(ds.get_fragments()):9d}"
            )
    ds = lance.dataset(uri, storage_options=options)
    assert sorted(ds.to_table()["id"].to_pylist()) == list(range(rounds + 1)), "rows are wrong"
    print(f"round 1: {first} requests. round {rounds}: {last} requests. rows correct: yes")


def append(ds: lance.LanceDataset, r: int) -> None:
    lance.write_dataset(rows(r), ds, mode="append", storage_options=options)


def merge(ds: lance.LanceDataset, r: int) -> None:
    ds.merge_insert("id").when_not_matched_insert_all().execute(rows(r))


def compact(ds: lance.LanceDataset) -> None:
    ds.optimize.compact_files()


def compact_and_index(ds: lance.LanceDataset) -> None:
    ds.optimize.compact_files()
    ds = lance.dataset(ds.uri, storage_options=options)
    if not ds.list_indices():
        ds.create_scalar_index("id", "BTREE")
    else:
        ds.optimize.optimize_indices()


run("append", append)
run("merge_insert on the primary key", merge)
run("merge_insert on the primary key, compacted every 10 rounds", merge, compact)
run("merge_insert on the primary key, compacted and BTREE-indexed every 10 rounds", merge, compact_and_index)
