"""Probe: a refresh commit that needs no key column, and a claim made before the work.

PyLance alone, on the S3 server audit_lib names. LanceDB's materialized view
refresh commits an insert-only `Update` whose inserted-rows filter holds one
constant key, so two refreshes that read the same view version conflict
whatever rows they add (lancedb `rust/lancedb/src/materialized_view/refresh.rs`).
PyLance 15.0.0 documents `InsertedRowsFilter` as read-only. Its binding reads
the attributes `field_ids`, `kind` and `payload` from whatever object it is
given (`python/src/transaction.rs`), which is what this probe relies on: an
undocumented path, measured, not a supported API.

Part 1: two such commits from one read version.
Part 2: one such commit after another writer's commit of each kind.
Part 3: a claim, an empty commit with the same constant key made before any
        function is called, and other things Lance has that could serve as one.
Part 4: requests per commit, against today's keyed `merge_insert`.
"""

from __future__ import annotations

import sys
import time
import types
from typing import Any

import audit_lib as A
import lance
import pyarrow as pa

from daft.io.object_store_options import io_config_to_storage_options

A.configure()
print(A.versions())
ROOT = A.new_root("token")
OPTIONS = io_config_to_storage_options(A.io_config(), ROOT)
print(f"root: {ROOT}")
SCHEMA = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
# The constant LanceDB uses: key u64::MAX on the table's first field.
TOKEN = types.SimpleNamespace(
    field_ids=[0],
    kind="exact",
    payload=(2**64 - 1).to_bytes(8, "little"),
    num_bits=None,
    number_of_items=None,
    probability=None,
)
N = [0]


def rows(ids: list[int]) -> pa.Table:
    return pa.table({"id": pa.array(ids, pa.int64()), "name": [f"n{i}" for i in ids]}, schema=SCHEMA)


def new_table() -> tuple[str, int]:
    N[0] += 1
    uri = f"{ROOT}/t{N[0]}"
    lance.write_dataset(rows([1, 2]), uri, storage_options=OPTIONS, enable_stable_row_ids=True)
    return uri, 1


def open_at(uri: str, version: int | None = None) -> lance.LanceDataset:
    return lance.dataset(uri, storage_options=OPTIONS, version=version)


def staged(uri: str, read_version: int, ids: list[int], tag: str, token: Any = TOKEN) -> lance.Transaction:
    fragments = lance.fragment.write_fragments(rows(ids), uri, schema=SCHEMA, storage_options=OPTIONS) if ids else []
    op = lance.LanceOperation.Update(
        removed_fragment_ids=[], updated_fragments=[], new_fragments=fragments, inserted_rows_filter=token
    )
    return lance.Transaction(read_version, op, transaction_properties={"progress": tag})


def commit(uri: str, read_version: int, tx: lance.Transaction, **kwargs: Any) -> str:
    try:
        done = lance.LanceDataset.commit(open_at(uri, read_version), tx, **kwargs)
        return f"committed as v{done.version}"
    except Exception as exc:
        return f"REFUSED {type(exc).__name__}: {str(exc)[:110]}"


def state(uri: str, since: int) -> str:
    ds = open_at(uri)
    table = ds.to_table(with_row_id=True).to_pydict()
    inserted = sorted(
        r
        for b in ds.delta(begin_version=since, end_version=ds.version).get_inserted_rows()
        for r in b.to_pydict()["id"]
    )
    tags = [
        (t.transaction_properties or {}).get("progress")
        for t in ds.get_transactions(ds.version)
        if t and (t.transaction_properties or {}).get("progress")
    ]
    return (
        f"rows {sorted(table['id'])}; row ids {sorted(table['_rowid'])}; "
        f"added since v{since} {inserted}; last progress {tags[0] if tags else None}; v{ds.version}"
    )


print("\nPart 1. Two refresh commits staged from the same view version, committed one after the other")
for label, a, b in (
    ("A adds [3], B adds [3]", [3], [3]),
    ("A adds [3], B adds [4]", [3], [4]),
    ("A adds [3], B adds nothing", [3], []),
    ("A adds nothing, B adds [3]", [], [3]),
    ("A adds nothing, B adds nothing", [], []),
    ("A adds [3, 3], two rows for one source key, B adds nothing", [3, 3], []),
):
    uri, v = new_table()
    ta, tb = staged(uri, v, a, "A"), staged(uri, v, b, "B")
    print(f"  {label}: A {commit(uri, v, ta)}; B {commit(uri, v, tb)}\n      {state(uri, v)}")

print("\nPart 2. One refresh commit, after another writer committed since the version it read")


def compact(uri: str) -> None:
    open_at(uri).optimize.compact_files()


def append(uri: str) -> None:
    lance.write_dataset(rows([9]), uri, storage_options=OPTIONS, mode="append")


def settings(uri: str) -> None:
    open_at(uri).update_schema_metadata({"setting": "changed"})


def index(uri: str) -> None:
    open_at(uri).create_scalar_index("id", "BTREE")


def overwrite(uri: str) -> None:
    lance.write_dataset(rows([7]), uri, storage_options=OPTIONS, mode="overwrite", enable_stable_row_ids=True)


def keyed_merge(uri: str) -> None:
    open_at(uri).merge_insert("id").when_not_matched_insert_all().execute(rows([8]))


for label, other in (
    ("compaction (two commits)", compact),
    ("plain append", append),
    ("schema metadata change, as ALTER MATERIALIZED VIEW makes", settings),
    ("index creation", index),
    ("overwrite, as REFRESH ... FULL makes", overwrite),
    ("merge_insert by another writer, no constant key", keyed_merge),
):
    for retries in (20, 0):
        uri, v = new_table()
        if other is compact:
            append(uri)
            v = 2
        tx = staged(uri, v, [3], "A")
        other(uri)
        print(
            f"  after {label}, max_retries={retries}: {commit(uri, v, tx, max_retries=retries)}\n      {state(uri, v)}"
        )

print("\nPart 3. A claim before the work")
uri, v = new_table()
claim_a = lance.Transaction(
    v,
    lance.LanceOperation.Update(
        removed_fragment_ids=[], updated_fragments=[], new_fragments=[], inserted_rows_filter=TOKEN
    ),
    transaction_properties={"claim": "A, source versions 4..7"},
)
claim_b = lance.Transaction(
    v,
    lance.LanceOperation.Update(
        removed_fragment_ids=[], updated_fragments=[], new_fragments=[], inserted_rows_filter=TOKEN
    ),
    transaction_properties={"claim": "B, source versions 4..7"},
)
print(f"  empty constant-key commit as a claim: A {commit(uri, v, claim_a)}; B {commit(uri, v, claim_b)}")
latest = open_at(uri)
print(
    f"      what a third refresher reads at v{latest.version}: {latest.read_transaction(latest.version).transaction_properties}"
)
publish = staged(uri, latest.version, [3], "A published")
print(f"      A then publishes from its claim: {commit(uri, latest.version, publish)}; {state(uri, v)}")

uri, v = new_table()
one, two = open_at(uri, v), open_at(uri, v)
out = []
for name, ds in (("A", one), ("B", two)):
    try:
        ds.update_config({"refresh.claim": name})
        out.append(f"{name} committed as v{ds.version}")
    except Exception as exc:
        out.append(f"{name} REFUSED {type(exc).__name__}: {str(exc)[:110]}")
print(f"  update_config of one key from two handles at v{v}: {'; '.join(out)}; config now {open_at(uri).config()}")

uri, v = new_table()
out = []
for name in ("A", "B"):
    try:
        open_at(uri, v).tags.create("refresh-claim", v)
        out.append(f"{name} created the tag")
    except Exception as exc:
        out.append(f"{name} REFUSED {type(exc).__name__}: {str(exc)[:110]}")
print(f"  tags.create of one name by two writers, one after the other: {'; '.join(out)}")

print("\nPart 4. S3 requests per commit (0 on a store without a counter), and wall time")


def cost(label: str, fn: Any) -> None:
    time.sleep(0.3)
    before, started = sum(A.s3_requests().values()), time.monotonic()
    result = fn()
    wall = time.monotonic() - started
    time.sleep(0.3)
    print(f"  {label:<74} {sum(A.s3_requests().values()) - before:>4} requests  {wall:6.2f} s  {result or ''}")
    sys.stdout.flush()


for fragments in (1, 40):
    uri, v = new_table()
    for i in range(fragments - 1):
        lance.write_dataset(rows([100 + i]), uri, storage_options=OPTIONS, mode="append")
    held = open_at(uri)
    v = held.version
    cost(
        f"view of {fragments} fragment(s): claim (empty constant-key commit)",
        lambda: commit(uri, v, staged(uri, v, [], "claim")),
    )
    v += 1
    cost(
        f"view of {fragments} fragment(s): write 1 row and commit with the constant key",
        lambda: commit(uri, v, staged(uri, v, [3], "publish")),
    )
    cost(
        f"view of {fragments} fragment(s): plain append of 1 row",
        lambda: lance.write_dataset(rows([4]), uri, storage_options=OPTIONS, mode="append") and None,
    )
    pk = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"lance-schema:unenforced-primary-key": b"true"}),
            pa.field("name", pa.string()),
        ]
    )
    N[0] += 1
    keyed = f"{ROOT}/t{N[0]}"
    lance.write_dataset(rows([1, 2]).cast(pk), keyed, storage_options=OPTIONS, enable_stable_row_ids=True)
    for i in range(fragments - 1):
        lance.write_dataset(rows([100 + i]).cast(pk), keyed, storage_options=OPTIONS, mode="append")

    def merge() -> str:
        ds = open_at(keyed)
        tx, _ = ds.merge_insert("id").when_not_matched_insert_all().execute_uncommitted(rows([3]).cast(pk))
        return f"committed as v{lance.LanceDataset.commit(ds, tx).version}"

    cost(f"view of {fragments} fragment(s): today's keyed merge_insert of 1 row, with its open", merge)
