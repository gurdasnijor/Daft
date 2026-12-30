"""Probe: which pairs of keyed `merge_insert` commits Lance refuses.

PyLance alone on local disk, no Daft. Two writers open the table at the same
version, each stages a `merge_insert` on the table's primary key and tags its
transaction, then both commit, A first. This is the commit an incremental
refresh makes: its rows, plus its progress in the transaction properties.

Shows whether the second commit is refused, and whose tag the table's latest
transaction carries afterwards, for `max_retries` 0 and the default 20. The
last two cases pair a `merge_insert` with an `Overwrite`, the commit a full
refresh makes.

    probe_merge_insert_races.py

Local disk, the two commits one after the other from handles opened before
either wrote. Not two processes and not object storage.
"""

from __future__ import annotations

import dataclasses
import tempfile

import lance
import pyarrow as pa

PRIMARY_KEY = b"lance-schema:unenforced-primary-key"
schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata={PRIMARY_KEY: b"true"})])


def rows(ids: list[int]) -> pa.Table:
    return pa.table({"id": pa.array(ids, pa.int64())}, schema=schema)


def stage(ds: lance.LanceDataset, ids: list[int], tag: str) -> lance.Transaction:
    staged, _ = ds.merge_insert("id").when_not_matched_insert_all().execute_uncommitted(rows(ids))
    return dataclasses.replace(staged, transaction_properties={"progress": tag})


def run(a_ids: list[int], b_ids: list[int], retries: int) -> None:
    uri = tempfile.mkdtemp(prefix="mergeraces_")
    lance.write_dataset(rows([1, 2]), uri, enable_stable_row_ids=True)
    a, b = lance.dataset(uri), lance.dataset(uri)
    staged = (("A", a, stage(a, a_ids, "A")), ("B", b, stage(b, b_ids, "B")))
    outcome = []
    for name, handle, transaction in staged:
        try:
            lance.LanceDataset.commit(handle, transaction, max_retries=retries)
            outcome.append(f"{name} committed")
        except lance.commit.CommitConflictError:
            outcome.append(f"{name} CommitConflictError")
    ds = lance.dataset(uri)
    ids = sorted(ds.to_table().to_pydict()["id"])
    tag = ds.get_transactions(1)[0].transaction_properties.get("progress")
    print(f"  A adds {a_ids!s:<4} B adds {b_ids!s:<4} -> {', '.join(outcome)}; rows {ids}; latest progress tag {tag}")


def overwrite(uri: str, ids: list[int]) -> lance.Transaction:
    fragments = lance.fragment.write_fragments(rows(ids), uri, schema=schema)
    return lance.Transaction(
        1, lance.LanceOperation.Overwrite(schema, fragments), transaction_properties={"progress": "full"}
    )


def run_with_overwrite(overwrite_first: bool, retries: int) -> None:
    uri = tempfile.mkdtemp(prefix="mergeraces_")
    lance.write_dataset(rows([1, 2]), uri, enable_stable_row_ids=True)
    merge = lance.dataset(uri)
    pair = [("merge_insert [3]", stage(merge, [3], "merge")), ("Overwrite [1, 2, 9]", overwrite(uri, [1, 2, 9]))]
    outcome = []
    for name, transaction in reversed(pair) if overwrite_first else pair:
        try:
            lance.LanceDataset.commit(uri, transaction, max_retries=retries, enable_stable_row_ids=True)
            outcome.append(f"{name} committed")
        except lance.commit.CommitConflictError:
            outcome.append(f"{name} CommitConflictError")
    ds = lance.dataset(uri)
    ids = sorted(ds.to_table().to_pydict()["id"])
    tag = ds.get_transactions(1)[0].transaction_properties.get("progress")
    print(f"  {', then '.join(outcome)}; rows {ids}; latest progress tag {tag}")


print("pylance", lance.__version__, "\nTable starts with ids [1, 2]. Both writers read version 1.")
for retries in (0, 20):
    print(f"\n===== max_retries={retries} =====")
    run([3], [3], retries)
    run([3], [4], retries)
    run([3], [], retries)
    run([], [3], retries)
    run([], [], retries)
    run_with_overwrite(False, retries)
    run_with_overwrite(True, retries)
