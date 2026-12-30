"""Probe: which Lance commits conflict when two writers start from the same version.

PyLance alone, no Daft and no catalog. Two handles are opened at the same
version, as two refreshers would be, and each publishes the same new row. This
shows what Lance itself offers for keeping two publishers of one view apart.

Local disk only, one process, the two writers run one after the other from
handles opened before either wrote. Commit rules are the same on an object
store, but that is not measured here. Bypasses: true simultaneity, S3.
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile

import lance
import pyarrow as pa

print("pylance", lance.__version__)
work = tempfile.mkdtemp(prefix="conflicts-", dir=os.environ.get("TMPDIR"))
PK = {"lance-schema:unenforced-primary-key": "true"}


def table(schema: pa.Schema, *values: int) -> pa.Table:
    return pa.table({"id": pa.array(list(values), pa.int64())}, schema=schema)


def ids(base: str) -> list[int]:
    return sorted(lance.dataset(base).to_table()["id"].to_pylist())


def said(e: Exception) -> str:
    return f"{type(e).__name__}: {' '.join(str(e).split())[:170]}"


for label, schema in (
    ("no primary key", pa.schema([pa.field("id", pa.int64())])),
    (
        "id declared as Lance unenforced primary key",
        pa.schema([pa.field("id", pa.int64(), nullable=False, metadata=PK)]),
    ),
):
    base = os.path.join(work, label.split()[0] + ".lance")
    lance.write_dataset(table(schema, 0), base, enable_stable_row_ids=True)
    print(f"\n===== {label} =====")

    # Raw commits of new fragments from the same read version.
    for name, make in (
        ("Append", lambda f: lance.LanceOperation.Append(f)),
        ("Update(new_fragments)", lambda f: lance.LanceOperation.Update(new_fragments=f)),
    ):
        version = lance.dataset(base).version
        out = []
        for _ in range(2):
            fragments = lance.fragment.write_fragments(table(schema, 100), base, schema=lance.dataset(base).schema)
            try:
                lance.LanceDataset.commit(base, make(fragments), read_version=version, max_retries=0)
                out.append("committed")
            except Exception as e:
                out.append(said(e))
        print(f"two {name} commits at read_version {version}: {out}  copies of id 100: {ids(base).count(100)}")
        lance.dataset(base).delete("id = 100")

    # merge_insert, insert when not matched, each writer from a handle opened before either wrote.
    a, b = lance.dataset(base), lance.dataset(base)
    out = []
    for handle in (a, b):
        try:
            out.append(
                handle.merge_insert("id").when_not_matched_insert_all().execute(table(schema, 1))["num_inserted_rows"]
            )
        except Exception as e:
            out.append(said(e))
    print(
        f"two merge_insert of id 1 from handles at one version, rows inserted by each: {out}  copies of id 1: {ids(base).count(1)}"
    )

    # The same, but both writers stage their files first and commit afterwards.
    a, b = lance.dataset(base), lance.dataset(base)
    staged = [
        (h.merge_insert("id").when_not_matched_insert_all().execute_uncommitted(table(schema, 2))[0], h.version)
        for h in (a, b)
    ]
    out = []
    for transaction, version in staged:
        try:
            lance.LanceDataset.commit(base, transaction, read_version=version, max_retries=0)
            out.append("committed")
        except Exception as e:
            out.append(said(e))
    print(f"two merge_insert of id 2, both staged, then both committed: {out}  copies of id 2: {ids(base).count(2)}")

    # A rerun of a batch that was already published, with one new row.
    stats = lance.dataset(base).merge_insert("id").when_not_matched_insert_all().execute(table(schema, 1, 2, 3))
    print(f"rerun of ids 1, 2 with new id 3 inserted {stats['num_inserted_rows']} row(s); table ids: {ids(base)}")

shutil.rmtree(work)
sys.exit(0)
