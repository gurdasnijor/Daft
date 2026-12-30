"""Probe: is Lance's `_rowid` (reader option `with_row_id`) a stable identity?

Compares a table created with and without `enable_stable_row_ids=True`, before
and after compaction, and shows what `LanceDataset.delta` (the version-range
reader the incremental refresh uses) does on each.

Local disk only. Bypasses: object storage, concurrency.
"""

from __future__ import annotations

import os
import tempfile

import lance
import pyarrow as pa
from daft_lance import read_lance

base = tempfile.mkdtemp(prefix="rowids_", dir=os.environ.get("TMPDIR"))
print("pylance", lance.__version__)

for stable in (False, True):
    uri = f"{base}/stable_{stable}.lance"
    lance.write_dataset(pa.table({"id": [1, 2]}), uri, enable_stable_row_ids=stable)
    lance.write_dataset(pa.table({"id": [3]}), uri, mode="append")
    lance.write_dataset(pa.table({"id": [4]}), uri, mode="append")
    ds = lance.dataset(uri)
    before = ds.to_table(with_row_id=True).to_pydict()
    through_daft = read_lance(uri, default_scan_options={"with_row_id": True}).sort("id").to_pydict()
    ds.optimize.compact_files()
    ds = lance.dataset(uri)
    after = ds.to_table(with_row_id=True).to_pydict()
    print(f"\nenable_stable_row_ids={stable}  has_stable_row_ids={ds.has_stable_row_ids}")
    print("   _rowid before compaction:", dict(zip(before["id"], before["_rowid"])))
    print("   _rowid after compaction: ", dict(zip(after["id"], after["_rowid"])))
    print("   same after compaction:", before == after)
    print("   daft read_lance(default_scan_options={'with_row_id': True}) columns:", list(through_daft))
    try:
        rows = ds.delta(begin_version=1, end_version=3).get_inserted_rows().read_all().to_pydict()
        print("   delta(1, 3] inserted ids:", rows["id"])
    except Exception as e:
        print(f"   delta(1, 3] FAILS: {type(e).__name__}: {str(e)[:200]}")
    # What an Append transaction records, with or without stable row ids.
    tx = ds.read_transaction(2)
    print(
        "   transaction 2:", type(tx.operation).__name__, "fragment ids added:", [f.id for f in tx.operation.fragments]
    )
