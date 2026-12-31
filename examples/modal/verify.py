"""Exercise a successful write, a failed append and a retry in one Daft process.

Run explicitly with a fresh object prefix. Both processes need access to the
same store through their environments. See README.md for the worker setup.
"""

from __future__ import annotations

import daft_lance
import lance
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import FileSystem

import daft
from daft.exceptions import DaftCoreException
from daft.io import IOConfig


def verify(root: str, storage: FileSystem, io: IOConfig) -> None:
    daft.set_execution_config(enable_scan_task_split_and_merge=False)
    inputs = [f"{root}/input/{i}.parquet" for i in range(4)]
    target = f"{root}/features.lance"
    for i, path in enumerate(inputs):
        table = pa.table({"id": range(20_000 * i, 20_000 * (i + 1))})
        pq.write_table(table, path.removeprefix("s3://"), filesystem=storage)

    @daft.func(return_dtype=daft.DataType.int64())
    def score(value: int) -> int:
        return value + 1

    @daft.func(return_dtype=daft.DataType.int64())
    def fail_once(value: int) -> int:
        if value == 40_001:
            raise ValueError("injected worker failure")
        return value + 1

    first = daft.read_parquet(inputs[:2], io_config=io)
    second = daft.read_parquet(inputs[2:], io_config=io)
    daft_lance.write_lance(first.with_column("score", score(first["id"])), target, io_config=io)
    try:
        failed = second.with_column("score", fail_once(second["id"]))
        daft_lance.write_lance(failed, target, mode="append", io_config=io)
    except DaftCoreException as error:
        if "injected worker failure" not in str(error):
            raise
    else:
        raise AssertionError("The injected failure did not reach the caller")

    assert lance.dataset(target).version == 1
    retry = second.with_column("score", score(second["id"]))
    daft_lance.write_lance(retry, target, mode="append", io_config=io)
    dataset = lance.dataset(target)
    assert dataset.version == 2
    before = [f.path for fragment in dataset.get_fragments() for f in fragment.metadata.files]
    dataset.add_columns(pa.field("controls", pa.list_(pa.string())))
    latest = lance.dataset(target)
    assert latest.version == 3
    assert before == [f.path for fragment in latest.get_fragments() for f in fragment.metadata.files]

    for version, count in [(1, 40_000), (2, 80_000), (3, 80_000)]:
        rows = lance.dataset(target, version=version).to_table().sort_by("id")
        assert rows["id"].to_pylist() == list(range(count))
        assert rows["score"].to_pylist() == list(range(1, count + 1))
        assert ("controls" in rows.column_names) == (version == 3)
        if version == 3:
            assert rows["controls"].null_count == count
