"""End-to-end Lance append recovery on a local Ray cluster with shared storage."""

from __future__ import annotations

import os

import pyarrow as pa
import pytest

import daft
from daft.daft import CheckpointFileFormat

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("DAFT_RUNNER") != "ray", reason="Checkpointing requires Ray"),
]


@pytest.mark.parametrize("stop_before_commit", [False, True])
def test_lance_checkpoint_retry(tmp_path, stop_before_commit):
    import lance
    from daft_lance.lance_data_sink import LanceDataSink

    if not hasattr(LanceDataSink, "checkpoint_commit_exists"):
        pytest.skip("Requires daft-lance 0.6 or later")

    source = tmp_path / "source.lance"
    target = tmp_path / "target.lance"
    data = pa.table({"id": [1, 2]})
    lance.write_dataset(data, source)
    lance.write_dataset(data.schema.empty_table(), target)
    path = (tmp_path / "checkpoints").as_uri()

    def read(store):
        return daft.read_lance(source, checkpoint=daft.CheckpointConfig(store, on="id"))

    if stop_before_commit:
        # Execute the worker stage of write_sink. Discard its in-memory result
        # before finalize, leaving only durable checkpoints for the next run.
        store = daft.CheckpointStore(path)
        frame = read(store)
        sink = LanceDataSink(target, frame.schema(), mode="append", checkpoint=daft.IdempotentCommit(store, "batch"))
        sink.start()
        daft.DataFrame(frame._builder.write_datasink(sink.name(), sink)).collect()
        files = store.get_checkpointed_files()
        assert files and all(f.format == CheckpointFileFormat.Lance for f in files)
        assert lance.dataset(target).count_rows() == 0

    for _ in range(2):
        store = daft.CheckpointStore(path)
        result = read(store).write_lance(target, mode="append", checkpoint=daft.IdempotentCommit(store, "batch"))
        assert result.to_pydict()["version"] == [2]
        assert lance.dataset(target).to_table().to_pydict() == {"id": [1, 2]}
        assert not store.get_checkpointed_files()
