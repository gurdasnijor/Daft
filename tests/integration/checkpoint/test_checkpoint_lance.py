"""End-to-end Lance append recovery on local storage."""

from __future__ import annotations

import pyarrow as pa
import pytest

import daft
from daft.daft import CheckpointFileFormat

pytestmark = pytest.mark.integration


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

    # Emulate retirement of this completed batch. A delayed retry should
    # find the key on the destination and never run the source pipeline.
    (tmp_path / "checkpoints").rename(tmp_path / "retired")
    fresh = daft.CheckpointStore(path)
    result = read(fresh).write_lance(target, mode="append", checkpoint=daft.IdempotentCommit(fresh, "batch"))
    assert result.to_pydict()["version"] == [2]
    assert not fresh.list_checkpoints()
    assert lance.dataset(target).count_rows() == 2


def test_checkpoint_broadcast_preserves_staging(tmp_path):
    """Inspect both physical plans without starting a cluster."""
    import json

    import lance

    from daft.context import get_context
    from daft.daft import DistributedPhysicalPlan

    source = tmp_path / "source.lance"
    lance.write_dataset(pa.table({"id": [1, 2]}), source)
    store = daft.CheckpointStore((tmp_path / "checkpoints").as_uri())
    frame = daft.read_lance(source, checkpoint=daft.CheckpointConfig(store, on="id"))
    config = get_context().daft_execution_config
    builder = frame._builder.optimize(config)
    plan = DistributedPhysicalPlan.from_logical_plan_builder(builder._builder, "checkpoint", config)
    ray = json.loads(plan.repr_json({}))
    modal = json.loads(plan.repr_json({}, broadcast_checkpoint_keys=True))
    assert ray["type"] == modal["type"] == "StageCheckpointKeys"
    assert ray["children"][0]["type"] == "KeyFilteringJoin"
    assert modal["children"][0]["type"] == "BroadcastJoin"


def test_lance_checkpoint_scoped_to_one_version_range(tmp_path):
    """A later append should need only the source interval and its own store."""
    import daft_lance
    import lance

    from daft.io._checkpoint import attach_checkpoint

    if not hasattr(daft_lance, "read_lance_changes"):
        pytest.skip("Requires the connector's change reader")

    source = tmp_path / "source.lance"
    target = tmp_path / "target.lance"
    schema = pa.schema([("id", pa.int64())])
    lance.write_dataset(schema.empty_table(), source, enable_stable_row_ids=True)
    lance.write_dataset(schema.empty_table(), target)
    for version in (2, 3):
        lance.write_dataset(pa.table({"id": [version]}), source, mode="append")

    def append(version):
        batch = f"v{version - 1}-v{version}"
        store = daft.CheckpointStore((tmp_path / batch).as_uri())
        rows = daft_lance.read_lance_changes(source, begin_version=version - 1, end_version=version)
        config = daft.CheckpointConfig(store, on="id")
        added = daft.DataFrame(attach_checkpoint(rows._builder, config)).select("id")
        added.write_lance(
            target,
            mode="append",
            checkpoint=daft.IdempotentCommit(store, batch),
            transaction_properties={"source-version": str(version)},
        )
        assert not store.get_checkpointed_files()

    append(2)
    (tmp_path / "v1-v2").rename(tmp_path / "retired")
    append(3)
    append(2)  # a delayed retry must not append again or move progress backwards
    result = lance.dataset(target)
    assert result.version == 3
    assert sorted(result.to_table()["id"].to_pylist()) == [2, 3]
    assert result.read_transaction(3).transaction_properties["source-version"] == "3"


@pytest.mark.parametrize("filter_first_batch", [False, True])
def test_lance_checkpoint_new_batch(tmp_path, filter_first_batch):
    import lance

    source = tmp_path / "source.lance"
    target = tmp_path / "target.lance"
    data = pa.table({"id": [1, 2]})
    lance.write_dataset(data, source)
    lance.write_dataset(data.schema.empty_table(), target)

    def append(batch, threshold):
        store = daft.CheckpointStore((tmp_path / "checkpoints").as_uri())
        frame = daft.read_lance(source, checkpoint=daft.CheckpointConfig(store, on="id"))
        frame.where(daft.col("id") > threshold).write_lance(
            target, mode="append", checkpoint=daft.IdempotentCommit(store, batch)
        )

    append("first", 2 if filter_first_batch else 0)
    assert lance.dataset(target).version == (1 if filter_first_batch else 2)
    lance.write_dataset(pa.table({"id": [3]}), source, mode="append")
    append("second", 0)
    append("second", 0)
    result = lance.dataset(target)
    assert result.version == (2 if filter_first_batch else 3)
    assert sorted(result.to_table()["id"].to_pylist()) == ([3] if filter_first_batch else [1, 2, 3])


def test_lance_checkpoint_rebuild_seeds_fresh_store(tmp_path):
    """Publish the generation only after evaluating its checkpointed source."""
    import lance

    source = tmp_path / "source.lance"
    target = tmp_path / "target.lance"
    lance.write_dataset(pa.table({"id": [1, 2]}), source)

    def read(store):
        return daft.read_lance(source, checkpoint=daft.CheckpointConfig(store, on="id"))

    for generation, mode in enumerate(["create", "overwrite"]):
        path = (tmp_path / f"generation-{generation}").as_uri()
        store = daft.CheckpointStore(path)
        # Collecting this new generation seals the keys before publishing
        # the rows. A failed publication must abandon the private store.
        snapshot = read(store).collect()
        schema = snapshot.schema().to_pyarrow_schema().with_metadata({b"store": path.encode()})
        snapshot.write_lance(target, mode=mode, schema=schema)
        published = lance.dataset(target)
        assert published.schema.metadata[b"store"] == path.encode()
        recovered = daft.CheckpointStore(published.schema.metadata[b"store"].decode())
        lance.write_dataset(pa.table({"id": [generation + 3]}), source, mode="append")
        read(recovered).write_lance(
            target, mode="append", checkpoint=daft.IdempotentCommit(recovered, f"batch-{generation}")
        )
        assert sorted(lance.dataset(target).to_table()["id"].to_pylist()) == list(range(1, generation + 4))


def test_native_retry_after_late_batch_failure(tmp_path):
    """Upstream EOF after an exception must not seal earlier, successful batches."""
    import lance
    import pyarrow.parquet as pq

    if daft.runners.get_or_infer_runner_type() != "native":
        pytest.skip("The single-input completion boundary is specific to native execution")

    source = str(tmp_path / "input.parquet")
    target = tmp_path / "output.lance"
    path = (tmp_path / "checkpoints").as_uri()
    rows = pa.table({"id": range(100_000)})
    pq.write_table(rows, source, row_group_size=4096)
    lance.write_dataset(rows.slice(0, 0), target)

    @daft.func.batch(return_dtype=daft.DataType.int64(), batch_size=1024)
    def fail_last_batch(values):
        if 99_999 in values.to_pylist():
            raise ValueError("last batch failed")
        return values

    store = daft.CheckpointStore(path)
    frame = daft.read_parquet(source, checkpoint=daft.CheckpointConfig(store, on="id"))
    with pytest.raises(Exception, match="last batch failed"):
        frame.select(fail_last_batch(daft.col("id")).alias("id")).write_lance(
            target, mode="append", checkpoint=daft.IdempotentCommit(store, "load")
        )

    retry = daft.CheckpointStore(path)
    assert not retry.list_checkpoints()
    assert not retry.get_checkpointed_files()
    assert lance.dataset(target).version == 1
    daft.read_parquet(source, checkpoint=daft.CheckpointConfig(retry, on="id")).write_lance(
        target, mode="append", checkpoint=daft.IdempotentCommit(retry, "load")
    )
    dataset = lance.dataset(target)
    assert dataset.version == 2
    assert dataset.to_table().sort_by("id") == rows
