"""Checkpointed file reads on native and distributed runners."""

from __future__ import annotations

import pytest

import daft


@pytest.mark.parametrize(
    ("write_method", "read_fn"),
    [
        ("write_parquet", daft.read_parquet),
        ("write_csv", daft.read_csv),
        ("write_json", daft.read_json),
    ],
)
def test_retry_skips_source_keys_even_when_filtered_or_projected_out(tmp_path, write_method, read_fn):
    inputs = str(tmp_path / "inputs")
    store_path = (tmp_path / "checkpoints").as_uri()

    def read():
        config = daft.CheckpointConfig(daft.CheckpointStore(store_path), on="file_id")
        return read_fn(inputs, checkpoint=config)

    getattr(daft.from_pydict({"file_id": ["a", "b"], "value": [1, 2]}), write_method)(inputs)
    assert read().where(daft.col("value") > 1).select("value").to_pydict() == {"value": [2]}
    getattr(daft.from_pydict({"file_id": ["c"], "value": [3]}), write_method)(inputs, write_mode="append")
    assert read().to_pydict() == {"file_id": ["c"], "value": [3]}
    assert read().to_pylist() == []


def test_sealed_null_key_is_skipped(tmp_path):
    path = str(tmp_path / "input")
    daft.from_pydict({"id": [1, None]}).write_parquet(path)
    store = daft.CheckpointStore((tmp_path / "checkpoints").as_uri())
    config = daft.CheckpointConfig(store, on="id")
    assert len(daft.read_parquet(path, checkpoint=config).to_pylist()) == 2
    assert daft.read_parquet(path, checkpoint=config).to_pylist() == []


def test_checkpoint_rejects_non_map_plan(tmp_path):
    path = str(tmp_path / "input")
    daft.from_pydict({"id": [1, 2]}).write_parquet(path)
    store = daft.CheckpointStore((tmp_path / "checkpoints").as_uri())
    config = daft.CheckpointConfig(store, on="id")
    with pytest.raises(ValueError, match="map-only"):
        daft.read_parquet(path, checkpoint=config).sort("id").collect()


def test_attach_checkpoint_helper_passthrough_when_none():
    """Helper is a no-op when `checkpoint` is None.

    Must return the input builder unchanged regardless of runner.
    """
    from daft.io._checkpoint import attach_checkpoint

    sentinel_builder = object()
    assert attach_checkpoint(sentinel_builder, None) is sentinel_builder


@pytest.mark.parametrize(
    "reader",
    [
        daft.read_parquet,
        daft.read_csv,
        daft.read_json,
        daft.read_warc,
        daft.read_iceberg,
        daft.read_hudi,
        daft.read_lance,
    ],
)
def test_reader_signature_includes_checkpoint_kwarg(reader):
    """Every non-streaming reader must surface `checkpoint=` in its public signature.

    Pins the API contract for catalog/warc readers without needing real
    fixtures. A reader that forgot the kwarg or accepted but dropped it
    in a refactor would fail this.
    """
    import inspect

    params = inspect.signature(reader).parameters
    assert "checkpoint" in params, f"{reader.__name__} is missing the `checkpoint` kwarg"
    # Default must be None so omitting the kwarg is a no-op.
    assert params["checkpoint"].default is None, (
        f"{reader.__name__}'s `checkpoint` kwarg must default to None, got {params['checkpoint'].default!r}"
    )
