"""Experimental per-key publication for append-only Lance view refreshes."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any

import lance

from daft.catalog import Schema
from daft.dependencies import pa
from daft.io.sink import DataSink, WriteResult
from daft.io.source import DataSource, DataSourceTask
from daft.recordbatch import RecordBatch

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from daft.dataframe import DataFrame
    from daft.io.pushdowns import Pushdowns
    from daft.recordbatch import MicroPartition


@dataclasses.dataclass
class _KeyTask(DataSourceTask):
    uri: str
    version: int
    options: dict[str, str] | None
    row_id: int
    fields: pa.Schema

    @property
    def schema(self) -> Schema:
        return Schema.from_pyarrow_schema(self.fields)

    async def read(self) -> AsyncIterator[RecordBatch]:
        source = lance.dataset(self.uri, version=self.version, storage_options=self.options)
        yield RecordBatch.from_arrow_table(source._take_rows([self.row_id], columns=self.fields.names))


@dataclasses.dataclass
class PendingKeys(DataSource):
    uri: str
    version: int
    options: dict[str, str] | None
    fields: pa.Schema
    row_ids: list[int]

    @property
    def name(self) -> str:
        return "Lance pending keys"

    @property
    def schema(self) -> Schema:
        return Schema.from_pyarrow_schema(self.fields)

    async def get_tasks(self, pushdowns: Pushdowns) -> AsyncIterator[DataSourceTask]:
        fields = self.fields
        if pushdowns.columns:
            fields = pa.schema([fields.field(name) for name in pushdowns.columns])
        for row_id in self.row_ids:
            yield _KeyTask(self.uri, self.version, self.options, row_id, fields)


def pending(
    source: lance.LanceDataset,
    target: lance.LanceDataset,
    start: int,
    source_key: str,
    key: str,
    options: dict[str, str] | None,
) -> DataFrame:
    # Delta.get_inserted_rows reads every column. Only keys and stable row IDs
    # belong on the driver. The catalog has checked every intervening commit.
    added = source.scanner(
        columns=[source_key], with_row_id=True, filter=f"_row_created_at_version > {start}"
    ).to_table()
    held = set(target.to_table(columns=[key]).column(0).to_pylist())
    ids = {}
    for value, row_id in zip(added.column(0).to_pylist(), added["_rowid"].to_pylist()):
        if value in held:
            continue
        if value is None or value in ids:
            raise ValueError("Modal refresh requires one input row per non-null pending key")
        ids[value] = row_id
    return PendingKeys(source.uri, source.version, options, source.schema, list(ids.values())).read()


@dataclasses.dataclass
class _StageKey(DataSink[Any]):
    uri: str
    version: int
    options: dict[str, str] | None
    key: str

    def name(self) -> str:
        return "Stage Lance key"

    def schema(self) -> Schema:
        return Schema.from_pyarrow_schema(pa.schema([]))

    def write(self, micropartitions: Iterator[MicroPartition]) -> Iterator[WriteResult[Any]]:
        target = lance.dataset(self.uri, version=self.version, storage_options=self.options)
        for part in micropartitions:
            if not len(part):
                continue
            rows = part.to_arrow().cast(target.schema)
            if len(rows) != 1:
                raise ValueError("Expected exactly one row per Modal refresh task")
            tx, _ = target.merge_insert(self.key).when_not_matched_insert_all().execute_uncommitted(rows)
            yield WriteResult(tx, rows.nbytes, len(rows))

    def finalize(self, write_results: list[WriteResult[Any]]) -> MicroPartition:
        raise NotImplementedError("The view publishes each result as it arrives")


def stage_keys(
    df: DataFrame, target: lance.LanceDataset, key: str, options: dict[str, str] | None
) -> Iterator[lance.Transaction]:
    from daft.dataframe import DataFrame

    sink = _StageKey(target.uri, target.version, options, key)
    writes = DataFrame(df._builder.write_datasink(sink.name(), sink))
    for part in writes.iter_partitions():
        for result in part.to_pydict()["write_results"]:
            yield result.result
