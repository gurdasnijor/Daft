"""Bind one Lance namespace to a Daft catalog."""

from __future__ import annotations

import json
import os
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import lance
import lance_namespace as ln
from daft_lance import read_lance, write_lance

from daft.catalog import Catalog, Function, Identifier, NotFoundError, Properties, Schema, Table

# Property that marks a table as a materialized view and holds its definition.
MATERIALIZED_VIEW_DEFINITION = "daft.mv.definition"

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from daft.checkpoint import CheckpointStore
    from daft.dataframe import DataFrame
    from daft.io.partitioning import PartitionField


def _local_path(path: str) -> Path:
    # Namespace lookups can return file URIs. Decode only URIs so literal
    # percent sequences in regular filesystem paths survive unchanged.
    if path.startswith("file://"):
        from pyarrow.fs import FileSystem

        _, path = FileSystem.from_uri(path)
    elif "://" in path:
        raise ValueError("Incremental refresh requires a local Lance directory")
    return Path(path)


def _transaction_at(ds: lance.LanceDataset, version: int) -> lance.Transaction:
    try:
        tx = ds.read_transaction(version)
    except OSError as exc:
        raise ValueError(
            f"Cannot read Lance history at version {version}. Check access and retained versions. "
            f"If history was removed, rebuild with REFRESH MATERIALIZED VIEW ... FULL. {exc}"
        ) from exc
    if tx is None:
        raise ValueError(f"Missing transaction at version {version}. Check history before a FULL rebuild")
    return tx


def _preserves_rows(ds: lance.LanceDataset, version: int, tx: lance.Transaction) -> bool:
    """Recognize index and compaction commits without allowing data changes."""
    op = tx.operation
    if isinstance(op, (lance.LanceOperation.CreateIndex, lance.LanceOperation.Rewrite)):
        return True
    if isinstance(op, lance.LanceOperation.UpdateConfig):
        return (
            op.schema_metadata_updates is not None
            and MATERIALIZED_VIEW_DEFINITION in op.schema_metadata_updates.updates
            and not op.field_metadata_updates
        )
    # PyLance 15 returns BaseOperation for ReserveFragments and other operations.
    # A concurrent append can land after the rewrite read its input. Verify
    # that the reservation itself kept the fragments and schema unchanged.
    if type(op) is not lance.LanceOperation.BaseOperation or version <= 1 or version >= ds.version:
        return False
    rewrite = _transaction_at(ds, version + 1)
    if not isinstance(rewrite.operation, lance.LanceOperation.Rewrite):
        return False
    before = ds.checkout_version(version - 1)
    reserved = ds.checkout_version(version)
    return before.schema.equals(reserved.schema, check_metadata=True) and [
        f.metadata for f in before.get_fragments()
    ] == [f.metadata for f in reserved.get_fragments()]


def _view_data_transaction(ds: lance.LanceDataset) -> lance.Transaction:
    # ALTER stores settings in the schema. The preceding data transaction
    # still owns the refresh progress and the checkpoint IDs to reconcile.
    for version in range(ds.version, 0, -1):
        tx = _transaction_at(ds, version)
        if not _preserves_rows(ds, version, tx):
            return tx
    raise ValueError("Missing view transaction, cannot determine refresh progress")


class LanceCatalog(Catalog):
    def __init__(self, impl: str, properties: dict[str, str], namespace: list[str]):
        from daft.context import get_context
        from daft.io.object_store_options import io_config_to_storage_options

        self.impl = impl
        self.properties = properties.copy()
        self.namespace = namespace.copy()
        root = self.properties.get("root", "")
        self._s3_root = root.rstrip("/") if impl == "dir" and root.startswith("s3://") else None
        # Capture one planning configuration for this catalog. The same object
        # drives all table I/O and the checkpoint key scan, even across sessions.
        self._io_config = get_context().daft_planning_config.default_io_config if self._s3_root else None
        self._storage_options = None
        if self._io_config is not None:
            self._storage_options = io_config_to_storage_options(self._io_config, root)
            for name, value in (self._storage_options or {}).items():
                self.properties.setdefault(f"storage.{name}", value)
        self.client = ln.connect(impl, self.properties)

    @property
    def name(self) -> str:
        return self.namespace[-1] if self.namespace else "lance"

    def _create_table(
        self,
        ident: Identifier,
        schema: Schema,
        properties: Properties | None = None,
        partition_fields: list[PartitionField] | None = None,
    ) -> Table:
        if properties or partition_fields:
            raise NotImplementedError("Lance table properties and partitions are unsupported")
        table = LanceTable(self, ident)
        lance.write_dataset(
            schema.to_pyarrow_schema().empty_table(),
            namespace_client=self.client,
            storage_options=self._storage_options,
            table_id=table.table_id,
            mode="create",
        )
        return table

    def _create_table_as(self, ident: Identifier, df: DataFrame, properties: dict[str, str] | None = None) -> Table:
        table = LanceTable(self, ident)
        # daft-lance reserves the table before it writes, and the reservation
        # outlives a failed write. Finish the query first, then commit the table
        # and its rows together.
        table._write(df.collect(), "create", properties)
        return table

    def _has_table(self, ident: Identifier) -> bool:
        if len(ident) != 1:
            return False
        try:
            self.client.table_exists(ln.TableExistsRequest(id=[*self.namespace, ident[0]]))
        except ln.TableNotFoundError:
            return False
        return True

    def _get_table(self, ident: Identifier) -> Table:
        if not self._has_table(ident):
            raise NotFoundError(f"Table {ident} not found")
        return LanceTable(self, ident)

    def _list_tables(self, pattern: str | None = None) -> list[Identifier]:
        if pattern is not None:
            raise NotImplementedError("Lance table patterns are unsupported")
        result: list[Identifier] = []
        token = None
        while True:
            page = self.client.list_tables(ln.ListTablesRequest(id=self.namespace, page_token=token))
            result.extend(Identifier(name) for name in page.tables)
            token = page.page_token
            if not token:
                return result

    def _get_function(self, ident: Identifier) -> Function:
        raise NotFoundError(f"Function {ident} not found")

    def _create_function(self, ident: Identifier, function: Function | Callable[..., Any]) -> None:
        raise NotImplementedError("Use Session.attach_function to register functions")

    def _has_namespace(self, ident: Identifier) -> bool:
        return False

    def _list_namespaces(self, pattern: str | None = None) -> list[Identifier]:
        return []

    def _create_namespace(self, ident: Identifier) -> None:
        raise NotImplementedError("The catalog is scoped to a single Lance namespace")

    def _drop_namespace(self, ident: Identifier) -> None:
        raise NotImplementedError("The catalog is scoped to a single Lance namespace")

    def _drop_table(self, ident: Identifier) -> None:
        if len(ident) != 1:
            raise NotFoundError(f"Table {ident} not found")
        try:
            self.client.drop_table(ln.DropTableRequest(id=[*self.namespace, ident[0]]))
        except ln.TableNotFoundError:
            raise NotFoundError(f"Table {ident} not found") from None


class LanceTable(Table):
    def __init__(self, catalog: LanceCatalog, ident: Identifier):
        if len(ident) != 1:
            raise ValueError("Use an unqualified table name within the attached Lance namespace")
        self.catalog = catalog
        self.table_id = [*catalog.namespace, ident[0]]
        # Opened on first use and kept, as Daft's other catalog tables keep the
        # table they loaded. Each open costs several storage round trips.
        self._handle: lance.LanceDataset | None = None

    @property
    def name(self) -> str:
        return self.table_id[-1]

    def _dataset(self, version: int | None = None) -> lance.LanceDataset:
        """The table as this object first saw it, or as its own last write left it.

        `schema`, `properties`, `version` and `read` all answer from it, so one
        object never describes two versions. Get the table again to see what
        others have committed since.
        """
        if self._handle is None:
            self._handle = lance.dataset(
                namespace_client=self.catalog.client,
                table_id=self.table_id,
                storage_options=self.catalog._storage_options,
            )
        ds = self._handle
        return ds if version is None or version == ds.version else ds.checkout_version(version)

    def _latest(self) -> lance.LanceDataset:
        """The table as committed now. A write decides from this, never from an earlier look."""
        if self._handle is not None:
            self._handle.checkout_latest()
        return self._dataset()

    def schema(self) -> Schema:
        return Schema.from_pyarrow_schema(self._dataset().schema)

    def properties(self) -> dict[str, str]:
        """A rebuild carries properties in the schema, an append in its transaction."""
        ds = self._dataset()
        result = {k.decode(): v.decode() for k, v in (ds.schema.metadata or {}).items()}
        stored = result.get(MATERIALIZED_VIEW_DEFINITION)
        header = json.loads(stored) if stored is not None else {}
        if header.get("incremental_key") is not None:
            tx = _view_data_transaction(ds)
            if not isinstance(tx.operation, lance.LanceOperation.Overwrite):
                raw = (tx.transaction_properties or {}).get(MATERIALIZED_VIEW_DEFINITION)
                progress = json.loads(raw) if raw else {}
                if progress.get("generation") != header["generation"]:
                    raise ValueError("View changed outside incremental refresh, cannot determine progress")
                for field in ("sources", "source_snapshot", "refreshed_at"):
                    header[field] = progress[field]
                result[MATERIALIZED_VIEW_DEFINITION] = json.dumps(header)
        return result

    def _checkpoint_store(self, generation: str) -> CheckpointStore:
        from daft_lance import lance_data_sink

        from daft import CheckpointStore, runners

        if not hasattr(lance_data_sink, "DAFT_CHECKPOINT_IDS"):
            raise ValueError("Incremental views require daft-lance with checkpoint transaction properties")
        if runners.get_or_infer_runner_type() != "native":
            raise ValueError("Incremental materialized views require the native runner")
        if self.catalog._s3_root:
            # Namespace-only options cannot be translated back into an IOConfig.
            # Reject a split configuration before listing the wrong S3 store.
            options = self.catalog._storage_options or {}
            if any(
                options.get(k.removeprefix("storage.")) != v
                for k, v in self.catalog.properties.items()
                if k.startswith("storage.")
            ):
                raise ValueError("Configure S3 through default_io_config when attaching an incremental view catalog")
            prefix = f"{self.catalog._s3_root}/.daft-checkpoints/{UUID(generation).hex}"
            return CheckpointStore(prefix, io_config=self.catalog._io_config)
        root = self.catalog.properties.get("root", "")
        if self.catalog.impl != "dir" or not root or os.name != "posix":
            raise ValueError("Incremental refresh requires an S3 or local POSIX Lance directory")
        # Use only the UUID from the definition, never a user-supplied filesystem path.
        directory = _local_path(root).resolve() / ".daft-checkpoints" / UUID(generation).hex
        # Daft strips file:// verbatim when it opens local checkpoint files.
        return CheckpointStore(f"file://{directory}")

    def _snapshot(self, version: str) -> str:
        """What identifies this table's history at a version. A table created again differs."""
        return _transaction_at(self._dataset(version=int(version)), int(version)).uuid

    def _incremental_scan(
        self, key: str, generation: str, version: str, previous: tuple[str, str] | None
    ) -> tuple[DataFrame, str]:
        """Pin both the source and its checkpoint store before evaluating a view."""
        from daft import CheckpointConfig

        store = self._checkpoint_store(generation)
        end = int(version)
        ds = self._dataset(version=end)
        if key not in ds.schema.names:
            raise ValueError(f"Unknown incremental_key {key!r} on {self.name}")
        current = _transaction_at(ds, end)
        checkpoint = CheckpointConfig(store, on=key)
        if previous is not None:
            start, token = int(previous[0]), previous[1]
            error = "Source is no longer append-only or its history changed. Use REFRESH MATERIALIZED VIEW ... FULL"
            if start > end:
                raise ValueError(error)
            old = current if start == end else _transaction_at(ds, start)
            if old.uuid != token:
                raise ValueError(error)
            # Net changes can hide a delete or report a rebuild as inserts.
            for v in range(start + 1, end + 1):
                tx = current if v == end else _transaction_at(ds, v)
                if not isinstance(tx.operation, lance.LanceOperation.Append) and not _preserves_rows(ds, v, tx):
                    raise ValueError(error)
            if not store.list_checkpoints():
                # A source with no fragments never reaches the staging operator.
                baseline = self._dataset(version=start)
                if baseline.count_rows():
                    raise ValueError("Missing view checkpoints. Use REFRESH MATERIALIZED VIEW ... FULL")
            if start < end and ds.has_stable_row_ids:
                from daft_lance import read_lance_changes

                from daft import DataFrame
                from daft.io._checkpoint import attach_checkpoint

                changes = read_lance_changes(
                    table_id=self.table_id,
                    namespace_impl=self.catalog.impl,
                    namespace_properties=self.catalog.properties,
                    io_config=self.catalog._io_config,
                    begin_version=start,
                    end_version=end,
                )
                frame = DataFrame(attach_checkpoint(changes._builder, checkpoint))
                return frame.select(*ds.schema.names), current.uuid
        return self.read(version=end, checkpoint=checkpoint), current.uuid

    @contextmanager
    def _view_lock(self) -> Iterator[None]:
        """Local writers share a lock. Object stores require one external writer per view."""
        if self.catalog._s3_root:
            yield
            return
        import fcntl

        # Two Lance appends can rebase even with max_retries=0. Keep writers to
        # this local view out of the same checkpoint store until publication.
        directory = os.open(_local_path(self._dataset().uri), os.O_RDONLY | os.O_DIRECTORY)
        try:
            try:
                fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("Concurrent refresh in progress. Replan the refresh") from exc
            yield
        finally:
            os.close(directory)

    def _publish_incremental(self, df: DataFrame, previous: str, next_definition: str, full: bool) -> None:
        """Serialize native writers before evaluating the shared generation's plan."""
        from daft import IdempotentCommit

        definition = json.loads(next_definition)
        generation = definition["generation"]
        store = self._checkpoint_store(generation)
        with self._view_lock():
            self._latest()
            properties = self.properties()
            if json.loads(properties[MATERIALIZED_VIEW_DEFINITION]) != json.loads(previous):
                raise ValueError("Concurrent refresh changed the view. Replan the refresh")
            properties[MATERIALIZED_VIEW_DEFINITION] = next_definition
            if full:
                # Seal the new generation privately. A failed replacement never
                # exposes its key store to readers of the previous generation.
                self._replace(df.collect(), properties)
                return

            from daft_lance.lance_data_sink import DAFT_CHECKPOINT_IDS

            tx = _view_data_transaction(self._dataset())
            # A previous driver may have exited after publication but before
            # marking its files committed. Never adopt them into a later range.
            ids = (tx.transaction_properties or {}).get(DAFT_CHECKPOINT_IDS)
            if ids:
                store.mark_committed(json.loads(ids))
            commit_key = f"{generation}/{definition['source_snapshot']}"
            write_lance(
                df,
                mode="append",
                table_id=self.table_id,
                namespace_impl=self.catalog.impl,
                namespace_properties=self.catalog.properties,
                io_config=self.catalog._io_config,
                checkpoint=IdempotentCommit(store, commit_key),
                transaction_properties={MATERIALIZED_VIEW_DEFINITION: next_definition},
            )
            self._latest()

    def version(self) -> str | None:
        return str(self._dataset().version)

    def _write(self, df: DataFrame, mode: Literal["create", "overwrite"], properties: dict[str, str] | None) -> None:
        options: dict[str, Any] = {}
        if properties:
            # Lance replaces the schema with the rows, so the properties travel as
            # its metadata. Start from the result's own Arrow schema: a schema
            # built by hand can change a column's type.
            options["schema"] = df.schema().to_pyarrow_schema().with_metadata(properties)
        if properties and MATERIALIZED_VIEW_DEFINITION in properties:
            # Stable row ids let a reader follow the view's changes between versions.
            options["enable_stable_row_ids"] = True
        write_lance(
            df,
            mode=mode,
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            io_config=self.catalog._io_config,
            **options,
        )
        if self._handle is not None:
            self._latest()

    def _replace(self, df: DataFrame, properties: dict[str, str]) -> None:
        # The overwrite commits once, after the query has produced all its rows.
        self._write(df, "overwrite", properties)

    def _set_properties(self, properties: dict[str, str], expected_version: str | None) -> None:
        definition = json.loads(properties.get(MATERIALIZED_VIEW_DEFINITION, "{}"))
        # A Lance metadata write can rebase over an append. Hold the same lock
        # as refresh from the version check through the settings commit.
        lock = self._view_lock() if definition.get("incremental_key") else nullcontext()
        with lock:
            dataset = self._latest()
            if expected_version is not None and str(dataset.version) != expected_version:
                raise ValueError(
                    f"Table {self.name!r} changed from version {expected_version} to {dataset.version} "
                    "while its properties were being updated. No settings were written."
                )
            dataset.update_schema_metadata(dict(properties), replace=True)

    def read(self, **options: Any) -> DataFrame:
        if self._handle is not None:
            # The version this object reports is the version it reads.
            options.setdefault("version", self._handle.version)
        return read_lance(
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            io_config=options.pop("io_config", self.catalog._io_config),
            **options,
        )

    def append(self, df: DataFrame, **options: Any) -> None:
        # Direct Lance writes bypass the LanceDB view's read-only check.
        metadata = self._dataset().schema.metadata or {}
        if b"mv.definition" in metadata:
            raise ValueError(f"Cannot append to LanceDB materialized view {self.name!r}")
        if MATERIALIZED_VIEW_DEFINITION.encode() in metadata:
            raise ValueError(f"Cannot append to materialized view {self.name!r}; use REFRESH MATERIALIZED VIEW")
        write_lance(
            df,
            mode="append",
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            io_config=options.pop("io_config", self.catalog._io_config),
            **options,
        )
        self._latest()

    def overwrite(self, df: DataFrame, **options: Any) -> None:
        raise NotImplementedError("Overwriting Lance tables is unsupported")
