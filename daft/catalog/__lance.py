"""Bind one Lance namespace to a Daft catalog."""

from __future__ import annotations

import copy
import dataclasses
import json
import os
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import lance
import lance_namespace as ln
from daft_lance import read_lance, write_lance
from daft_lance.namespace import get_shared_session

# `import lance` does not load this module, so `lance.commit` is not there to name in an `except`.
from lance.commit import CommitConflictError

from daft.catalog import Catalog, Function, Identifier, NotFoundError, Properties, Schema, Table

# Property that marks a table as a materialized view and holds its definition.
MATERIALIZED_VIEW_DEFINITION = "daft.mv.definition"

# Lance's field metadata key for a table's primary key. `merge_insert` matches
# on it, and Lance refuses a commit that inserts a key another writer inserted
# since this writer read the table (lance/dataset.py, `merge_insert`: "the
# dataset's unenforced primary key as defined in the schema metadata").
PRIMARY_KEY = "lance-schema:unenforced-primary-key"

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    import pyarrow as pa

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


def _only_adds_rows(tx: lance.Transaction) -> bool:
    """An append, or the insert-only commit an incremental refresh publishes."""
    op = tx.operation
    if isinstance(op, lance.LanceOperation.Update):
        return not op.removed_fragment_ids and not op.updated_fragments
    return isinstance(op, lance.LanceOperation.Append)


def _with_primary_key(schema: pa.Schema, key: str) -> pa.Schema:
    """Declare `key` as the table's Lance primary key. Lance requires it to be non-null."""
    index = schema.get_field_index(key)
    if index < 0:
        raise ValueError(f"incremental_key {key!r} must be a column of the materialized view")
    field = schema.field(index)
    metadata = {**(field.metadata or {}), PRIMARY_KEY.encode(): b"true"}
    return schema.set(index, field.with_nullable(False).with_metadata(metadata))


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
    # A compaction commits twice: it reserves fragment IDs, then rewrites. PyLance 15
    # returns the reservation as a BaseOperation, as it does other operations it has
    # no class for. A reader can arrive between the two commits, and so can another
    # writer's commit, so the rewrite is not always the next version. The commit
    # preserved the rows if it left the fragments and the schema as they were.
    if type(op) is not lance.LanceOperation.BaseOperation or version <= 1:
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
        # The tables this catalog has found, by name: what the namespace said
        # about each, and the table as it was last seen, once it has been
        # opened. Asking the namespace where a table is costs more round trips
        # to the store than opening it there. For a table kept here, a lookup
        # asks Lance only for the latest version, as a LanceDB table does before
        # a read, and an Iceberg catalog does for a table it has loaded.
        self._tables: dict[str, tuple[ln.DescribeTableResponse, lance.LanceDataset | None]] = {}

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
        self._tables.pop(table.name, None)
        lance.write_dataset(
            schema.to_pyarrow_schema().empty_table(),
            namespace_client=self.client,
            storage_options=self._storage_options,
            table_id=table.table_id,
            mode="create",
            # Lance reports the rows added between two versions only for a table
            # with stable row ids, and a write enables them only at creation.
            enable_stable_row_ids=True,
        )
        return table

    def _create_table_as(self, ident: Identifier, df: DataFrame, properties: dict[str, str] | None = None) -> Table:
        table = LanceTable(self, ident)
        self._tables.pop(table.name, None)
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
        if len(ident) != 1:
            raise NotFoundError(f"Table {ident} not found")
        table = LanceTable(self, ident)
        kept = self._tables.get(table.name)
        if kept is not None:
            table._described, handle = kept
            try:
                if handle is None:
                    # Found before and not opened by this catalog: a read went
                    # straight to the connector. Opening it where it was shows
                    # that it is still there.
                    table._dataset()
                else:
                    # Each lookup gets its own handle: see `LanceTable._dataset`.
                    table._handle = copy.copy(handle)
                    table._handle.checkout_latest()
                    self._tables[table.name] = table._described, table._handle
            except (OSError, ValueError):
                # Its files are gone: the table was dropped by another catalog
                # object or process. Ask the namespace, as for a table not seen yet.
                self._tables.pop(table.name, None)
                table = LanceTable(self, ident)
            else:
                return table
        try:
            # The lookup that says whether the table exists also says where it
            # is, so the table keeps the answer and is not looked up again.
            self._tables[table.name] = table._describe(), None
        except ln.TableNotFoundError:
            raise NotFoundError(f"Table {ident} not found") from None
        return table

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
        self._tables.pop(ident[0], None)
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
        self._described: ln.DescribeTableResponse | None = None

    @property
    def name(self) -> str:
        return self.table_id[-1]

    def _dataset(self, version: int | None = None) -> lance.LanceDataset:
        """The table as this object first saw it, or as its own last write left it.

        `schema`, `properties`, `version` and `read` all answer from it, so one
        object never describes two versions. Get the table again to see what
        others have committed since.

        Each call returns its own handle. PyLance refuses a call on a handle
        that another thread is in the middle of using, and views refreshed
        together read one source table from several threads. A copy shares the
        opened table and its caches, and costs no storage request.
        """
        if self._handle is None:
            described = self._describe()
            if described.location is None:
                raise ValueError(f"Namespace did not return a location for table {self.name!r}")
            # `lance.dataset(namespace_client=..., table_id=...)` describes the
            # table and then calls this constructor. The table is already
            # described, so call it with that answer, as daft-lance does for a
            # table its driver has resolved (`DatasetOpenContext._open`).
            self._handle = lance.LanceDataset(
                described.location,
                # The session the connector opens tables with. It holds what an
                # open reads, so whichever of the two opens a table second, at
                # the same version, asks the store only which version is latest.
                session=get_shared_session(),
                # The namespace's storage options take precedence, as in `lance.dataset`.
                storage_options={**(self.catalog._storage_options or {}), **(described.storage_options or {})} or None,
                namespace_client=self.catalog.client,
                table_id=self.table_id,
                namespace_client_managed_versioning=described.managed_versioning is True,
            )
            self.catalog._tables[self.name] = described, self._handle
        ds = copy.copy(self._handle)
        return ds if version is None or version == ds.version else ds.checkout_version(version)

    def _describe(self) -> ln.DescribeTableResponse:
        """What the namespace says about this table: its location, storage options and who versions it.

        Asked once for this object. Get the table again to ask again.
        """
        if self._described is None:
            self._described = self.catalog.client.describe_table(ln.DescribeTableRequest(id=self.table_id))
        return self._described

    def _latest(self) -> lance.LanceDataset:
        """The table as committed now. A write decides from this, never from an earlier look."""
        if self._handle is not None:
            ds = copy.copy(self._handle)
            ds.checkout_latest()
            self._handle = ds
            self.catalog._tables[self.name] = self._describe(), ds
        return self._dataset()

    def schema(self) -> Schema:
        return Schema.from_pyarrow_schema(self._dataset().schema)

    def properties(self) -> dict[str, str]:
        """A rebuild carries properties in the schema, an append in its transaction."""
        return self._properties(self._dataset())

    def _properties(self, ds: lance.LanceDataset) -> dict[str, str]:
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
                # The schema holds what the last rebuild read. A refresh records only
                # the snapshots its sources report, so none of the rebuild's carry over.
                header.pop("source_snapshots", None)
                header.pop("source_snapshot", None)
                for field in ("sources", "source_snapshots", "source_snapshot", "refreshed_at"):
                    if field in progress:
                        header[field] = progress[field]
                result[MATERIALIZED_VIEW_DEFINITION] = json.dumps(header)
        return result

    def _snapshot(self, version: str) -> str:
        """What identifies this table's history at a version. A table created again differs."""
        return _transaction_at(self._dataset(version=int(version)), int(version)).uuid

    def _incremental_scan(
        self, key: str, generation: str, version: str, previous: tuple[str, str] | None
    ) -> tuple[DataFrame | None, str, str | None]:
        """The rows added since a view last read this table, and what identifies the table at `version`.

        `previous` is the version and identity the view last read. Without it
        every row is returned. With it, only the rows Lance reports as added
        since, after checking that nothing else happened to the table.

        The rows are None, followed by the reason, when the table cannot tell
        which were added. The view then reads the table in full and leaves out
        the keys it holds.
        """
        end = int(version)
        ds = self._dataset(version=end)
        current = _transaction_at(ds, end)
        if not ds.has_stable_row_ids:
            return (
                None,
                current.uuid,
                f"Lance reports the rows added to a table only if it has stable row IDs, and {self.name!r} does not "
                "have them. Create the table with enable_stable_row_ids=True, as this catalog does for every table "
                "it creates",
            )
        if previous is None:
            return self.read(version=end), current.uuid, None
        start, token = int(previous[0]), previous[1]
        changed = "Source is no longer append-only or its history changed"
        if start >= end:
            # At the same version nothing was added, and the caller does not ask
            # unless the table was created again.
            return None, current.uuid, changed
        try:
            if _transaction_at(ds, start).uuid != token:
                return None, current.uuid, changed
            # Net changes can hide a delete or report a rebuild as inserts.
            for v in range(start + 1, end + 1):
                tx = current if v == end else _transaction_at(ds, v)
                if not _only_adds_rows(tx) and not _preserves_rows(ds, v, tx):
                    return None, current.uuid, changed
        except ValueError as exc:
            # History that cannot be read cannot show that only rows were added.
            return (
                None,
                current.uuid,
                f"Cannot read the history of {self.name!r} back to version {start}: {exc.__cause__ or exc}",
            )
        from daft_lance import read_lance_changes

        changes = read_lance_changes(
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            io_config=self.catalog._io_config,
            begin_version=start,
            end_version=end,
        )
        return changes.select(*ds.schema.names), current.uuid, None

    @contextmanager
    def _view_lock(self) -> Iterator[None]:
        """Keeps a refresh and a settings change of a local view apart. Object stores have no such lock."""
        if self.catalog._s3_root:
            yield
            return
        import fcntl

        # Lance keeps two refreshes apart by the view's primary key. A settings
        # change is a metadata commit, which Lance rebases over a refresh.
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
        """Add a refresh's rows and its progress to the view in one Lance commit.

        The rows go in with `merge_insert` on the view's primary key, so a row
        whose key the view already holds is not added again, and Lance refuses
        the commit when another writer added one of these keys first.
        """
        import pyarrow as pa

        key = json.loads(next_definition)["incremental_key"]
        with self._view_lock():
            # One look at the view as committed now decides, and the commit below starts from that same version.
            ds = self._latest()
            properties = self._properties(ds)
            if json.loads(properties[MATERIALIZED_VIEW_DEFINITION]) != json.loads(previous):
                raise ValueError("Concurrent refresh changed the view. Replan the refresh")
            properties[MATERIALIZED_VIEW_DEFINITION] = next_definition
            if full:
                self._replace(df.collect(), properties)
                return
            schema = ds.schema
            if PRIMARY_KEY.encode() not in (schema.field(key).metadata or {}):
                raise ValueError(
                    f"Materialized view {self.name!r} was created before incremental views kept a primary key. "
                    "Use REFRESH MATERIALIZED VIEW ... FULL once"
                )
            # Lance compares the incoming schema with the table's exactly.
            rows = (
                pa.RecordBatch.from_struct_array(batch.to_struct_array().cast(pa.struct(schema)))
                for batch in df.to_arrow_iter()
            )
            staged, _ = (
                ds.merge_insert(key)
                .when_not_matched_insert_all()
                .execute_uncommitted(pa.RecordBatchReader.from_batches(schema, rows))
            )
            staged = dataclasses.replace(
                staged,
                transaction_properties={
                    **(staged.transaction_properties or {}),
                    MATERIALIZED_VIEW_DEFINITION: next_definition,
                },
            )
            try:
                # Lance refuses this commit when another writer has inserted one of
                # these keys, or replaced the view, since `ds` was read.
                lance.LanceDataset.commit(ds, staged)
            except CommitConflictError as exc:
                raise ValueError("Concurrent refresh changed the view. Replan the refresh") from exc
            self._latest()

    def version(self) -> str | None:
        return str(self._dataset().version)

    def _write(self, df: DataFrame, mode: Literal["create", "overwrite"], properties: dict[str, str] | None) -> None:
        # Lance reports the rows added between two versions only for a table with
        # stable row ids, and a write enables them only at creation.
        options: dict[str, Any] = {"enable_stable_row_ids": True}
        if properties:
            # Lance replaces the schema with the rows, so the properties travel as
            # its metadata. Start from the result's own Arrow schema: a schema
            # built by hand can change a column's type.
            schema = df.schema().to_pyarrow_schema()
            key = json.loads(properties.get(MATERIALIZED_VIEW_DEFINITION, "{}")).get("incremental_key")
            if key is not None:
                schema = _with_primary_key(schema, key)
            options["schema"] = schema.with_metadata(properties)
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
        try:
            self._write(df, "overwrite", properties)
        except CommitConflictError as exc:
            # Lance refuses an overwrite when another has replaced the table since this one read it.
            raise ValueError("Concurrent refresh changed the view. Replan the refresh") from exc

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
            self._handle = dataset

    def read(self, **options: Any) -> DataFrame:
        if self._handle is not None:
            # The version this object reports is the version it reads.
            options.setdefault("version", self._handle.version)
        io_config = options.pop("io_config", self.catalog._io_config)
        described = self._describe()
        if described.location and not described.storage_options and described.managed_versioning is not True:
            # The namespace gave this table a location and nothing else, so the
            # connector reads it there. Given the table's ID, the connector asks
            # the namespace about the table twice more to plan the read, and
            # again in every scan task.
            return read_lance(described.location, io_config=io_config, **options)
        return read_lance(
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            io_config=io_config,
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
