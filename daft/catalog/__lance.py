"""Bind one Lance namespace to a Daft catalog."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import lance
import lance_namespace as ln
from daft_lance import read_lance, write_lance

from daft.catalog import Catalog, Function, Identifier, NotFoundError, Properties, Schema, Table

if TYPE_CHECKING:
    from collections.abc import Callable

    from daft.dataframe import DataFrame
    from daft.io.partitioning import PartitionField


class LanceCatalog(Catalog):
    def __init__(self, impl: str, properties: dict[str, str], namespace: list[str]):
        self.impl = impl
        self.properties = properties.copy()
        self.namespace = namespace.copy()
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
            table_id=table.table_id,
            mode="create",
        )
        return table

    def _create_table_as(self, ident: Identifier, df: DataFrame) -> Table:
        table = LanceTable(self, ident)
        # daft-lance reserves the table before it writes, and the reservation
        # outlives a failed write. Finish the query first, then commit the table
        # and its rows together.
        write_lance(
            df.collect(),
            mode="create",
            table_id=table.table_id,
            namespace_impl=self.impl,
            namespace_properties=self.properties,
        )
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
        raise NotImplementedError("Dropping Lance tables is unsupported")


class LanceTable(Table):
    def __init__(self, catalog: LanceCatalog, ident: Identifier):
        if len(ident) != 1:
            raise ValueError("Use an unqualified table name within the attached Lance namespace")
        self.catalog = catalog
        self.table_id = [*catalog.namespace, ident[0]]

    @property
    def name(self) -> str:
        return self.table_id[-1]

    def schema(self) -> Schema:
        dataset = lance.dataset(namespace_client=self.catalog.client, table_id=self.table_id)
        return Schema.from_pyarrow_schema(dataset.schema)

    def read(self, **options: Any) -> DataFrame:
        return read_lance(
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            **options,
        )

    def append(self, df: DataFrame, **options: Any) -> None:
        # Direct Lance writes bypass the LanceDB view's read-only check.
        dataset = lance.dataset(namespace_client=self.catalog.client, table_id=self.table_id)
        if b"mv.definition" in (dataset.schema.metadata or {}):
            raise ValueError(f"Cannot append to LanceDB materialized view {self.name!r}")
        write_lance(
            df,
            mode="append",
            table_id=self.table_id,
            namespace_impl=self.catalog.impl,
            namespace_properties=self.catalog.properties,
            **options,
        )

    def overwrite(self, df: DataFrame, **options: Any) -> None:
        raise NotImplementedError("Overwriting Lance tables is unsupported")
