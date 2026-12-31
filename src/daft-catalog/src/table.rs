use std::sync::Arc;

use daft_core::prelude::*;
use daft_logical_plan::{LogicalPlanBuilder, LogicalPlanRef};
use indexmap::IndexMap;

use crate::error::{CatalogError, CatalogResult};

/// Property that marks a table as a materialized view and holds its definition.
pub const MATERIALIZED_VIEW_DEFINITION: &str = "daft.mv.definition";

/// Table implementation reference.
pub type TableRef = Arc<dyn Table>;

/// Table sources for now are just references.
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub enum TableSource {
    /// Table source for CREATE TABLE t (<schema>)
    Schema(SchemaRef),
    /// Table source for CREATE TABLE t AS <view>
    View(LogicalPlanRef),
}

impl From<SchemaRef> for TableSource {
    fn from(schema: SchemaRef) -> Self {
        Self::Schema(schema)
    }
}

impl From<LogicalPlanRef> for TableSource {
    fn from(view: LogicalPlanRef) -> Self {
        Self::View(view)
    }
}

impl From<LogicalPlanBuilder> for TableSource {
    fn from(view: LogicalPlanBuilder) -> Self {
        Self::View(view.build())
    }
}

/// TODO consider moving out to daft-table, but this isn't necessary or helpful right now.
#[cfg(debug_assertions)]
pub trait Table: Sync + Send + std::fmt::Debug {
    /// Returns the table name.
    fn name(&self) -> String;

    /// Returns the table schema
    fn schema(&self) -> CatalogResult<SchemaRef>;

    /// Returns a logical plan for this table.
    fn to_logical_plan(&self) -> CatalogResult<LogicalPlanBuilder>;

    /// True for a lazy view over a query, which holds no rows of its own.
    fn is_view(&self) -> bool {
        false
    }

    /// Properties stored with the table, such as a materialized view's definition.
    fn properties(&self) -> CatalogResult<IndexMap<String, String>> {
        Ok(IndexMap::new())
    }

    /// The version of the table's contents, for tables that have one.
    fn version(&self) -> CatalogResult<Option<String>> {
        Ok(None)
    }

    /// What identifies the table's history at a version, for tables that record it.
    /// A table dropped and created again can reach the same version with another history.
    fn snapshot(&self, _version: &str) -> CatalogResult<Option<String>> {
        Ok(None)
    }

    /// The rows added to this table between the version and snapshot in
    /// `previous` and `version`, and the snapshot at `version`. Without
    /// `previous`, every row at `version`.
    ///
    /// For a directly projected key, target names the destination in this catalog
    /// and the key column at this source. A scan may skip already published keys.
    ///
    /// The rows are an `Err` with the reason when the table cannot tell which
    /// were added, such as when something other than appends happened in
    /// between. The caller then reads the table at `version` in full.
    fn incremental_scan(
        &self,
        _key: &str,
        _generation: &str,
        _version: &str,
        _previous: Option<(&str, &str)>,
        _target: Option<(&str, &str)>,
    ) -> CatalogResult<(Result<LogicalPlanBuilder, String>, String)> {
        Err(CatalogError::unsupported(
            "Table does not support incremental scans",
        ))
    }

    /// Publish a refresh against the definition that was used to plan it.
    fn publish_incremental(
        &self,
        _plan: LogicalPlanBuilder,
        _previous: &str,
        _next: &str,
        _full: bool,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(
            "Table does not support incremental refresh",
        ))
    }

    /// Replace the properties and keep the rows.
    ///
    /// With `expected_version`, the write must fail if the table is no longer
    /// at that version, so a caller that read the properties at that version
    /// cannot overwrite a change made since. A table without versions cannot
    /// make that check.
    fn set_properties(
        &self,
        _properties: IndexMap<String, String>,
        _expected_version: Option<String>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(format!(
            "table {} cannot store properties",
            self.name()
        )))
    }

    /// Replace the rows and the properties in one commit.
    fn replace(
        &self,
        _plan: LogicalPlanBuilder,
        _properties: IndexMap<String, String>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(format!(
            "table {} cannot store properties",
            self.name()
        )))
    }

    /// Append data to the table. Equivalent to `INSERT INTO` in SQL
    fn append(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()>;
    /// Overwrite table with data. Equivalent to `INSERT OVERWRITE` in SQL
    fn overwrite(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()>;

    /// Create/extract a Python object that subclasses the Table ABC
    #[cfg(feature = "python")]
    fn to_py(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>>;
}

#[cfg(not(debug_assertions))]
pub trait Table: Sync + Send {
    /// Returns the table name.
    fn name(&self) -> String;

    /// Returns the table schema
    fn schema(&self) -> CatalogResult<SchemaRef>;

    /// Returns a logical plan for this table.
    fn to_logical_plan(&self) -> CatalogResult<LogicalPlanBuilder>;

    /// True for a lazy view over a query, which holds no rows of its own.
    fn is_view(&self) -> bool {
        false
    }

    /// Properties stored with the table, such as a materialized view's definition.
    fn properties(&self) -> CatalogResult<IndexMap<String, String>> {
        Ok(IndexMap::new())
    }

    /// The version of the table's contents, for tables that have one.
    fn version(&self) -> CatalogResult<Option<String>> {
        Ok(None)
    }

    /// What identifies the table's history at a version, for tables that record it.
    /// A table dropped and created again can reach the same version with another history.
    fn snapshot(&self, _version: &str) -> CatalogResult<Option<String>> {
        Ok(None)
    }

    /// The rows added to this table between the version and snapshot in
    /// `previous` and `version`, and the snapshot at `version`. Without
    /// `previous`, every row at `version`.
    ///
    /// For a directly projected key, target names the destination in this catalog
    /// and the key column at this source. A scan may skip already published keys.
    ///
    /// The rows are an `Err` with the reason when the table cannot tell which
    /// were added, such as when something other than appends happened in
    /// between. The caller then reads the table at `version` in full.
    fn incremental_scan(
        &self,
        _key: &str,
        _generation: &str,
        _version: &str,
        _previous: Option<(&str, &str)>,
        _target: Option<(&str, &str)>,
    ) -> CatalogResult<(Result<LogicalPlanBuilder, String>, String)> {
        Err(CatalogError::unsupported(
            "Table does not support incremental scans",
        ))
    }

    /// Publish a refresh against the definition that was used to plan it.
    fn publish_incremental(
        &self,
        _plan: LogicalPlanBuilder,
        _previous: &str,
        _next: &str,
        _full: bool,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(
            "Table does not support incremental refresh",
        ))
    }

    /// Replace the properties and keep the rows.
    ///
    /// With `expected_version`, the write must fail if the table is no longer
    /// at that version, so a caller that read the properties at that version
    /// cannot overwrite a change made since. A table without versions cannot
    /// make that check.
    fn set_properties(
        &self,
        _properties: IndexMap<String, String>,
        _expected_version: Option<String>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(format!(
            "table {} cannot store properties",
            self.name()
        )))
    }

    /// Replace the rows and the properties in one commit.
    fn replace(
        &self,
        _plan: LogicalPlanBuilder,
        _properties: IndexMap<String, String>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(format!(
            "table {} cannot store properties",
            self.name()
        )))
    }

    /// Append data to the table. Equivalent to `INSERT INTO` in SQL
    fn append(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()>;
    /// Overwrite table with data. Equivalent to `INSERT OVERWRITE` in SQL
    fn overwrite(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()>;

    /// Create/extract a Python object that subclasses the Table ABC
    #[cfg(feature = "python")]
    fn to_py(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>>;
}

/// View is an immutable Table backed by a DataFrame.
#[derive(Clone)]
#[cfg_attr(feature = "python", pyo3::pyclass(skip_from_py_object))]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct View {
    name: String,
    plan: LogicalPlanBuilder,
}

impl View {
    pub fn new(name: impl Into<String>, plan: impl Into<LogicalPlanBuilder>) -> Self {
        Self {
            name: name.into(),
            plan: plan.into(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn plan(&self) -> LogicalPlanBuilder {
        self.plan.clone()
    }
}

impl Table for View {
    fn name(&self) -> String {
        self.name().to_string()
    }

    /// Returns a reference to the inner plan's schema
    fn schema(&self) -> CatalogResult<SchemaRef> {
        Ok(self.plan().schema())
    }

    /// Returns a reference to the inner plan
    fn to_logical_plan(&self) -> CatalogResult<LogicalPlanBuilder> {
        Ok(self.plan())
    }

    fn is_view(&self) -> bool {
        true
    }

    fn append(
        &self,
        _plan: LogicalPlanBuilder,
        _options: IndexMap<String, Literal>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(
            "cannot modify the data in a view",
        ))
    }

    fn overwrite(
        &self,
        _plan: LogicalPlanBuilder,
        _options: IndexMap<String, Literal>,
    ) -> CatalogResult<()> {
        Err(CatalogError::unsupported(
            "cannot modify the data in a view",
        ))
    }

    #[cfg(feature = "python")]
    fn to_py(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
        use pyo3::{intern, types::PyAnyMethods};

        use crate::python::PyTable;

        let pytable = PyTable(Arc::new(self.clone()));

        Ok(py
            .import(intern!(py, "daft.catalog.__internal"))?
            .getattr("View")?
            .call1((pytable,))?
            .unbind())
    }
}
