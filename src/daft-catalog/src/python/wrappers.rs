use std::sync::Arc;

use daft_core::{prelude::*, python::PySchema};
use daft_logical_plan::{LogicalPlanBuilder, PyLogicalPlanBuilder};
use indexmap::IndexMap;
use pyo3::{
    intern,
    prelude::*,
    types::{IntoPyDict, PyList},
};

use super::PyIdentifier;
use crate::{
    Catalog, Function, FunctionRef, Identifier, Table, TableRef,
    error::{CatalogError, CatalogResult},
    function::PyFunctionWrapper,
};

/// Wraps the plan in a Python DataFrame.
fn dataframe(py: Python<'_>, plan: LogicalPlanBuilder) -> PyResult<Bound<'_, PyAny>> {
    let builder = py
        .import(intern!(py, "daft.logical.builder"))?
        .getattr(intern!(py, "LogicalPlanBuilder"))?
        .call1((PyLogicalPlanBuilder::new(plan),))?;
    py.import(intern!(py, "daft.dataframe"))?
        .getattr(intern!(py, "DataFrame"))?
        .call1((builder,))
}

/// Newtype to implement the Catalog trait for a Python catalog
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct PyCatalogWrapper(Py<PyAny>);

impl From<Bound<'_, PyAny>> for PyCatalogWrapper {
    fn from(obj: Bound<'_, PyAny>) -> Self {
        Self(obj.unbind())
    }
}

impl PyCatalogWrapper {
    pub fn arced(self) -> Arc<Self> {
        Arc::new(self)
    }
}

impl Catalog for PyCatalogWrapper {
    fn name(&self) -> String {
        Python::attach(|py| {
            // catalog = 'python catalog object'
            let catalog = self.0.bind(py);
            // name = catalog.name
            let name = catalog
                .getattr(intern!(py, "name"))
                .expect("Catalog.name should never fail");
            let name: String = name.extract().expect("name must be a string");
            name
        })
    }

    fn to_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.0.clone_ref(py))
    }

    fn create_function(&self, ident: &Identifier, function: FunctionRef) -> CatalogResult<()> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident_py = PyIdentifier(ident.clone()).to_pyobj(py)?;
            let func_py = function.to_py(py)?;
            catalog.call_method1(intern!(py, "_create_function"), (ident_py, func_py))?;
            Ok(())
        })
    }

    fn create_namespace(&self, ident: &Identifier) -> CatalogResult<()> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            catalog.call_method1(intern!(py, "_create_namespace"), (ident,))?;
            Ok(())
        })
    }

    fn has_namespace(&self, ident: &Identifier) -> CatalogResult<bool> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            Ok(catalog
                .call_method1(intern!(py, "_has_namespace"), (ident,))?
                .extract()?)
        })
    }

    fn drop_namespace(&self, ident: &Identifier) -> CatalogResult<()> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            catalog.call_method1(intern!(py, "_drop_namespace"), (ident,))?;
            Ok(())
        })
    }

    fn list_namespaces(&self, pattern: Option<&str>) -> CatalogResult<Vec<Identifier>> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let namespaces_py =
                catalog.call_method1(intern!(py, "_list_namespaces"), (pattern,))?;
            Ok(namespaces_py
                .cast::<PyList>()
                .expect("Catalog._list_namespaces must return a list")
                .into_iter()
                .map(|ident| {
                    Ok(ident
                        .getattr(intern!(py, "_ident"))?
                        .extract::<PyIdentifier>()?
                        .0)
                })
                .collect::<PyResult<Vec<_>>>()?)
        })
    }

    fn create_table(&self, ident: &Identifier, schema: SchemaRef) -> CatalogResult<TableRef> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident_py = PyIdentifier(ident.clone()).to_pyobj(py)?;
            let schema = PySchema { schema };
            let schema_py = py
                .import(intern!(py, "daft.schema"))?
                .getattr(intern!(py, "Schema"))?
                .call_method1(intern!(py, "_from_pyschema"), (schema,))?;

            let table =
                match catalog.call_method1(intern!(py, "_create_table"), (ident_py, schema_py)) {
                    Ok(table) => table,
                    Err(err) => {
                        // Translate the typed TableAlreadyExistsError back into
                        // CatalogError::ObjectAlreadyExists so SQL callers can
                        // match it precisely instead of inspecting messages.
                        let already_exists_type = py
                            .import(intern!(py, "daft.catalog"))
                            .and_then(|m| m.getattr(intern!(py, "TableAlreadyExistsError")));
                        if let Ok(already_exists_type) = already_exists_type
                            && err.is_instance(py, &already_exists_type)
                        {
                            return Err(CatalogError::obj_already_exists("table", ident));
                        }
                        return Err(err.into());
                    }
                };
            Ok(Arc::new(PyTableWrapper(table.unbind())) as Arc<dyn Table>)
        })
    }

    fn create_table_as(
        &self,
        ident: &Identifier,
        plan: LogicalPlanBuilder,
        properties: IndexMap<String, String>,
    ) -> CatalogResult<TableRef> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            let df = dataframe(py, plan)?;
            // Catalogs written before table properties existed take two arguments.
            let table = if properties.is_empty() {
                catalog.call_method1(intern!(py, "_create_table_as"), (ident, df))?
            } else {
                catalog.call_method1(
                    intern!(py, "_create_table_as"),
                    (ident, df, properties.into_py_dict(py)?),
                )?
            };
            Ok(Arc::new(PyTableWrapper(table.unbind())) as Arc<dyn Table>)
        })
    }

    fn has_table(&self, ident: &Identifier) -> CatalogResult<bool> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            Ok(catalog
                .call_method1(intern!(py, "_has_table"), (ident,))?
                .extract()?)
        })
    }

    fn drop_table(&self, ident: &Identifier) -> CatalogResult<()> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident = PyIdentifier(ident.clone()).to_pyobj(py)?;
            catalog.call_method1(intern!(py, "_drop_table"), (ident,))?;
            Ok(())
        })
    }

    fn list_tables(&self, pattern: Option<&str>) -> CatalogResult<Vec<Identifier>> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let namespaces_py = catalog.call_method1(intern!(py, "_list_tables"), (pattern,))?;
            Ok(namespaces_py
                .cast::<PyList>()
                .expect("Catalog._list_tables must return a list")
                .into_iter()
                .map(|ident| {
                    Ok(ident
                        .getattr(intern!(py, "_ident"))?
                        .extract::<PyIdentifier>()?
                        .0)
                })
                .collect::<PyResult<Vec<_>>>()?)
        })
    }

    fn get_table(&self, ident: &Identifier) -> CatalogResult<TableRef> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident_py = PyIdentifier(ident.clone()).to_pyobj(py)?;
            match catalog.call_method1(intern!(py, "_get_table"), (ident_py,)) {
                Ok(table) => Ok(Arc::new(PyTableWrapper(table.unbind())) as Arc<dyn Table>),
                Err(err) => {
                    // A caller that looks a name up in several places has to
                    // tell a table that is not here from a lookup that failed.
                    let not_found_type = py
                        .import(intern!(py, "daft.catalog"))
                        .and_then(|m| m.getattr(intern!(py, "NotFoundError")));
                    if let Ok(not_found_type) = not_found_type
                        && err.is_instance(py, &not_found_type)
                    {
                        return Err(CatalogError::obj_not_found("Table", ident));
                    }
                    Err(err.into())
                }
            }
        })
    }

    fn get_function(&self, ident: &Identifier) -> CatalogResult<FunctionRef> {
        Python::attach(|py| {
            let catalog = self.0.bind(py);
            let ident_py = PyIdentifier(ident.clone()).to_pyobj(py)?;
            match catalog.call_method1(intern!(py, "_get_function"), (ident_py,)) {
                Ok(result) => {
                    Ok(Arc::new(PyFunctionWrapper::new(result.unbind())) as Arc<dyn Function>)
                }
                Err(err) => {
                    let not_found_type = py
                        .import(intern!(py, "daft.catalog"))
                        .and_then(|m| m.getattr(intern!(py, "NotFoundError")));
                    if let Ok(not_found_type) = not_found_type
                        && err.is_instance(py, &not_found_type)
                    {
                        return Err(CatalogError::obj_not_found("Function", ident));
                    }
                    Err(err.into())
                }
            }
        })
    }
}

/// Newtype to implement the Table trait for a Python table
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct PyTableWrapper(Py<PyAny>);

impl From<Bound<'_, PyAny>> for PyTableWrapper {
    fn from(obj: Bound<'_, PyAny>) -> Self {
        Self(obj.unbind())
    }
}

impl PyTableWrapper {
    pub fn arced(self) -> Arc<Self> {
        Arc::new(self)
    }
    fn write(
        &self,
        method: &str,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()> {
        Python::attach(|py| {
            let df = dataframe(py, plan)?;
            self.0
                .bind(py)
                .call_method(method, (df,), Some(&options.into_py_dict(py)?))?;
            Ok(())
        })
    }
}

impl Table for PyTableWrapper {
    fn name(&self) -> String {
        Python::attach(|py| {
            let table = self.0.bind(py);
            table
                .getattr(intern!(py, "name"))
                .expect("Table.name() should never fail")
                .extract()
                .expect("Table.name() must return a string")
        })
    }

    fn schema(&self) -> CatalogResult<SchemaRef> {
        Python::attach(|py| {
            let table = self.0.bind(py);
            let schema_py = table.call_method0(intern!(py, "schema"))?;
            let schema = schema_py
                .getattr(intern!(py, "_schema"))?
                .cast::<PySchema>()
                .expect("downcast to PySchema failed")
                .borrow();
            Ok(schema.schema.clone())
        })
    }

    fn to_logical_plan(&self) -> CatalogResult<LogicalPlanBuilder> {
        Python::attach(|py| {
            // table = 'python table object'
            let table = self.0.bind(py);
            // df = table.read()
            let df = table.call_method0(intern!(py, "read"))?;
            // builder = df._builder()
            let builder_py = df
                .getattr(intern!(py, "_builder"))?
                .getattr(intern!(py, "_builder"))?;
            // builder as PyLogicalPlanBuilder
            let builder = builder_py
                .cast::<PyLogicalPlanBuilder>()
                .expect("downcast to PyLogicalPlanBuilder failed")
                .borrow();
            Ok(builder.builder.clone())
        })
    }

    fn properties(&self) -> CatalogResult<IndexMap<String, String>> {
        Python::attach(|py| {
            Ok(self
                .0
                .bind(py)
                .call_method0(intern!(py, "properties"))?
                .extract()?)
        })
    }

    fn version(&self) -> CatalogResult<Option<String>> {
        Python::attach(|py| {
            Ok(self
                .0
                .bind(py)
                .call_method0(intern!(py, "version"))?
                .extract()?)
        })
    }

    fn snapshot(&self, version: &str) -> CatalogResult<Option<String>> {
        Python::attach(|py| {
            let table = self.0.bind(py);
            if !table.hasattr(intern!(py, "_snapshot"))? {
                return Ok(None);
            }
            Ok(table
                .call_method1(intern!(py, "_snapshot"), (version,))?
                .extract()?)
        })
    }

    fn incremental_scan(
        &self,
        key: &str,
        generation: &str,
        version: &str,
        previous: Option<(&str, &str)>,
        target: Option<(&str, &str)>,
    ) -> CatalogResult<(Result<LogicalPlanBuilder, String>, String)> {
        Python::attach(|py| {
            let table = self.0.bind(py);
            if !table.hasattr(intern!(py, "_incremental_scan"))? {
                return Err(CatalogError::unsupported(
                    "Table does not support incremental scans",
                ));
            }
            let result = table.call_method1(
                intern!(py, "_incremental_scan"),
                (key, generation, version, previous, target),
            )?;
            let (df, snapshot, why): (Option<Bound<PyAny>>, String, Option<String>) =
                result.extract()?;
            let Some(df) = df else {
                return Ok((Err(why.unwrap_or_default()), snapshot));
            };
            let builder = df
                .getattr(intern!(py, "_builder"))?
                .getattr(intern!(py, "_builder"))?;
            let builder: PyRef<PyLogicalPlanBuilder> = builder.extract().map_err(PyErr::from)?;
            Ok((Ok(builder.builder.clone()), snapshot))
        })
    }

    fn publish_incremental(
        &self,
        plan: LogicalPlanBuilder,
        previous: &str,
        next: &str,
        full: bool,
    ) -> CatalogResult<()> {
        Python::attach(|py| {
            let df = dataframe(py, plan)?;
            self.0.bind(py).call_method1(
                intern!(py, "_publish_incremental"),
                (df, previous, next, full),
            )?;
            Ok(())
        })
    }

    fn replace(
        &self,
        plan: LogicalPlanBuilder,
        properties: IndexMap<String, String>,
    ) -> CatalogResult<()> {
        Python::attach(|py| {
            let df = dataframe(py, plan)?;
            self.0
                .bind(py)
                .call_method1(intern!(py, "_replace"), (df, properties.into_py_dict(py)?))?;
            Ok(())
        })
    }

    fn set_properties(
        &self,
        properties: IndexMap<String, String>,
        expected_version: Option<String>,
    ) -> CatalogResult<()> {
        Python::attach(|py| {
            self.0.bind(py).call_method1(
                intern!(py, "_set_properties"),
                (properties.into_py_dict(py)?, expected_version),
            )?;
            Ok(())
        })
    }

    fn append(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()> {
        self.write("append", plan, options)
    }

    fn overwrite(
        &self,
        plan: LogicalPlanBuilder,
        options: IndexMap<String, Literal>,
    ) -> CatalogResult<()> {
        self.write("overwrite", plan, options)
    }

    fn to_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.0.clone_ref(py))
    }
}
