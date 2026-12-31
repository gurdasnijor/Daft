use std::{collections::HashMap, sync::Arc};

use daft_catalog::{Identifier, TableSource, error::CatalogError};
use daft_context::partition_cache::logical_plan_from_micropartitions;
use daft_core::{prelude::Utf8Array, series::IntoSeries};
use daft_dsl::resolved_col;
use daft_logical_plan::{LogicalPlan, LogicalPlanBuilder};
use daft_micropartition::MicroPartition;
use daft_recordbatch::RecordBatch;
use daft_session::Session;
#[cfg(feature = "python")]
use pyo3::Python;

#[cfg(feature = "python")]
pyo3::import_exception!(daft.catalog, TableAlreadyExistsError);

use crate::{
    SQLPlanner,
    error::{PlannerError, SQLPlannerResult},
    materialized_view::{self, Definition},
    planner::ParsedStatement,
    statement::{self, Statement},
    unsupported_sql_err,
};

/// Execute result is always a dataframe.
pub(crate) type DataFrame = Arc<LogicalPlan>;

/// Execute SQL statements against the session.
pub(crate) fn execute_statement(
    sess: &Session,
    statement: &str,
    ctes: HashMap<String, LogicalPlanBuilder>,
) -> SQLPlannerResult<Option<DataFrame>> {
    // Parse the whole script before performing any writes. Resolve names one
    // statement at a time so views and committed tables are visible immediately.
    let statements = SQLPlanner::parse_statements(statement)?;
    let mut result = None;
    // A script names the views to refresh one statement at a time. They are
    // held until a statement of another kind, which may change what a refresh
    // reads, and then refreshed as one set.
    let mut refreshes = vec![];
    for statement in &statements {
        let refresh = matches!(statement, ParsedStatement::RefreshMaterializedView { .. });
        if !refresh && !refreshes.is_empty() {
            materialized_view::refresh(sess, std::mem::take(&mut refreshes))?;
        }
        let stmt = SQLPlanner::new(sess)
            .with_ctes(&ctes)
            .plan_parsed(statement)?;
        if let Statement::RefreshMaterializedView { name, full } = stmt {
            refreshes.push((name, full));
            result = None;
        } else {
            result = execute(sess, stmt)?;
        }
    }
    if !refreshes.is_empty() {
        materialized_view::refresh(sess, refreshes)?;
    }
    Ok(result)
}

fn execute(sess: &Session, stmt: Statement) -> SQLPlannerResult<Option<DataFrame>> {
    match stmt {
        Statement::Select(select) => Ok(Some(select)),
        Statement::CreateView {
            name,
            query,
            replace,
        } => {
            sess.create_view(name, query, replace)?;
            Ok(None)
        }
        Statement::Insert {
            name,
            query,
            columns,
        } => execute_insert(sess, &name, query, columns),
        Statement::Set(set) => execute_set(sess, set),
        Statement::Use(use_) => execute_use(sess, use_),
        Statement::ShowTables(show_tables) => execute_show_tables(sess, show_tables),
        Statement::CreateTable(create_table) => execute_create_table(sess, create_table),
        Statement::CreateMaterializedView(create) => {
            materialized_view::create(sess, create)?;
            Ok(None)
        }
        Statement::RefreshMaterializedView { name, full } => {
            materialized_view::refresh(sess, vec![(name, full)])?;
            Ok(None)
        }
        Statement::DropMaterializedView { names, if_exists } => {
            materialized_view::drop(sess, &names, if_exists)?;
            Ok(None)
        }
        Statement::AlterMaterializedView { name, settings } => {
            materialized_view::alter(sess, &name, &settings)?;
            Ok(None)
        }
        Statement::AlterMaterializedViewQuery { name, query } => {
            materialized_view::alter_query(sess, &name, query)?;
            Ok(None)
        }
    }
}

fn execute_insert(
    sess: &Session,
    name: &Identifier,
    query: LogicalPlanBuilder,
    columns: Vec<String>,
) -> SQLPlannerResult<Option<DataFrame>> {
    let table = sess.get_table(name)?;
    let target = table.schema()?;
    let source = query.schema();
    if source.len() != target.len() || (!columns.is_empty() && columns.len() != target.len()) {
        return Err(PlannerError::invalid_operation(format!(
            "INSERT INTO {name} requires all {} columns exactly once",
            target.len()
        )));
    }
    // SQL maps the SELECT list by position, even when its aliases differ.
    let columns = if columns.is_empty() {
        target.field_names().map(str::to_string).collect()
    } else {
        columns
    };
    let mut mapping: HashMap<_, _> = columns.into_iter().zip(source.field_names()).collect();
    let projection = target
        .field_names()
        .map(|col| {
            let input = mapping.remove(col).ok_or_else(|| {
                PlannerError::invalid_operation(format!(
                    "Missing or duplicate INSERT target column for {name}: {col}"
                ))
            })?;
            Ok(resolved_col(input).alias(col))
        })
        .collect::<SQLPlannerResult<_>>()?;
    table.append(query.select(projection)?, Default::default())?;
    Ok(None)
}

fn execute_set(_: &Session, _: statement::Set) -> SQLPlannerResult<Option<DataFrame>> {
    unsupported_sql_err!("SET statement")
}

fn execute_use(sess: &Session, use_: statement::Use) -> SQLPlannerResult<Option<DataFrame>> {
    sess.set_catalog(Some(&use_.catalog))?;
    sess.set_namespace(use_.namespace.as_ref())?;
    Ok(None)
}

fn execute_create_table(
    sess: &Session,
    create_table: statement::CreateTable,
) -> SQLPlannerResult<Option<DataFrame>> {
    let name = &create_table.name;

    if create_table.temporary {
        #[cfg(feature = "python")]
        if let TableSource::View(query) = create_table.source {
            sess.materialize_temp_table(name.name(), query, create_table.if_not_exists)?;
            return Ok(None);
        }
        unsupported_sql_err!("Temporary tables require AS SELECT and the Python runner");
    }

    // Resolve the name by the rules SELECT and INSERT use for it.
    let (catalog, ident, exists) = sess.create_table_target(name)?;
    if exists {
        if create_table.if_not_exists {
            return Ok(None);
        }
        return Err(CatalogError::obj_already_exists("Table", name).into());
    }

    let created = match create_table.source {
        TableSource::Schema(schema) => catalog.create_table(&ident, schema).map(|_| ()),
        // The catalog evaluates the query before it publishes the table.
        TableSource::View(plan) => catalog
            .create_table_as(&ident, plan.into(), Default::default())
            .map(|_| ()),
    };
    match created {
        Ok(()) => Ok(None),
        // Another caller created the table after the check above. That table
        // satisfies IF NOT EXISTS.
        Err(e) if create_table.if_not_exists && is_table_already_exists_error(&e) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Returns true if the error indicates the table already exists.
///
/// Daft-native catalogs surface this as CatalogError::ObjectAlreadyExists
/// (PyCatalogWrapper translates the typed TableAlreadyExistsError back into
/// this variant).
fn is_table_already_exists_error(e: &CatalogError) -> bool {
    match e {
        CatalogError::ObjectAlreadyExists { .. } => true,
        #[cfg(feature = "python")]
        CatalogError::PythonError { source } => {
            Python::attach(|py| source.is_instance_of::<TableAlreadyExistsError>(py))
        }
        _ => false,
    }
}

fn execute_show_tables(
    sess: &Session,
    show_tables: statement::ShowTables,
) -> SQLPlannerResult<Option<DataFrame>> {
    // The alias is the name that resolves in SQL, whatever the catalog calls itself.
    let alias = show_tables
        .catalog
        .clone()
        .or_else(|| sess.current_catalog_alias());
    // lookup or use current schema
    let catalog = match show_tables.catalog {
        Some(catalog) => sess.get_catalog(&catalog)?,
        None => sess.current_catalog()?.ok_or_else(|| {
            PlannerError::invalid_operation(
                "No catalog is currently set. Use 'USE <catalog>' to set a catalog.".to_string(),
            )
        })?,
    };

    let namespace = if show_tables.use_current_namespace {
        sess.current_namespace()?
    } else {
        None
    };
    let mut tables = catalog.list_tables(show_tables.pattern.as_deref())?;
    if let Some(namespace) = namespace.as_deref() {
        // Catalogs interpret patterns differently. Compare identifier parts so
        // choosing a namespace does not change the pattern passed to the catalog.
        tables.retain(|table| table.qualifier() == Some(namespace));
    }

    if show_tables.materialized_views {
        // Each row costs one read of a table's properties.
        let mut rows = vec![];
        for ident in &tables {
            let table = catalog.get_table(ident)?;
            if let Some((definition, _)) = Definition::load(ident, &table)? {
                rows.push(vec![
                    alias.clone(),
                    ident.qualifier().map(|namespace| namespace.join(".")),
                    Some(ident.name().to_string()),
                    Some(definition.query),
                    Some(definition.refreshed_at),
                ]);
            }
        }
        let columns = ["catalog", "namespace", "name", "query", "refreshed_at"];
        return show_result(&columns, rows);
    }

    // these are typical `show` columns which are simplififed INFORMATION_SCHEMA.TABLES columns
    let rows = tables
        .iter()
        .map(|ident| {
            vec![
                Some(catalog.name()),
                ident.qualifier().map(|namespace| namespace.join(".")),
                Some(ident.name().to_string()),
            ]
        })
        .collect();
    show_result(&["catalog", "namespace", "table"], rows)
}

/// Builds the result of a SHOW statement from rows of optional strings.
fn show_result(
    columns: &[&str],
    rows: Vec<Vec<Option<String>>>,
) -> SQLPlannerResult<Option<DataFrame>> {
    use daft_core::prelude::{DataType, Field, Schema};
    let schema = Schema::new(columns.iter().map(|name| Field::new(*name, DataType::Utf8)));
    let series = columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            Utf8Array::from_iter(name, rows.iter().map(|row| row[i].clone())).into_series()
        })
        .collect();
    let rb = RecordBatch::from_nonempty_columns(series)?;

    let part = MicroPartition::new_loaded(schema.into(), Arc::new(vec![rb]), None);

    let scan = logical_plan_from_micropartitions(vec![part])?;

    Ok(Some(scan.build()))
}
