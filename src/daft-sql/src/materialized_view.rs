//! Materialized views: catalog tables whose rows are the result of a stored query.
//!
//! The definition is one JSON value kept with the table, under the property
//! [`MATERIALIZED_VIEW_DEFINITION`]. Rows change only through a refresh, which
//! replaces them and the definition in one commit.

use std::collections::BTreeMap;

use daft_catalog::{Identifier, MATERIALIZED_VIEW_DEFINITION, TableRef, error::CatalogError};
use daft_core::prelude::Schema;
use daft_session::{Session, TableLocation};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::{
    SQLPlanner,
    error::{PlannerError, SQLPlannerResult},
    invalid_operation_err,
    statement::{CreateMaterializedView, MaterializedViewQuery},
};

/// The newest definition format this build reads and the one it writes.
const FORMAT: u64 = 1;

/// What a materialized view stores about itself.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Definition {
    pub format: u64,
    /// The query as sqlparser prints it, with names as written.
    pub query: String,
    /// The alias of the current catalog when the view was created.
    pub catalog: Option<String>,
    /// The current namespace when the view was created.
    pub namespace: Vec<String>,
    pub auto_refresh_enabled: bool,
    pub auto_refresh_interval_seconds: Option<u64>,
    /// When the rows were last replaced, in UTC.
    pub refreshed_at: String,
    /// Each catalog table the query read, with its version at the last refresh.
    pub sources: BTreeMap<String, Option<String>>,
    /// Changes whenever the rows are replaced: on create and on every rebuild.
    /// A reader that follows the view's changes must start over when it changes.
    pub generation: String,
}

impl Definition {
    fn new(sess: &Session, query: &MaterializedViewQuery) -> SQLPlannerResult<Self> {
        Ok(Self {
            format: FORMAT,
            query: query.text.clone(),
            catalog: sess.current_catalog_alias(),
            namespace: sess.current_namespace()?.unwrap_or_default(),
            auto_refresh_enabled: false,
            auto_refresh_interval_seconds: None,
            refreshed_at: now(),
            sources: query.sources.clone(),
            generation: new_generation(),
        })
    }

    /// The definition after a refresh that replaced the rows with the result of `query`.
    fn rebuilt(&self, query: &MaterializedViewQuery) -> Self {
        Self {
            refreshed_at: now(),
            sources: query.sources.clone(),
            generation: new_generation(),
            ..self.clone()
        }
    }

    fn to_json(&self) -> String {
        serde_json::to_string(self).expect("a definition holds only strings, numbers and lists")
    }

    /// Reads the definition stored with `table`, if it is a materialized view.
    pub(crate) fn load(name: &Identifier, table: &TableRef) -> SQLPlannerResult<Option<Self>> {
        let Some(json) = table
            .properties()?
            .shift_remove(MATERIALIZED_VIEW_DEFINITION)
        else {
            return Ok(None);
        };
        let invalid = |reason: String| {
            PlannerError::invalid_operation(format!(
                "Materialized view {name} has an unreadable definition: {reason}"
            ))
        };
        let value: serde_json::Value =
            serde_json::from_str(&json).map_err(|e| invalid(e.to_string()))?;
        match value.get("format").and_then(serde_json::Value::as_u64) {
            Some(format) if format <= FORMAT => {}
            Some(format) => invalid_operation_err!(
                "Materialized view {name} uses definition format {format}; this version of Daft reads up to {FORMAT}"
            ),
            None => return Err(invalid("it has no format number".to_string())),
        }
        serde_json::from_value(value)
            .map(Some)
            .map_err(|e| invalid(e.to_string()))
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn new_generation() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// A materialized view found in a catalog.
struct Found {
    table: TableRef,
    location: TableLocation,
    definition: Definition,
}

/// Resolves `name` as tables are resolved, and requires a materialized view there.
fn find(sess: &Session, name: &Identifier) -> SQLPlannerResult<Found> {
    let (table, location) = sess.locate_table(name)?;
    let definition = match &location {
        Some(_) => Definition::load(name, &table)?,
        // A temporary table or session view is never a materialized view.
        None => None,
    };
    match (location, definition) {
        (Some(location), Some(definition)) => Ok(Found {
            table,
            location,
            definition,
        }),
        _ => invalid_operation_err!("{name} is not a materialized view"),
    }
}

/// CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> AS <query>
pub(crate) fn create(sess: &Session, statement: CreateMaterializedView) -> SQLPlannerResult<()> {
    let name = &statement.name;
    // Resolve the name by the rules CREATE TABLE uses for it.
    let (catalog, ident, exists) = sess.create_table_target(name)?;
    if exists {
        if statement.if_not_exists {
            return Ok(());
        }
        return Err(CatalogError::obj_already_exists("Table", name).into());
    }
    let definition = Definition::new(sess, &statement.query)?;
    let properties = IndexMap::from([(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.to_json(),
    )]);
    // The catalog evaluates the query before it publishes the table.
    catalog.create_table_as(&ident, statement.query.plan.into(), properties)?;
    Ok(())
}

/// REFRESH MATERIALIZED VIEW <name> [FULL]
///
/// Every refresh rebuilds the view, so FULL changes nothing yet.
pub(crate) fn refresh(sess: &Session, name: &Identifier, _full: bool) -> SQLPlannerResult<()> {
    let Found {
        table, definition, ..
    } = find(sess, name)?;

    // Plan under the catalog and namespace that were current at creation, so
    // unqualified names keep their meaning whatever USE is in effect now.
    let scope = sess.fork();
    if let Err(e) = scope.set_catalog(definition.catalog.as_deref()) {
        invalid_operation_err!(
            "Cannot refresh materialized view {name}: its query was written with current catalog {}, and this session has not attached a catalog under that name ({e})",
            definition.catalog.as_deref().unwrap_or_default()
        );
    }
    let namespace = if definition.namespace.is_empty() {
        None
    } else {
        Some(Identifier::try_new(definition.namespace.iter())?)
    };
    scope.set_namespace(namespace.as_ref())?;
    let query = SQLPlanner::new(&scope).plan_materialized_view_query(&definition.query)?;

    check_schema(name, table.schema()?.as_ref(), query.plan.schema().as_ref())?;

    // Keep whatever else the table stores, and replace the definition with the rows.
    let mut properties = table.properties()?;
    properties.insert(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.rebuilt(&query).to_json(),
    );
    table.replace(query.plan.into(), properties)?;
    Ok(())
}

/// A refresh must produce the columns the view already has.
fn check_schema(name: &Identifier, stored: &Schema, planned: &Schema) -> SQLPlannerResult<()> {
    let mut differences = vec![];
    for field in stored {
        match planned.get_field(&field.name) {
            Ok(new) if new.dtype == field.dtype => {}
            Ok(new) => differences.push(format!(
                "{} is {} in the view and {} in the query",
                field.name, field.dtype, new.dtype
            )),
            Err(_) => differences.push(format!("{} is missing from the query", field.name)),
        }
    }
    for field in planned {
        if !stored.has_field(&field.name) {
            differences.push(format!("{} is not in the view", field.name));
        }
    }
    if differences.is_empty() && stored.field_names().ne(planned.field_names()) {
        differences.push("the columns are in a different order".to_string());
    }
    if !differences.is_empty() {
        invalid_operation_err!(
            "Cannot refresh materialized view {name}: its query no longer produces the view's columns ({}). The view keeps its rows. Create a view under a new name to change the columns",
            differences.join("; ")
        );
    }
    Ok(())
}

/// DROP MATERIALIZED VIEW [IF EXISTS] <name>, ...
pub(crate) fn drop(sess: &Session, names: &[Identifier], if_exists: bool) -> SQLPlannerResult<()> {
    for name in names {
        match sess.locate_table(name) {
            Err(CatalogError::ObjectNotFound { .. }) if if_exists => continue,
            Err(e) => return Err(e.into()),
            Ok(_) => {}
        }
        // A plain table under this name is an error, with or without IF EXISTS.
        let Found { location, .. } = find(sess, name)?;
        location.catalog.drop_table(&location.ident)?;
    }
    Ok(())
}
