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
    statement::{CreateMaterializedView, MaterializedViewQuery, MaterializedViewSettings},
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
    fn new(
        sess: &Session,
        query: &MaterializedViewQuery,
        settings: &MaterializedViewSettings,
    ) -> SQLPlannerResult<Self> {
        Ok(Self {
            format: FORMAT,
            query: query.text.clone(),
            catalog: sess.current_catalog_alias(),
            namespace: sess.current_namespace()?.unwrap_or_default(),
            auto_refresh_enabled: settings.auto_refresh_enabled.unwrap_or(false),
            auto_refresh_interval_seconds: settings.auto_refresh_interval_seconds,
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

/// CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<options>)] AS <query>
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
    let definition = Definition::new(sess, &statement.query, &statement.settings)?;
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
    let query = plan_query(sess, name, &definition)?;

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

/// Plans a view's stored query as a refresh runs it, reading each source's current version.
fn plan_query(
    sess: &Session,
    name: &Identifier,
    definition: &Definition,
) -> SQLPlannerResult<MaterializedViewQuery> {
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
    SQLPlanner::new(&scope).plan_materialized_view_query(&definition.query)
}

/// ALTER MATERIALIZED VIEW <name> SET <option> = <value>, ...
///
/// Changes settings only. The rows, and everything else in the definition, stay as they are.
pub(crate) fn alter(
    sess: &Session,
    name: &Identifier,
    settings: &MaterializedViewSettings,
) -> SQLPlannerResult<()> {
    let Found { table, .. } = find(sess, name)?;
    // Read the version before the properties: the write is refused if the
    // table has moved on from it, so a refresh committed in between is kept.
    let version = table.version()?;
    let mut properties = table.properties()?;
    let unreadable = || {
        PlannerError::invalid_operation(format!(
            "Materialized view {name} has an unreadable definition"
        ))
    };
    // Edit the stored JSON itself, so fields this build does not know are kept.
    let mut definition: serde_json::Value = properties
        .get(MATERIALIZED_VIEW_DEFINITION)
        .and_then(|json| serde_json::from_str(json).ok())
        .ok_or_else(unreadable)?;
    let fields = definition.as_object_mut().ok_or_else(unreadable)?;
    if let Some(enabled) = settings.auto_refresh_enabled {
        fields.insert("auto_refresh_enabled".to_string(), enabled.into());
    }
    if let Some(seconds) = settings.auto_refresh_interval_seconds {
        fields.insert("auto_refresh_interval_seconds".to_string(), seconds.into());
    }
    properties.insert(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.to_string(),
    );
    table.set_properties(properties, version)?;
    Ok(())
}

/// What `refresh_all` did with one view.
pub(crate) enum RefreshOutcome {
    Refreshed,
    /// Not refreshed, with the reason.
    Skipped(String),
    /// The refresh, or the check before it, failed with this error. The view keeps its rows.
    Failed(String),
}

pub(crate) struct RefreshResult {
    /// The view's alias-qualified name.
    pub name: String,
    pub outcome: RefreshOutcome,
    /// How long the check and the refresh took.
    pub seconds: f64,
}

/// Refreshes the materialized views of the current catalog, a view after the views it reads.
///
/// With `due_only`, a view is refreshed only if auto refresh is enabled for
/// it, its interval has passed since its last refresh, and a source has
/// changed since then. One view's failure does not stop the others.
pub(crate) fn refresh_all(sess: &Session, due_only: bool) -> SQLPlannerResult<Vec<RefreshResult>> {
    let (Some(alias), Some(catalog)) = (sess.current_catalog_alias(), sess.current_catalog()?)
    else {
        invalid_operation_err!(
            "No catalog is currently set. Use 'USE <catalog>' to set a catalog."
        );
    };

    // Each entry costs one read of a table's properties.
    let mut results = vec![];
    let mut pending = vec![];
    for ident in catalog.list_tables(None)? {
        let name = ident.qualify([alias.clone()]);
        let table = catalog.get_table(&ident)?;
        match Definition::load(&name, &table) {
            Ok(Some(definition)) => pending.push((name, definition.sources)),
            Ok(None) => {}
            Err(e) => results.push(RefreshResult {
                name: name.to_string(),
                outcome: RefreshOutcome::Failed(e.to_string()),
                seconds: 0.0,
            }),
        }
    }

    // A view waits for the views it reads. Sources carry the same
    // alias-qualified names, so a view read through another alias is not
    // recognized here and may be refreshed in either order.
    while !pending.is_empty() {
        let waiting = |sources: &BTreeMap<String, Option<String>>| {
            pending
                .iter()
                .any(|(other, _)| sources.contains_key(&other.to_string()))
        };
        let next = pending
            .iter()
            .position(|(name, sources)| {
                let mut others = sources.clone();
                others.remove(&name.to_string());
                !waiting(&others)
            })
            // Views cannot read each other in a cycle; take them in order if they somehow do.
            .unwrap_or(0);
        let (name, _) = pending.remove(next);
        let started = std::time::Instant::now();
        let outcome = match refresh_one(sess, &name, due_only) {
            Ok(outcome) => outcome,
            Err(e) => RefreshOutcome::Failed(e.to_string()),
        };
        results.push(RefreshResult {
            name: name.to_string(),
            outcome,
            seconds: started.elapsed().as_secs_f64(),
        });
    }
    Ok(results)
}

fn refresh_one(
    sess: &Session,
    name: &Identifier,
    due_only: bool,
) -> SQLPlannerResult<RefreshOutcome> {
    if due_only {
        // Read the definition now, after the views this one reads were refreshed.
        let Found { definition, .. } = find(sess, name)?;
        if let Some(reason) = not_due(sess, name, &definition)? {
            return Ok(RefreshOutcome::Skipped(reason));
        }
    }
    refresh(sess, name, false)?;
    Ok(RefreshOutcome::Refreshed)
}

/// Why a scheduled refresh should leave the view alone now, if it should.
fn not_due(
    sess: &Session,
    name: &Identifier,
    definition: &Definition,
) -> SQLPlannerResult<Option<String>> {
    if !definition.auto_refresh_enabled {
        return Ok(Some("auto refresh is disabled".to_string()));
    }
    let interval = definition.auto_refresh_interval_seconds.unwrap_or(0);
    let Ok(refreshed_at) = chrono::DateTime::parse_from_rfc3339(&definition.refreshed_at) else {
        invalid_operation_err!(
            "Materialized view {name} has an unreadable refresh time: {}",
            definition.refreshed_at
        );
    };
    let due_at = refreshed_at + chrono::TimeDelta::seconds(interval.min(i64::MAX as u64) as i64);
    if chrono::Utc::now() < due_at {
        return Ok(Some(format!(
            "refreshed at {}; the {interval} second interval ends at {}",
            definition.refreshed_at,
            due_at
                .with_timezone(&chrono::Utc)
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        )));
    }
    // A source without a version, such as a memory table, may have changed.
    let current = plan_query(sess, name, definition)?.sources;
    if current == definition.sources && current.values().all(Option::is_some) {
        return Ok(Some(
            "no source has changed since the last refresh".to_string(),
        ));
    }
    Ok(None)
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
