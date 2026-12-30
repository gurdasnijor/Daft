//! Materialized views: catalog tables whose rows are the result of a stored query.
//!
//! The definition is one JSON value kept with the table, under the property
//! [`MATERIALIZED_VIEW_DEFINITION`]. Rows change only through a refresh, which
//! publishes the result and its new definition in one commit.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use daft_catalog::{Identifier, MATERIALIZED_VIEW_DEFINITION, TableRef, error::CatalogError};
use daft_core::prelude::Schema;
use daft_logical_plan::{LogicalPlan, LogicalPlanRef};
use daft_session::{Session, TableLocation};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::{
    SQLPlanner,
    error::{PlannerError, SQLPlannerResult},
    invalid_operation_err,
    statement::{CreateMaterializedView, MaterializedViewQuery, MaterializedViewSettings},
};

/// Old readers must refuse incremental definitions instead of rebuilding them.
const FORMAT: u64 = 1;
const INCREMENTAL_FORMAT: u64 = 2;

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
    /// When the view last advanced, in UTC.
    pub refreshed_at: String,
    /// Each catalog table the query read, with its version at the last refresh.
    pub sources: BTreeMap<String, Option<String>>,
    /// Changes whenever the rows are replaced: on create and on every rebuild.
    /// A reader that follows the view's changes must start over when it changes.
    pub generation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incremental_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_snapshot: Option<String>,
}

impl Definition {
    fn new(
        sess: &Session,
        query: &MaterializedViewQuery,
        settings: &MaterializedViewSettings,
    ) -> SQLPlannerResult<Self> {
        Ok(Self {
            format: FORMAT,
            incremental_key: None,
            source_snapshot: None,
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
            Some(FORMAT | INCREMENTAL_FORMAT) => {}
            Some(format) => invalid_operation_err!(
                "Materialized view {name} uses definition format {format}; this version of Daft reads up to {INCREMENTAL_FORMAT}"
            ),
            None => return Err(invalid("it has no format number".to_string())),
        }
        let definition: Self = serde_json::from_value(value).map_err(|e| invalid(e.to_string()))?;
        let incremental = definition.format == INCREMENTAL_FORMAT;
        if incremental != definition.incremental_key.is_some()
            || incremental != definition.source_snapshot.is_some()
        {
            return Err(invalid("inconsistent incremental view definition".into()));
        }
        Ok(Some(definition))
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
    let mut query = statement.query;
    let mut definition = Definition::new(sess, &query, &statement.settings)?;
    if let Some(key) = statement.settings.incremental_key {
        definition.format = INCREMENTAL_FORMAT;
        definition.incremental_key = Some(key);
        bind_incremental_source(&catalog, &mut query, &mut definition, None)?;
    }
    let properties = IndexMap::from([(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.to_json(),
    )]);
    // The catalog evaluates the query before it publishes the table.
    catalog.create_table_as(&ident, query.plan.into(), properties)?;
    Ok(())
}

/// REFRESH MATERIALIZED VIEW <name> [FULL]
pub(crate) fn refresh(sess: &Session, name: &Identifier, full: bool) -> SQLPlannerResult<()> {
    refresh_one(sess, name, find(sess, name)?, full, false)?;
    Ok(())
}

/// The REFRESH statements a script runs one after another, with nothing between them.
///
/// Views that do not read each other refresh at the same time. A view that
/// reads another view of the group waits for it, whichever statement came
/// first. Every view is resolved before any refresh starts.
pub(crate) fn refresh_consecutive(
    sess: &Session,
    statements: Vec<(Identifier, bool)>,
) -> SQLPlannerResult<()> {
    let mut pending = IndexMap::new();
    for (name, full) in statements {
        let mut found = find(sess, &name)?;
        if pending.contains_key(&found.location.qualified_name()) {
            // The same view again. Finish the earlier statements and read it anew.
            refresh_in_order(sess, std::mem::take(&mut pending))?;
            found = find(sess, &name)?;
        }
        pending.insert(found.location.qualified_name(), (name, found, full));
    }
    refresh_in_order(sess, pending)
}

fn refresh_in_order(
    sess: &Session,
    mut pending: IndexMap<String, (Identifier, Found, bool)>,
) -> SQLPlannerResult<()> {
    while !pending.is_empty() {
        let mut ready = ready_views(&pending, |(_, found, _)| &found.definition);
        if ready.is_empty() {
            // A cycle, which dropping and recreating a source can form. Keep the statements' order.
            ready.extend(pending.keys().next().cloned());
        }
        let together = ready
            .iter()
            .filter_map(|name| pending.shift_remove(name))
            .collect();
        // Every refresh of the group finishes before the script stops on a failure.
        for outcome in run_together(together, |(name, found, full)| {
            refresh_one(sess, &name, found, full, false)
        }) {
            outcome?;
        }
    }
    Ok(())
}

/// The pending views that read no other pending view.
fn ready_views<T>(
    pending: &IndexMap<String, T>,
    definition: impl Fn(&T) -> &Definition,
) -> Vec<String> {
    pending
        .iter()
        .filter(|(_, view)| {
            !definition(view)
                .sources
                .keys()
                .any(|source| pending.contains_key(source))
        })
        .map(|(name, _)| name.clone())
        .collect()
}

/// Runs `run` on each item, at the same time when there is more than one.
fn run_together<T: Send, R: Send>(items: Vec<T>, run: impl Fn(T) -> R + Sync) -> Vec<R> {
    if items.len() < 2 {
        return items.into_iter().map(run).collect();
    }
    let run = &run;
    let together = move || {
        std::thread::scope(|scope| {
            let running: Vec<_> = items
                .into_iter()
                .map(|item| scope.spawn(move || run(item)))
                .collect();
            running
                .into_iter()
                .map(|refresh| {
                    refresh
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect::<Vec<R>>()
        })
    };
    // A refresh calls Python, so this thread lets go of the interpreter while it waits.
    #[cfg(feature = "python")]
    let results = pyo3::Python::attach(|py| py.detach(together));
    #[cfg(not(feature = "python"))]
    let results = together();
    results
}

/// Resolve the inputs after upstream views have finished and use the same
/// query plan for the due check and execution.
fn refresh_one(
    sess: &Session,
    name: &Identifier,
    found: Found,
    full: bool,
    due_only: bool,
) -> SQLPlannerResult<RefreshOutcome> {
    let Found {
        table,
        definition,
        location,
    } = found;
    if due_only && let Some(reason) = not_due(name, &definition)? {
        return Ok(RefreshOutcome::Skipped(reason));
    }
    let mut query = plan_query(sess, name, &definition)?;
    let unchanged =
        query.sources == definition.sources && query.sources.values().all(Option::is_some);
    if due_only && unchanged && definition.incremental_key.is_none() {
        return Ok(RefreshOutcome::Skipped(
            "no source has changed since the last refresh".into(),
        ));
    }
    check_schema(name, table.schema()?.as_ref(), query.plan.schema().as_ref())?;

    if definition.incremental_key.is_some() {
        let mut next = definition.rebuilt(&query);
        if !full {
            next.generation.clone_from(&definition.generation);
        }
        bind_incremental_source(
            &location.catalog,
            &mut query,
            &mut next,
            (!full).then_some(&definition),
        )?;
        // Validate the source transaction UUID even when the version is unchanged.
        if !full && unchanged {
            return Ok(RefreshOutcome::Skipped(
                "no source has changed since the last refresh".into(),
            ));
        }
        table.publish_incremental(
            query.plan.into(),
            &definition.to_json(),
            &next.to_json(),
            full,
        )?;
        return Ok(RefreshOutcome::Refreshed);
    }
    // Keep whatever else the table stores, and replace the definition with the rows.
    let mut properties = table.properties()?;
    properties.insert(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.rebuilt(&query).to_json(),
    );
    table.replace(query.plan.into(), properties)?;
    Ok(RefreshOutcome::Refreshed)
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

/// Only unary row transformations can run on a subset of the source.
fn with_scan(plan: &LogicalPlan, scan: &LogicalPlanRef) -> SQLPlannerResult<LogicalPlanRef> {
    match plan {
        LogicalPlan::Source(_) => {
            if plan.schema() != scan.schema() {
                invalid_operation_err!("Incremental source schema changed while planning");
            }
            Ok(scan.clone())
        }
        LogicalPlan::Project(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::UDFProject(_)
        | LogicalPlan::Explode(_)
        | LogicalPlan::Unpivot(_)
        | LogicalPlan::IntoBatches(_) => {
            let input = with_scan(plan.children()[0], scan)?;
            Ok(Arc::new(plan.with_new_children(&[input])))
        }
        _ => invalid_operation_err!(
            "Incremental MATERIALIZED VIEW requires a map-only query, found {}",
            plan.name()
        ),
    }
}

fn bind_incremental_source(
    catalog: &daft_catalog::CatalogRef,
    query: &mut MaterializedViewQuery,
    next: &mut Definition,
    previous: Option<&Definition>,
) -> SQLPlannerResult<()> {
    let [source] = query.locations.as_slice() else {
        invalid_operation_err!("Incremental MATERIALIZED VIEW requires one catalog source");
    };
    if !Arc::ptr_eq(catalog, &source.catalog) {
        invalid_operation_err!("Incremental source and view must share a catalog");
    }
    let name = source.qualified_name();
    let version = query
        .sources
        .get(&name)
        .and_then(Option::as_deref)
        .ok_or_else(|| {
            PlannerError::invalid_operation("Incremental refresh needs a versioned source")
        })?;
    let prior = if let Some(old) = previous {
        let Some(Some(start)) = old.sources.get(&name) else {
            invalid_operation_err!(
                "Incremental source changed. Use REFRESH MATERIALIZED VIEW ... FULL"
            );
        };
        Some((
            start.as_str(),
            old.source_snapshot.as_deref().unwrap_or_default(),
        ))
    } else {
        None
    };
    let key = next
        .incremental_key
        .as_deref()
        .expect("incremental key checked by caller");
    let table = source.catalog.get_table(&source.ident)?;
    let (scan, snapshot) = table.incremental_scan(key, &next.generation, version, prior)?;
    next.source_snapshot = Some(snapshot);
    query.plan = with_scan(&query.plan, &scan.build())?;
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

    let mut results = vec![];
    let mut pending = IndexMap::new();
    let mut unavailable = BTreeSet::new();
    for ident in catalog.list_tables(None)? {
        let name = ident.qualify([alias.clone()]);
        let definition = catalog
            .get_table(&ident)
            .map_err(PlannerError::from)
            .and_then(|table| {
                Ok(Definition::load(&name, &table)?.map(|definition| Found {
                    table,
                    definition,
                    location: TableLocation {
                        alias: alias.clone(),
                        catalog: catalog.clone(),
                        ident,
                    },
                }))
            });
        match definition {
            Ok(Some(found)) => {
                pending.insert(name.to_string(), (name, found));
            }
            Ok(None) => {}
            Err(e) => {
                unavailable.insert(name.to_string());
                results.push(RefreshResult {
                    name: name.to_string(),
                    outcome: RefreshOutcome::Failed(e.to_string()),
                    seconds: 0.0,
                });
            }
        }
    }

    // Sources are qualified with the catalog alias used at creation.
    // Keep independent views moving even if one dependency cannot be read.
    while !pending.is_empty() {
        let ready = ready_views(&pending, |(_, found)| &found.definition);
        if ready.is_empty() {
            // Dropping and recreating a source under the same name can form a cycle.
            results.extend(pending.into_keys().map(|name| RefreshResult {
                name,
                outcome: RefreshOutcome::Failed(
                    "Blocked by a materialized view dependency cycle".into(),
                ),
                seconds: 0.0,
            }));
            break;
        }
        // Views that read no pending view do not read each other, so they refresh together.
        let mut together = vec![];
        for name in ready {
            let Some((ident, found)) = pending.shift_remove(&name) else {
                continue;
            };
            let blocked = found
                .definition
                .sources
                .keys()
                .find(|source| unavailable.contains(*source));
            if let Some(source) = blocked {
                results.push(RefreshResult {
                    outcome: RefreshOutcome::Skipped(format!(
                        "Dependency {source} failed or was blocked"
                    )),
                    name: name.clone(),
                    seconds: 0.0,
                });
                unavailable.insert(name);
            } else {
                together.push((name, ident, found));
            }
        }
        let refreshed = run_together(together, |(name, ident, found)| {
            let started = std::time::Instant::now();
            let outcome = refresh_one(sess, &ident, found, false, due_only)
                .unwrap_or_else(|e| RefreshOutcome::Failed(e.to_string()));
            RefreshResult {
                name,
                outcome,
                seconds: started.elapsed().as_secs_f64(),
            }
        });
        for result in refreshed {
            if matches!(result.outcome, RefreshOutcome::Failed(_)) {
                unavailable.insert(result.name.clone());
            }
            results.push(result);
        }
    }
    Ok(results)
}

fn not_due(name: &Identifier, definition: &Definition) -> SQLPlannerResult<Option<String>> {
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
    let due_at = i64::try_from(interval)
        .ok()
        .and_then(chrono::TimeDelta::try_seconds)
        .and_then(|duration| refreshed_at.checked_add_signed(duration))
        .ok_or_else(|| {
            PlannerError::invalid_operation("Refresh interval exceeds the supported date range")
        })?;
    if chrono::Utc::now() < due_at {
        return Ok(Some(format!(
            "refreshed at {}; the {interval} second interval ends at {}",
            definition.refreshed_at,
            due_at
                .with_timezone(&chrono::Utc)
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        )));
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
