//! Materialized views: catalog tables whose rows are the result of a stored query.
//!
//! The definition is one JSON value kept with the table, under the property
//! [`MATERIALIZED_VIEW_DEFINITION`]. Rows change only through a refresh, which
//! publishes the result and its new definition in one commit.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use daft_catalog::{Identifier, MATERIALIZED_VIEW_DEFINITION, TableRef, error::CatalogError};
use daft_core::prelude::Schema;
use daft_dsl::{Column, Expr, ExprRef, ResolvedColumn};
use daft_logical_plan::{JoinOptions, JoinType, LogicalPlan, LogicalPlanBuilder, LogicalPlanRef};
use daft_session::{Session, TableLocation};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::{
    SQLPlanner,
    error::{PlannerError, SQLPlannerResult},
    invalid_operation_err,
    statement::{CreateMaterializedView, MaterializedViewQuery, MaterializedViewSettings},
    view_graph::{ViewGraph, without_interpreter},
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
    // Definitions written without scheduling settings remain manual until explicitly enabled.
    #[serde(default)]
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
    /// What identifies the one source at its recorded version, when the next
    /// refresh can ask that source for the rows added since.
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

    /// Keep the stored JSON for the incremental commit check. Re-serializing would
    /// add defaults that were absent when the view was written.
    pub(crate) fn load(
        name: &Identifier,
        table: &TableRef,
    ) -> SQLPlannerResult<Option<(Self, String)>> {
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
            || (!incremental && definition.source_snapshot.is_some())
        {
            return Err(invalid("inconsistent incremental view definition".into()));
        }
        Ok(Some((definition, json)))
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
    stored: String,
}

/// Tables a refresh has already loaded, by alias-qualified name.
///
/// A catalog table keeps what it loaded, so asking one of these for its
/// version or schema costs no further round trip to storage.
type Loaded = HashMap<String, TableRef>;

/// Resolves `name` as tables are resolved, and requires a materialized view there.
fn find(sess: &Session, name: &Identifier) -> SQLPlannerResult<Found> {
    let (table, location) = sess.locate_table(name)?;
    let definition = match &location {
        Some(_) => Definition::load(name, &table)?,
        // A temporary table or session view is never a materialized view.
        None => None,
    };
    match (location, definition) {
        (Some(location), Some((definition, stored))) => Ok(Found {
            table,
            location,
            definition,
            stored,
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
        if !query.plan.schema().has_field(&key) {
            invalid_operation_err!(
                "incremental_key '{key}' must be a column of the materialized view"
            );
        }
        definition.format = INCREMENTAL_FORMAT;
        definition.incremental_key = Some(key.clone());
        bind_keyed(&catalog, &mut query, &mut definition, &key)?;
    }
    let properties = IndexMap::from([(
        MATERIALIZED_VIEW_DEFINITION.to_string(),
        definition.to_json(),
    )]);
    // The catalog evaluates the query before it publishes the table.
    catalog.create_table_as(&ident, query.plan.into(), properties)?;
    Ok(())
}

/// Binds a keyed view's query to its source as a new view reads it, and
/// refuses a query that leaves a refresh no way to tell which rows to add.
fn bind_keyed(
    catalog: &daft_catalog::CatalogRef,
    query: &mut MaterializedViewQuery,
    definition: &mut Definition,
    key: &str,
) -> SQLPlannerResult<()> {
    let reads = bind_incremental_source(catalog, query, definition, None, &Loaded::new())?;
    // Without a table that reports the rows added to it, every refresh has
    // to leave out the keys the view holds where they enter the query.
    if let Reads::All { why } = reads
        && at_key_table(&query.plan, key, &|table, _| Ok(table.clone()))?.is_none()
    {
        invalid_operation_err!(
            "Incremental MATERIALIZED VIEW cannot tell which rows a refresh has to add. {why}. Select incremental_key '{key}' from a table unchanged, so that a refresh can leave out the keys the view holds"
        );
    }
    Ok(())
}

/// A view to refresh, and whether to rebuild it.
struct Request {
    name: Identifier,
    found: Found,
    full: bool,
}

/// REFRESH MATERIALIZED VIEW <name> [FULL], for the views a script names before
/// its next statement of another kind.
///
/// The views are refreshed as one set: see [`refresh_set`]. A view named twice
/// is refreshed once, in full if either statement asks for it. Every view is
/// resolved before any refresh starts, and every refresh has finished before
/// the first failure is returned.
pub(crate) fn refresh(sess: &Session, statements: Vec<(Identifier, bool)>) -> SQLPlannerResult<()> {
    let mut views = IndexMap::new();
    for (name, full) in statements {
        let found = find(sess, &name)?;
        views
            .entry(found.location.qualified_name())
            .and_modify(|request: &mut Request| request.full |= full)
            .or_insert(Request { name, found, full });
    }
    let results = refresh_set(sess, views, false, &BTreeSet::new(), &Loaded::new());
    let failure = results
        .into_iter()
        .find_map(|(_, outcome, _)| outcome.err());
    failure.map_or(Ok(()), Err)
}

/// Refreshes a set of views, keyed by qualified name: each as soon as the
/// views of the set it reads have finished, and views that do not read each
/// other at the same time.
///
/// A view is skipped when a view it reads failed or was skipped for that
/// reason, or is in `unreadable`. Views of the set that read each other in a
/// cycle fail without being evaluated, and so do the views that read them.
/// Each view comes back with its outcome and the seconds it took, in the
/// order the views finished. `loaded` holds tables the caller already opened.
fn refresh_set(
    sess: &Session,
    views: IndexMap<String, Request>,
    due_only: bool,
    unreadable: &BTreeSet<String>,
    loaded: &Loaded,
) -> Vec<(String, SQLPlannerResult<RefreshOutcome>, f64)> {
    let graph = ViewGraph::new(&views, |request| &request.found.definition.sources);
    let outcomes = graph.run(
        views,
        |_, Request { name, found, full }, failed_source| {
            let started = std::time::Instant::now();
            let dependency = failed_source.map(str::to_string).or_else(|| {
                let mut sources = found.definition.sources.keys();
                sources.find(|source| unreadable.contains(*source)).cloned()
            });
            // A view is not refreshed over one that failed, or was skipped for that reason.
            let (outcome, blocks) = match dependency {
                Some(source) => {
                    let reason = format!("Dependency {source} failed or was blocked");
                    (Ok(RefreshOutcome::Skipped(reason)), true)
                }
                None => {
                    let outcome = refresh_one(sess, &name, found, full, due_only, loaded);
                    let failed = outcome.is_err();
                    (outcome, failed)
                }
            };
            (outcome, started.elapsed().as_secs_f64(), blocks)
        },
        |(_, _, blocks)| *blocks,
    );
    outcomes
        .into_iter()
        .map(|(name, outcome)| {
            // Dropping and recreating a source under the same name can form a cycle.
            let (outcome, seconds, _) = outcome.unwrap_or_else(|_| {
                let cycle = "Blocked by a materialized view dependency cycle";
                (Err(PlannerError::invalid_operation(cycle)), 0.0, true)
            });
            (name, outcome, seconds)
        })
        .collect()
}

/// Resolve the inputs after upstream views have finished and use the same
/// query plan for the due check and execution.
fn refresh_one(
    sess: &Session,
    name: &Identifier,
    found: Found,
    full: bool,
    due_only: bool,
    loaded: &Loaded,
) -> SQLPlannerResult<RefreshOutcome> {
    let Found {
        table,
        definition,
        location,
        stored,
    } = found;
    if due_only && let Some(reason) = not_due(name, &definition)? {
        return Ok(RefreshOutcome::Skipped(reason));
    }
    // Planning the query alone would find and open the sources one after
    // another. A refresh that adds nothing when no source has moved compares
    // their versions first and plans only on a change.
    let held = hold_sources(sess, loaded, &definition);
    let skips_unchanged = due_only || (definition.incremental_key.is_some() && !full);
    if skips_unchanged && sources_unchanged(&held, &definition)? {
        return Ok(RefreshOutcome::Skipped(
            "no source has changed since the last refresh".into(),
        ));
    }
    // The query reads the sources this refresh already holds.
    let mut query = plan_query(sess, name, &definition, &held)?;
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
        let reads = bind_incremental_source(
            &location.catalog,
            &mut query,
            &mut next,
            (!full).then_some((&definition, name.name())),
            &held,
        )?;
        // A source dropped and created again can be back at the same version.
        if !full && unchanged && next.source_snapshot == definition.source_snapshot {
            return Ok(RefreshOutcome::Skipped(
                "no source has changed since the last refresh".into(),
            ));
        }
        let plan = match reads {
            Reads::All { why } if !full => {
                let key = next.incremental_key.as_deref().expect("checked above");
                let held_keys = table.to_logical_plan()?;
                let leave_out = |source: &LogicalPlanRef, column: &str| {
                    without_keys(source, column, &held_keys, key)
                };
                let Some(plan) = at_key_table(&query.plan, key, &leave_out)? else {
                    invalid_operation_err!("{why}. Use REFRESH MATERIALIZED VIEW ... FULL");
                };
                plan
            }
            _ => query.plan,
        };
        table.publish_incremental(plan.into(), &stored, &next.to_json(), full)?;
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
    held: &Loaded,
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
    SQLPlanner::new(&scope).plan_materialized_view_query(&definition.query, held.clone())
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

/// ALTER MATERIALIZED VIEW <name> AS <query>
///
/// Stores `query` as the view's query and keeps its rows. Nothing is
/// evaluated. The caller declares that the rows the view holds are what
/// `query` returns for what the view has read of its sources, and nothing
/// checks that. Later refreshes run `query`.
///
/// `query` must return the view's columns, and a keyed view's query must pass
/// what CREATE asks of one. A source the view already read keeps its recorded
/// version, so a refresh goes on from there. A source new to the view has no
/// recorded version, so the next refresh reads it.
pub(crate) fn alter_query(
    sess: &Session,
    name: &Identifier,
    query: MaterializedViewQuery,
) -> SQLPlannerResult<()> {
    let Found {
        table,
        location,
        definition,
        ..
    } = find(sess, name)?;
    // Read the version before the properties, as `alter` does.
    let version = table.version()?;
    let mut properties = table.properties()?;
    if let Some(differences) =
        column_differences(table.schema()?.as_ref(), query.plan.schema().as_ref())
    {
        invalid_operation_err!(
            "Cannot alter materialized view {name}: the query does not produce the view's columns ({differences}). The view keeps its rows and its query. Create a view under a new name to change the columns"
        );
    }
    if let Some(key) = &definition.incremental_key {
        // On copies: an ALTER reads no rows and records no new place in a source.
        bind_keyed(
            &location.catalog,
            &mut query.clone(),
            &mut definition.clone(),
            key,
        )?;
    }
    let unreadable = || {
        PlannerError::invalid_operation(format!(
            "Materialized view {name} has an unreadable definition"
        ))
    };
    // Edit the stored JSON itself, so fields this build does not know are kept.
    let mut stored: serde_json::Value = properties
        .get(MATERIALIZED_VIEW_DEFINITION)
        .and_then(|json| serde_json::from_str(json).ok())
        .ok_or_else(unreadable)?;
    let fields = stored.as_object_mut().ok_or_else(unreadable)?;
    let recorded = fields
        .get("sources")
        .and_then(serde_json::Value::as_object)
        .cloned()
        .unwrap_or_default();
    let sources: serde_json::Map<String, serde_json::Value> = query
        .sources
        .keys()
        .map(|source| {
            let version = recorded.get(source).cloned();
            (source.clone(), version.unwrap_or(serde_json::Value::Null))
        })
        .collect();
    // The snapshot identifies the one source the view read, while it reads that source.
    if sources.len() != recorded.len() || sources.keys().any(|s| !recorded.contains_key(s)) {
        fields.remove("source_snapshot");
    }
    fields.insert("query".to_string(), query.text.into());
    // Unqualified names in the new query mean what they mean in this session.
    fields.insert("catalog".to_string(), sess.current_catalog_alias().into());
    fields.insert(
        "namespace".to_string(),
        sess.current_namespace()?.unwrap_or_default().into(),
    );
    fields.insert("sources".to_string(), sources.into());
    properties.insert(MATERIALIZED_VIEW_DEFINITION.to_string(), stored.to_string());
    table.set_properties(properties, version)?;
    Ok(())
}

/// Whether `plan` maps each row of one source to its own output rows, so it
/// can run on the rows added to that source alone.
///
/// A join computes each output row from the rows it matches and no others, so
/// an incremental view accepts it, and evaluates it over its sources in full.
/// Anything else that reads other rows is refused: the view computes a key's
/// row once, and such a value would change as rows arrive.
fn maps_rows_of_one_source(plan: &LogicalPlan) -> SQLPlannerResult<bool> {
    match plan {
        LogicalPlan::Source(_) => Ok(true),
        LogicalPlan::Project(project) if project.projection.iter().any(reads_other_rows) => {
            invalid_operation_err!(
                "Incremental MATERIALIZED VIEW requires a map-only query, found a window function, aggregate or subquery"
            )
        }
        LogicalPlan::Filter(filter) if reads_other_rows(&filter.predicate) => {
            invalid_operation_err!(
                "Incremental MATERIALIZED VIEW requires a map-only query, found a window function, aggregate or subquery"
            )
        }
        LogicalPlan::Project(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::UDFProject(_)
        | LogicalPlan::Explode(_)
        | LogicalPlan::Unpivot(_)
        | LogicalPlan::IntoBatches(_) => maps_rows_of_one_source(plan.children()[0]),
        LogicalPlan::Join(_) => {
            for input in plan.children() {
                maps_rows_of_one_source(input)?;
            }
            Ok(false)
        }
        _ => invalid_operation_err!(
            "Incremental MATERIALIZED VIEW requires a map-only query, found {}",
            plan.name()
        ),
    }
}

/// `plan`, reading `scan` in place of its one source.
fn with_scan(plan: &LogicalPlan, scan: &LogicalPlanRef) -> SQLPlannerResult<LogicalPlanRef> {
    if let LogicalPlan::Source(_) = plan {
        if plan.schema() != scan.schema() {
            invalid_operation_err!("Incremental source schema changed while planning");
        }
        return Ok(scan.clone());
    }
    let input = with_scan(plan.children()[0], scan)?;
    Ok(Arc::new(plan.with_new_children(&[input])))
}

/// Whether an expression's value depends on rows other than the one it is evaluated on.
/// A refresh sees only the new rows of the source, so such a value would be wrong.
fn reads_other_rows(expr: &ExprRef) -> bool {
    matches!(
        expr.as_ref(),
        Expr::Over(..)
            | Expr::WindowFunction(_)
            | Expr::Agg(_)
            | Expr::Subquery(_)
            | Expr::InSubquery(..)
            | Expr::Exists(_)
    ) || expr.children().iter().any(reads_other_rows)
}

/// Which rows of its sources an incremental refresh reads.
enum Reads {
    /// Only the rows one source reports as added since the last refresh.
    Added,
    /// Every row, because of `why`. The refresh leaves out the keys the view holds.
    All { why: String },
}

/// Chooses the rows an incremental refresh reads, and records in `next` where
/// its source stands.
///
/// A view that maps the rows of one table of its own catalog asks that table
/// for the rows added since `previous`, and `query` is left reading only those.
/// Otherwise `query` is left as it is, reading its sources in full.
fn bind_incremental_source(
    catalog: &daft_catalog::CatalogRef,
    query: &mut MaterializedViewQuery,
    next: &mut Definition,
    previous: Option<(&Definition, &str)>,
    loaded: &Loaded,
) -> SQLPlannerResult<Reads> {
    next.source_snapshot = None;
    let all = |why: &str| Ok(Reads::All { why: why.into() });
    let maps_one_source = maps_rows_of_one_source(&query.plan)?;
    let [source] = query.locations.as_slice() else {
        return all("Only a view over one table is told which rows were added to it");
    };
    if !maps_one_source {
        return all("A join is evaluated over its tables in full");
    }
    if !Arc::ptr_eq(catalog, &source.catalog) {
        return all("Only a table of the view's own catalog is asked for the rows added to it");
    }
    let name = source.qualified_name();
    let Some(version) = query.sources.get(&name).and_then(Option::as_deref) else {
        return all("The source has no versions to compare");
    };
    let prior = previous.and_then(|(old, _)| {
        let start = old.sources.get(&name)?.as_deref()?;
        Some((start, old.source_snapshot.as_deref()?))
    });
    let key = next
        .incremental_key
        .as_deref()
        .expect("incremental key checked by caller");
    let table = match loaded.get(&name) {
        Some(table) => table.clone(),
        None => source.catalog.get_table(&source.ident)?,
    };
    // Only prefilter committed keys if this key is a direct projection of a
    // source column. A computed key could exclude the wrong input rows.
    let source_key = std::cell::Cell::new(None);
    if prior.is_some() {
        at_key_table(&query.plan, key, &|source, column| {
            source_key.set(Some(column.to_string()));
            Ok(source.clone())
        })?;
    }
    let source_key = source_key.into_inner();
    let target = previous.and_then(|(_, name)| source_key.as_deref().map(|column| (name, column)));
    let (added, snapshot) =
        table.incremental_scan(key, &next.generation, version, prior, target)?;
    next.source_snapshot = Some(snapshot);
    match added {
        // Without a prior read the table returns every row, which is what a
        // new or rebuilt view evaluates and not what a refresh adds.
        Ok(_) if previous.is_some() && prior.is_none() => {
            all("The view did not record where it last read its source")
        }
        Ok(added) => {
            query.plan = with_scan(&query.plan, &added.build())?;
            Ok(Reads::Added)
        }
        Err(why) => Ok(Reads::All { why }),
    }
}

/// `plan` with `leave_out` applied to the table that `column` is read from.
///
/// `None` when no table holds the column as the query returns it: an
/// expression computes it, or an outer join can fill it with nulls. Rows enter
/// the query at that table, so leaving a key out there leaves out every row
/// the query would return for it, before any function is called. Daft's
/// checkpoints skip processed keys at the source in the same way.
fn at_key_table(
    plan: &LogicalPlanRef,
    column: &str,
    leave_out: &dyn Fn(&LogicalPlanRef, &str) -> SQLPlannerResult<LogicalPlanRef>,
) -> SQLPlannerResult<Option<LogicalPlanRef>> {
    // The input the column comes from, whether that is a join's right side, and its name there.
    let (input, right, column) = match plan.as_ref() {
        LogicalPlan::Source(_) => return leave_out(plan, column).map(Some),
        LogicalPlan::Project(project) => {
            let selected = project.projection.iter().find(|e| e.name() == column);
            let read = selected.map(|e| match e.as_ref() {
                Expr::Alias(read, _) => read.as_ref(),
                read => read,
            });
            let Some(Expr::Column(Column::Resolved(ResolvedColumn::Basic(read)))) = read else {
                return Ok(None);
            };
            (&project.input, false, read.to_string())
        }
        LogicalPlan::Filter(filter) => (&filter.input, false, column.to_string()),
        LogicalPlan::SubqueryAlias(alias) => (&alias.input, false, column.to_string()),
        LogicalPlan::IntoBatches(batches) => (&batches.input, false, column.to_string()),
        LogicalPlan::Join(join) => {
            // A column both sides have is the join's key. The side whose rows
            // the join keeps decides which rows come out.
            let on_left = join.left.schema().has_field(column);
            let on_right = join.right.schema().has_field(column);
            match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Semi | JoinType::Anti if on_left => {
                    (&join.left, false, column.to_string())
                }
                JoinType::Inner | JoinType::Right if on_right => {
                    (&join.right, true, column.to_string())
                }
                _ => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    let Some(replaced) = at_key_table(input, &column, leave_out)? else {
        return Ok(None);
    };
    let inputs = match plan.as_ref() {
        LogicalPlan::Join(join) if right => vec![join.left.clone(), replaced],
        LogicalPlan::Join(join) => vec![replaced, join.right.clone()],
        _ => vec![replaced],
    };
    Ok(Some(Arc::new(plan.with_new_children(&inputs))))
}

/// `source` without the rows whose `column` is among the `key` values of `held`.
fn without_keys(
    source: &LogicalPlanRef,
    column: &str,
    held: &LogicalPlanBuilder,
    key: &str,
) -> SQLPlannerResult<LogicalPlanRef> {
    let held = held.select(vec![daft_dsl::resolved_col(key).alias(column)])?;
    let left = LogicalPlanBuilder::from(source.clone()).join(
        held,
        None,
        vec![column.to_string()],
        JoinType::Anti,
        None,
        JoinOptions::default(),
    )?;
    Ok(left.build())
}

/// A view's sources as tables: those the caller already holds, and the rest looked up now.
///
/// Finding a table and opening it are each a round trip to the catalog's store,
/// so the sources are looked up and opened at the same time. What follows
/// compares their versions and plans the query over tables that are already open.
///
/// A source that cannot be found is left out, and planning the query reports it.
fn hold_sources(sess: &Session, loaded: &Loaded, definition: &Definition) -> Loaded {
    let hold = |source: &String| {
        let table = loaded.get(source).cloned().or_else(|| {
            // The name is the catalog's alias followed by the table's name in it.
            let name = Identifier::from_sql(source, false).ok()?;
            let catalog = sess.get_catalog(name.get(0)).ok()?;
            let table = name.has_qualifier().then(|| name.drop(1))?;
            catalog.get_table(&table).ok()
        })?;
        // Opens the table. A table that cannot be opened says so when its version is compared
        // or its rows are planned.
        let _ = table.version();
        Some((source.clone(), table))
    };
    let sources: Vec<&String> = definition.sources.keys().collect();
    // One source needs no other thread.
    if let [source] = sources.as_slice() {
        return hold(*source).into_iter().collect();
    }
    without_interpreter(|| {
        std::thread::scope(|scope| {
            let hold = &hold;
            let lookups: Vec<_> = sources
                .into_iter()
                .map(|source| scope.spawn(move || hold(source)))
                .collect();
            lookups
                .into_iter()
                .filter_map(|lookup| lookup.join().ok().flatten())
                .collect()
        })
    })
}

/// Whether every source of a view is loaded and still at the version the view last read.
///
/// False whenever that cannot be told from `loaded`, which leaves the decision
/// to planning the query. A view that recorded its source's snapshot compares
/// that too: a source dropped and created again can reach the same version
/// number.
fn sources_unchanged(loaded: &Loaded, definition: &Definition) -> SQLPlannerResult<bool> {
    if definition.sources.is_empty() {
        return Ok(false);
    }
    for (source, recorded) in &definition.sources {
        let (Some(table), Some(recorded)) = (loaded.get(source), recorded) else {
            return Ok(false);
        };
        if table.version()?.as_deref() != Some(recorded.as_str()) {
            return Ok(false);
        }
    }
    if definition.source_snapshot.is_some() {
        let mut sources = definition.sources.iter();
        let (Some((source, Some(version))), None) = (sources.next(), sources.next()) else {
            return Ok(false);
        };
        if loaded[source].snapshot(version)? != definition.source_snapshot {
            return Ok(false);
        }
    }
    Ok(true)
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
    let mut loaded = Loaded::new();
    for ident in catalog.list_tables(None)? {
        let name = ident.qualify([alias.clone()]);
        let definition = catalog
            .get_table(&ident)
            .map_err(PlannerError::from)
            .and_then(|table| {
                loaded.insert(name.to_string(), table.clone());
                Ok(
                    Definition::load(&name, &table)?.map(|(definition, stored)| Found {
                        table,
                        stored,
                        definition,
                        location: TableLocation {
                            alias: alias.clone(),
                            catalog: catalog.clone(),
                            ident,
                        },
                    }),
                )
            });
        match definition {
            Ok(Some(found)) => {
                let full = false;
                pending.insert(name.to_string(), Request { name, found, full });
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
    for (name, outcome, seconds) in refresh_set(sess, pending, due_only, &unavailable, &loaded) {
        results.push(RefreshResult {
            name,
            outcome: outcome.unwrap_or_else(|e| RefreshOutcome::Failed(e.to_string())),
            seconds,
        });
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
    if let Some(differences) = column_differences(stored, planned) {
        invalid_operation_err!(
            "Cannot refresh materialized view {name}: its query no longer produces the view's columns ({differences}). The view keeps its rows. Create a view under a new name to change the columns"
        );
    }
    Ok(())
}

/// How the columns a query returns differ from the columns a view has. `None` when they are the same.
fn column_differences(stored: &Schema, planned: &Schema) -> Option<String> {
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
    (!differences.is_empty()).then(|| differences.join("; "))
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
