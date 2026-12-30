use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::SystemTime,
};

use common_error::{DaftError, DaftResult};
use common_metrics::{NodeID, QueryID, QueryPlan, Stats};
use common_runtime::{RuntimeRef, get_io_runtime};
use daft_dashboard::engine::{BATCH_HEADER, EngineEvent, ExecEmitStatsArgs, OperatorEvent};
use dashmap::DashMap;
use reqwest::Client;
use tokio::{sync::mpsc, task::JoinHandle};
use uuid::Uuid;

use crate::subscribers::{
    Event, QueryMetadata, QueryResult, Subscriber,
    events::{
        InMemoryScanSource, PhysicalScanSource, TaskEndEvent, TaskScheduledEvent, TaskSource,
        TaskStatsUpdateEvent, TaskSubmitEvent,
    },
};

// `daft-dashboard` does not (and shouldn't) depend on `daft-context`, so these
// `From` impls live here. The orphan rule permits them because the trait's
// input type (`TaskSource` etc.) is local to this crate.

impl From<&PhysicalScanSource> for daft_dashboard::engine::PhysicalScanSourceArgs {
    fn from(p: &PhysicalScanSource) -> Self {
        Self {
            source_id: p.source_id,
            scan_tasks: p.scan_tasks,
            paths: p.paths.clone(),
            storage_bytes: p.storage_bytes.map(|b| b as u64),
            estimated_memory_bytes: p.estimated_memory_bytes.map(|b| b as u64),
        }
    }
}

impl From<&InMemoryScanSource> for daft_dashboard::engine::InMemoryScanSourceArgs {
    fn from(m: &InMemoryScanSource) -> Self {
        Self {
            source_id: m.source_id,
            partitions: m.partitions as u64,
            total_bytes: m.total_bytes.map(|b| b as u64),
        }
    }
}

impl From<&TaskSource> for daft_dashboard::engine::TaskSourceArgs {
    fn from(source: &TaskSource) -> Self {
        match source {
            TaskSource::PhysicalScan(p) => Self::PhysicalScan(p.into()),
            TaskSource::InMemoryScan(m) => Self::InMemoryScan(m.into()),
        }
    }
}

const DASHBOARD_EVENT_LIMIT: usize = 512;
// Leave room for query/plan/execution transitions even under a task flood.
const LIFECYCLE_RESERVE: usize = 16;
const MAX_PROGRESS_ITEMS: usize = 512;
const MAX_BATCH_EVENTS: usize = 32;
const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024; // Axum's default JSON limit.
const DASHBOARD_SHUTDOWN_TIMEOUT_MS: u64 = 3000;

/// Get the number of seconds from the current time since the UNIX epoch
fn secs_from_epoch() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

type DashboardEvent = (QueryID, EngineEvent);

fn is_lifecycle(event: &EngineEvent) -> bool {
    matches!(
        event,
        EngineEvent::Start(_)
            | EngineEvent::PlanStart(_)
            | EngineEvent::PlanEnd(_)
            | EngineEvent::ExecStart(_)
            | EngineEvent::ExecEnd(_)
            | EngineEvent::End(_)
    )
}

#[derive(Default)]
struct Pending(VecDeque<DashboardEvent>);

impl Pending {
    fn push(&mut self, id: QueryID, mut event: EngineEvent) -> bool {
        // Only combine adjacent updates. A different query, execution, task
        // or lifecycle transition is a barrier. Keep snapshots in order:
        // the receiver replaces each node's stats for this source.
        if let Some((prev_id, EngineEvent::Progress(batch))) = self.0.back_mut()
            && *prev_id == id
            && let EngineEvent::Progress(next) = &mut event
            && batch.source_id == next.source_id
            && batch.stats.len()
                + batch.operator_events.len()
                + next.stats.len()
                + next.operator_events.len()
                <= MAX_PROGRESS_ITEMS
        {
            batch.stats.append(&mut next.stats);
            batch.operator_events.append(&mut next.operator_events);
            return true;
        }

        let limit = if is_lifecycle(&event) {
            DASHBOARD_EVENT_LIMIT
        } else {
            DASHBOARD_EVENT_LIMIT - LIFECYCLE_RESERVE
        };
        if self.0.len() >= limit {
            return false;
        }
        self.0.push_back((id, event));
        true
    }
}

// The original routes are also used for the first request and for a
// single update too large to wrap in a batch.
fn individual_request(
    client: &Client,
    url: &str,
    (id, event): &DashboardEvent,
) -> reqwest::RequestBuilder {
    let post = |path: &str| client.post(format!("{url}/engine/query/{id}/{path}"));
    match event {
        EngineEvent::Start(args) => post("start").json(args),
        EngineEvent::Heartbeat(args) => post("heartbeat").json(args),
        EngineEvent::PlanStart(args) => post("plan_start").json(args),
        EngineEvent::PlanEnd(args) => post("plan_end").json(args),
        EngineEvent::ExecStart(args) => post("exec/start").json(args),
        EngineEvent::Progress(args) => post("exec/emit_stats").json(args),
        EngineEvent::ExecEnd(args) => post("exec/end").json(args),
        EngineEvent::End(args) => post("end").json(args),
        EngineEvent::TaskSubmit(args) => post("task/submit").json(args),
        EngineEvent::TaskScheduled(args) => post("task/schedule").json(args),
        EngineEvent::TaskEnd(args) => post("task/end").json(args),
        EngineEvent::TaskStats(args) => post("tasks/stats").json(args),
    }
}

// Split a large batch before sending. Retrying an ambiguous failure could
// reapply a non-idempotent lifecycle transition.
fn next_request(
    client: &Client,
    url: &str,
    events: &[DashboardEvent],
) -> (reqwest::RequestBuilder, usize) {
    let mut n = events.len();
    while n > 1 {
        if let Ok(body) = serde_json::to_vec(&events[..n])
            && body.len() <= MAX_BATCH_BYTES
        {
            let req = client
                .post(format!("{url}/engine/batch"))
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
            return (req, n);
        }
        n /= 2;
    }
    (individual_request(client, url, &events[0]), 1)
}

pub struct DashboardSubscriber {
    runtime: RuntimeRef,
    execution_ids: DashMap<QueryID, String>,
    worker_id: Option<String>,

    pending: Arc<Mutex<Pending>>,
    dashboard_tx: Option<mpsc::Sender<()>>,
    dashboard_worker: Option<JoinHandle<()>>,
    dropped_events: AtomicU64,
}

impl std::fmt::Debug for DashboardSubscriber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DashboardSubscriber")
            .field("runtime", &self.runtime.runtime)
            .field("execution_ids", &self.execution_ids)
            .field("worker_id", &self.worker_id)
            .field("dashboard_tx", &self.dashboard_tx.is_some())
            .field("dashboard_worker", &self.dashboard_worker.is_some())
            .field(
                "dropped_events",
                &self
                    .dropped_events
                    .load(std::sync::atomic::Ordering::Relaxed),
            )
            .finish()
    }
}

impl DashboardSubscriber {
    pub fn try_new() -> DaftResult<Option<Self>> {
        let Ok(url) = std::env::var("DAFT_DASHBOARD_URL") else {
            return Ok(None);
        };

        const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));

        let client = if url.contains("localhost") || url.contains("127.0.0.1") {
            Client::builder()
                // if it's a localhost uri we can skip ssl verification
                .danger_accept_invalid_certs(true)
                .danger_accept_invalid_hostnames(true)
                .connect_timeout(std::time::Duration::from_secs(3))
                .timeout(std::time::Duration::from_secs(5))
                .user_agent(USER_AGENT)
                .build()
                .map_err(|e| DaftError::External(Box::new(e)))?
        } else {
            // TODO: Auth handling?
            Client::builder()
                .connect_timeout(std::time::Duration::from_secs(3))
                .timeout(std::time::Duration::from_secs(5))
                .user_agent(USER_AGENT)
                .build()
                .map_err(|e| DaftError::External(Box::new(e)))?
        };

        let runtime = get_io_runtime(false);

        // The channel only wakes the consumer. A full channel means it is
        // already scheduled. No lock is held during serialization or I/O.
        let pending = Arc::new(Mutex::new(Pending::default()));
        let (dashboard_tx, dashboard_rx) = mpsc::channel(1);
        let dashboard_worker = runtime.runtime.handle().spawn(Self::dashboard_worker_loop(
            url,
            client,
            pending.clone(),
            dashboard_rx,
        ));

        let worker_id = if std::env::var("DAFT_FLOTILLA_WORKER").is_ok() {
            Some(format!("worker-{}", Uuid::new_v4()))
        } else {
            None
        };

        Ok(Some(Self {
            pending,
            runtime,
            execution_ids: DashMap::new(),
            worker_id,
            dashboard_tx: Some(dashboard_tx),
            dashboard_worker: Some(dashboard_worker),
            dropped_events: AtomicU64::new(0),
        }))
    }

    /// Returns true if this process is a flotilla worker.
    /// Workers should not emit most lifecycle events (they race with the driver).
    fn is_worker(&self) -> bool {
        self.worker_id.is_some()
    }

    fn try_enqueue(&self, id: QueryID, event: EngineEvent) {
        let Some(tx) = &self.dashboard_tx else {
            return;
        };
        let lifecycle = is_lifecycle(&event);
        let queued = self.pending.lock().unwrap().push(id.clone(), event);
        if !queued {
            let dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
            if lifecycle {
                log::warn!(
                    "Dashboard queue full: dropped lifecycle event for {id} ({dropped} updates dropped)"
                );
            } else if dropped == 1 || dropped.is_multiple_of(100) {
                log::warn!("Dashboard queue full: dropped {dropped} updates");
            }
        } else if let Err(mpsc::error::TrySendError::Closed(())) = tx.try_send(()) {
            log::error!("Dashboard worker exited before delivery");
        }
    }

    async fn dashboard_worker_loop(
        url: String,
        client: Client,
        pending: Arc<Mutex<Pending>>,
        mut rx: mpsc::Receiver<()>,
    ) {
        let mut supports_batch = false;
        let mut warned = false;
        while rx.recv().await.is_some() {
            loop {
                let events = {
                    let mut pending = pending.lock().unwrap();
                    let limit = if supports_batch { MAX_BATCH_EVENTS } else { 1 };
                    let n = pending.0.len().min(limit);
                    pending.0.drain(..n).collect::<Vec<_>>()
                };
                if events.is_empty() {
                    break;
                }
                let mut remaining = events.as_slice();
                while let Some(first) = remaining.first() {
                    let (request, n) = next_request(&client, &url, remaining);
                    match request
                        .send()
                        .await
                        .and_then(reqwest::Response::error_for_status)
                    {
                        Ok(response) => {
                            if response
                                .headers()
                                .get(BATCH_HEADER)
                                .is_some_and(|v| v == "1")
                            {
                                supports_batch = true;
                            } else if !supports_batch
                                && !warned
                                && matches!(&first.1, EngineEvent::Progress(batch) if !batch.operator_events.is_empty())
                            {
                                log::warn!(
                                    "Older dashboard: stats and query status are sent, but missing operator timings can leave operators looking pending. Use the matching dashboard version for timings."
                                );
                                warned = true;
                            }
                        }
                        Err(e) => {
                            let ids = remaining[..n]
                                .iter()
                                .map(|(id, _)| id.as_ref())
                                .collect::<Vec<_>>();
                            log::error!(
                                "Dashboard request failed for {ids:?}: {}",
                                e.without_url()
                            );
                        }
                    }
                    remaining = &remaining[n..];
                }
            }
        }
    }

    // ---- event handlers ----

    fn on_query_start(&self, query_id: QueryID, metadata: Arc<QueryMetadata>) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.try_enqueue(
            query_id,
            EngineEvent::Start(daft_dashboard::engine::StartQueryArgs {
                start_sec: secs_from_epoch(),
                unoptimized_plan: metadata.unoptimized_plan.clone(),
                runner: Some(metadata.runner.clone()),
                ray_dashboard_url: metadata.ray_dashboard_url.clone(),
                entrypoint: metadata.entrypoint.clone(),
                python_version: metadata.python_version.clone(),
                daft_version: metadata.daft_version.clone(),
                ray_version: metadata.ray_version.clone(),
            }),
        );
        Ok(())
    }

    fn on_query_heartbeat(&self, query_id: QueryID) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.try_enqueue(
            query_id,
            EngineEvent::Heartbeat(daft_dashboard::engine::QueryHeartbeatArgs {
                timestamp_sec: secs_from_epoch(),
            }),
        );
        Ok(())
    }

    fn on_query_end(&self, query_id: QueryID, end_result: QueryResult) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.try_enqueue(
            query_id,
            EngineEvent::End(daft_dashboard::engine::FinalizeArgs {
                end_sec: secs_from_epoch(),
                end_state: end_result.end_state,
                error_message: end_result.error_message,
            }),
        );
        Ok(())
    }

    fn on_optimization_start(&self, query_id: QueryID) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.try_enqueue(
            query_id,
            EngineEvent::PlanStart(daft_dashboard::engine::PlanStartArgs {
                plan_start_sec: secs_from_epoch(),
            }),
        );
        Ok(())
    }

    fn on_optimization_end(&self, query_id: QueryID, optimized_plan: QueryPlan) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.try_enqueue(
            query_id,
            EngineEvent::PlanEnd(daft_dashboard::engine::PlanEndArgs {
                plan_end_sec: secs_from_epoch(),
                optimized_plan,
            }),
        );
        Ok(())
    }

    fn on_exec_start_with_id(
        &self,
        query_id: QueryID,
        execution_id: &str,
        physical_plan: QueryPlan,
    ) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.execution_ids
            .insert(query_id.clone(), execution_id.to_string());

        self.try_enqueue(
            query_id,
            EngineEvent::ExecStart(daft_dashboard::engine::ExecStartArgs {
                exec_start_sec: secs_from_epoch(),
                physical_plan,
            }),
        );
        Ok(())
    }

    fn on_exec_start(&self, query_id: QueryID, physical_plan: QueryPlan) -> DaftResult<()> {
        self.on_exec_start_with_id(query_id.clone(), &query_id, physical_plan)
    }

    fn on_exec_end_with_id(&self, query_id: QueryID, _execution_id: &str) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.execution_ids.remove(&query_id);

        self.try_enqueue(
            query_id,
            EngineEvent::ExecEnd(daft_dashboard::engine::ExecEndArgs {
                exec_end_sec: secs_from_epoch(),
            }),
        );
        Ok(())
    }

    fn on_exec_end(&self, query_id: QueryID) -> DaftResult<()> {
        self.on_exec_end_with_id(query_id, "unknown")
    }

    fn enqueue_progress(
        &self,
        query_id: &QueryID,
        operator_events: Vec<OperatorEvent>,
        stats: &[(NodeID, Stats)],
    ) {
        if self.is_worker() {
            return;
        }
        let source_id = self
            .execution_ids
            .get(query_id)
            .map(|id| id.clone())
            .unwrap_or_else(|| "unknown".to_string());
        let stats = stats
            .iter()
            .map(|(node_id, snapshot)| {
                (
                    *node_id,
                    snapshot
                        .iter()
                        .map(|(name, stat)| (name.to_string(), stat.clone()))
                        .collect(),
                )
            })
            .collect();
        self.try_enqueue(
            query_id.clone(),
            EngineEvent::Progress(ExecEmitStatsArgs {
                source_id,
                stats,
                operator_events,
            }),
        );
    }

    fn on_task_stats_update(&self, event: &TaskStatsUpdateEvent) -> DaftResult<()> {
        if event.tasks.is_empty() {
            return Ok(());
        }
        let query_id = event.header.query_id.clone();
        self.try_enqueue(
            query_id,
            EngineEvent::TaskStats(daft_dashboard::engine::TasksStatsUpdateArgs {
                timestamp_sec: event.header.timestamp_epoch_secs,
                tasks: event
                    .tasks
                    .iter()
                    .map(|t| daft_dashboard::engine::TaskStatsEntry {
                        task_id: t.task_id,
                        totals: daft_dashboard::engine::TaskTotals {
                            cpu_us: t.cpu_us,
                            rows_in: t.rows_in,
                            rows_out: t.rows_out,
                            bytes_in: t.bytes_in,
                            bytes_out: t.bytes_out,
                        },
                    })
                    .collect(),
            }),
        );
        Ok(())
    }

    fn on_task_submit(&self, event: &TaskSubmitEvent) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        let query_id = event.header.query_id.clone();
        let task = &event.task;
        let sources = event.sources.iter().map(Into::into).collect::<Vec<_>>();
        self.try_enqueue(
            query_id,
            EngineEvent::TaskSubmit(daft_dashboard::engine::TaskSubmitArgs {
                submit_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                name: task.name.as_deref().map(str::to_string),
                sources,
            }),
        );
        Ok(())
    }

    fn on_task_scheduled(&self, event: &TaskScheduledEvent) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        let query_id = event.header.query_id.clone();
        let task = &event.task;
        self.try_enqueue(
            query_id,
            EngineEvent::TaskScheduled(daft_dashboard::engine::TaskScheduledArgs {
                scheduled_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                worker_id: event.worker_id.as_deref().map(str::to_string),
            }),
        );
        Ok(())
    }

    fn on_task_end(&self, event: &TaskEndEvent) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        let query_id = event.header.query_id.clone();
        let task = &event.task;

        // Aggregate per-snapshot scalars across the task's local plan nodes.
        // `is_task_root` / `is_task_leaf` filtering (and the source-leaf
        // `rows.out` / `bytes.read` fallback) lives in
        // `common_metrics::task_io::TaskExternalIo` so this site and the
        // mid-flight aggregator in `daft-local-execution` stay in lockstep.
        let mut io = common_metrics::task_io::TaskExternalIo::default();
        for (node_info, snapshot) in &event.stats {
            io.accumulate(node_info, snapshot);
        }
        let totals = daft_dashboard::engine::TaskTotals {
            cpu_us: io.cpu_us,
            rows_in: io.rows_in,
            rows_out: io.rows_out,
            bytes_in: io.bytes_in,
            bytes_out: io.bytes_out,
        };

        let outcome = match &event.outcome {
            crate::subscribers::events::TaskOutcome::Success => {
                daft_dashboard::engine::TaskOutcomeArgs::Success
            }
            crate::subscribers::events::TaskOutcome::Failed { message } => {
                daft_dashboard::engine::TaskOutcomeArgs::Failed {
                    message: message.clone(),
                }
            }
            crate::subscribers::events::TaskOutcome::Cancelled => {
                daft_dashboard::engine::TaskOutcomeArgs::Cancelled
            }
        };

        self.try_enqueue(
            query_id,
            EngineEvent::TaskEnd(daft_dashboard::engine::TaskEndArgs {
                end_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                worker_id: event.worker_id.as_deref().map(str::to_string),
                outcome,
                totals,
            }),
        );
        Ok(())
    }
}

impl Drop for DashboardSubscriber {
    fn drop(&mut self) {
        // Close channel so worker drains buffered events and exits.
        let _ = self.dashboard_tx.take();

        // Wait up to timeout for clean drain; then force abort.
        if let Some(mut worker) = self.dashboard_worker.take() {
            let shutdown = self.runtime.block_within_async_context(async move {
                match tokio::time::timeout(
                    std::time::Duration::from_millis(DASHBOARD_SHUTDOWN_TIMEOUT_MS),
                    &mut worker,
                )
                .await {
                    Ok(Ok(())) => {},
                    Ok(Err(e)) => log::warn!("Dashboard worker failed: {e}"),
                    Err(_) => {
                        log::warn!("Dashboard worker did not drain in time, aborting. Query completion or stats may be missing");
                        worker.abort();
                    }
                }
            });

            if let Err(e) = shutdown {
                log::warn!("Dashboard worker shutdown encountered an error: {e}");
            }
        }
    }
}

impl Subscriber for DashboardSubscriber {
    fn on_event(&self, event: Event) -> DaftResult<()> {
        match event {
            Event::QueryStart(e) => {
                self.on_query_start(e.header.query_id, e.metadata)?;
            }
            Event::QueryHeartbeat(e) => {
                self.on_query_heartbeat(e.header.query_id)?;
            }
            Event::QueryEnd(e) => {
                self.on_query_end(e.header.query_id, e.result)?;
            }
            Event::OptimizationStart(e) => {
                self.on_optimization_start(e.header.query_id)?;
            }
            Event::OptimizationComplete(e) => {
                self.on_optimization_end(e.header.query_id, e.optimized_plan)?;
            }
            Event::ExecStart(e) => {
                self.on_exec_start(e.header.query_id, e.physical_plan)?;
            }
            Event::ExecEnd(e) => {
                self.on_exec_end(e.header.query_id)?;
            }
            Event::OperatorStart(e) => {
                self.enqueue_progress(
                    &e.header.query_id,
                    vec![OperatorEvent::Start(
                        e.operator.node_id,
                        e.header.timestamp_epoch_secs,
                    )],
                    &[],
                );
            }
            Event::OperatorEnd(e) => {
                self.enqueue_progress(
                    &e.header.query_id,
                    vec![OperatorEvent::End(
                        e.operator.node_id,
                        e.header.timestamp_epoch_secs,
                    )],
                    &[],
                );
            }
            Event::Stats(e) => {
                for stats in e.stats.chunks(MAX_PROGRESS_ITEMS) {
                    self.enqueue_progress(&e.header.query_id, vec![], stats);
                }
            }
            Event::TaskStatsUpdate(e) => {
                self.on_task_stats_update(&e)?;
            }
            Event::ProcessStats(_e) => {}
            Event::TaskSubmit(e) => {
                self.on_task_submit(&e)?;
            }
            Event::TaskScheduled(e) => {
                self.on_task_scheduled(&e)?;
            }
            // Worker-side TaskStart not yet wired to the dashboard; the
            // driver's TaskScheduled stands in as the "running" signal until
            // worker-side wiring lands.
            Event::TaskStart(_) => {}
            Event::TaskEnd(e) => {
                self.on_task_end(&e)?;
            }
        }
        Ok(())
    }
}
