use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::SystemTime,
};

use common_error::{DaftError, DaftResult};
use common_metrics::{QueryID, QueryPlan};
use common_runtime::{RuntimeRef, get_io_runtime};
use daft_dashboard::engine::{ExecEmitStatsArgs, OPERATOR_EVENTS_HEADER, OperatorEvent};
use dashmap::DashMap;
use reqwest::Client;
use tokio::{sync::mpsc, task::JoinHandle};
use uuid::Uuid;

use crate::subscribers::{
    Event, QueryMetadata, QueryResult, Subscriber,
    events::{
        InMemoryScanSource, PhysicalScanSource, StatsEvent, TaskEndEvent, TaskScheduledEvent,
        TaskSource, TaskStatsUpdateEvent, TaskSubmitEvent,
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
const MAX_BATCH_ITEMS: usize = 512;
const DASHBOARD_SHUTDOWN_TIMEOUT_MS: u64 = 3000;

/// Get the number of seconds from the current time since the UNIX epoch
fn secs_from_epoch() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

#[derive(Debug)]
enum Payload {
    Json(Vec<u8>),
    Progress(ExecEmitStatsArgs),
}

#[derive(Debug)]
struct DashboardEvent {
    path: String,
    context: &'static str,
    body: Payload,
}

impl DashboardEvent {
    fn is_lifecycle(&self) -> bool {
        matches!(
            self.context,
            "query_start"
                | "optimization_start"
                | "optimization_end"
                | "exec_start"
                | "exec_end"
                | "query_end"
        )
    }
}

#[derive(Default)]
struct Pending(VecDeque<DashboardEvent>);

impl Pending {
    fn push(&mut self, mut event: DashboardEvent) -> Result<(), DashboardEvent> {
        // Only combine adjacent updates. A different query, execution, task
        // or lifecycle transition is a barrier. Keep snapshots in order:
        // the receiver replaces each node's stats for this source.
        if let Some(prev) = self.0.back_mut()
            && prev.path == event.path
            && let (Payload::Progress(batch), Payload::Progress(next)) =
                (&mut prev.body, &mut event.body)
            && batch.source_id == next.source_id
            && batch.stats.len()
                + batch.operator_events.len()
                + next.stats.len()
                + next.operator_events.len()
                <= MAX_BATCH_ITEMS
        {
            batch.stats.append(&mut next.stats);
            batch.operator_events.append(&mut next.operator_events);
            return Ok(());
        }

        let limit = if event.is_lifecycle() {
            DASHBOARD_EVENT_LIMIT
        } else {
            DASHBOARD_EVENT_LIMIT - LIFECYCLE_RESERVE
        };
        if self.0.len() >= limit {
            return Err(event);
        }
        self.0.push_back(event);
        Ok(())
    }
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

    fn try_enqueue(&self, event: DashboardEvent) {
        let Some(tx) = &self.dashboard_tx else {
            return;
        };

        let result = self.pending.lock().unwrap().push(event);
        if let Err(event) = result {
            let dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
            if event.is_lifecycle() || dropped == 1 || dropped.is_multiple_of(100) {
                log::warn!(
                    "Dashboard queue full: dropped {} ({dropped} requests dropped)",
                    event.path
                );
            }
        } else if let Err(mpsc::error::TrySendError::Closed(())) = tx.try_send(()) {
            log::error!("Dashboard worker exited before delivery");
        }
    }

    fn enqueue_json<T: serde::Serialize>(&self, path: String, context: &'static str, payload: &T) {
        match serde_json::to_vec(payload) {
            Ok(body) => self.try_enqueue(DashboardEvent {
                path,
                context,
                body: Payload::Json(body),
            }),
            Err(e) => log::error!("Failed to serialize dashboard payload for {context}: {e}"),
        }
    }

    async fn dashboard_worker_loop(
        url: String,
        client: Client,
        pending: Arc<Mutex<Pending>>,
        mut rx: mpsc::Receiver<()>,
    ) {
        let mut warned = false;
        while rx.recv().await.is_some() {
            loop {
                let event = pending.lock().unwrap().0.pop_front();
                let Some(event) = event else { break };
                let mut req = client.post(format!("{}/{}", url, event.path));
                let mut has_timings = false;
                req = match event.body {
                    Payload::Json(body) => req
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(body),
                    Payload::Progress(batch) => {
                        has_timings = !batch.operator_events.is_empty();
                        req.json(&batch)
                    }
                };
                match req
                    .send()
                    .await
                    .and_then(reqwest::Response::error_for_status)
                {
                    Ok(response) => {
                        if has_timings
                            && !warned
                            && !response.headers().contains_key(OPERATOR_EVENTS_HEADER)
                        {
                            log::warn!(
                                "Dashboard did not acknowledge batched operator timings. Stats and query status are still sent, but operators may appear pending on older dashboards."
                            );
                            warned = true;
                        }
                    }
                    Err(e) => log::error!("Failed to notify {}: {}", event.path, e.without_url()),
                }
            }
        }
    }

    // ---- event handlers ----

    fn on_query_start(&self, query_id: QueryID, metadata: Arc<QueryMetadata>) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.enqueue_json(
            format!("engine/query/{}/start", query_id),
            "query_start",
            &daft_dashboard::engine::StartQueryArgs {
                start_sec: secs_from_epoch(),
                unoptimized_plan: metadata.unoptimized_plan.clone(),
                runner: Some(metadata.runner.clone()),
                ray_dashboard_url: metadata.ray_dashboard_url.clone(),
                entrypoint: metadata.entrypoint.clone(),
                python_version: metadata.python_version.clone(),
                daft_version: metadata.daft_version.clone(),
                ray_version: metadata.ray_version.clone(),
            },
        );
        Ok(())
    }

    fn on_query_heartbeat(&self, query_id: QueryID) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.enqueue_json(
            format!("engine/query/{}/heartbeat", query_id),
            "query_heartbeat",
            &daft_dashboard::engine::QueryHeartbeatArgs {
                timestamp_sec: secs_from_epoch(),
            },
        );
        Ok(())
    }

    fn on_query_end(&self, query_id: QueryID, end_result: QueryResult) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.enqueue_json(
            format!("engine/query/{}/end", query_id),
            "query_end",
            &daft_dashboard::engine::FinalizeArgs {
                end_sec: secs_from_epoch(),
                end_state: end_result.end_state,
                error_message: end_result.error_message,
            },
        );
        Ok(())
    }

    fn on_optimization_start(&self, query_id: QueryID) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.enqueue_json(
            format!("engine/query/{}/plan_start", query_id),
            "optimization_start",
            &daft_dashboard::engine::PlanStartArgs {
                plan_start_sec: secs_from_epoch(),
            },
        );
        Ok(())
    }

    fn on_optimization_end(&self, query_id: QueryID, optimized_plan: QueryPlan) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        self.enqueue_json(
            format!("engine/query/{}/plan_end", query_id),
            "optimization_end",
            &daft_dashboard::engine::PlanEndArgs {
                plan_end_sec: secs_from_epoch(),
                optimized_plan,
            },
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

        self.enqueue_json(
            format!("engine/query/{}/exec/start", query_id),
            "exec_start",
            &daft_dashboard::engine::ExecStartArgs {
                exec_start_sec: secs_from_epoch(),
                physical_plan,
            },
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

        self.enqueue_json(
            format!("engine/query/{}/exec/end", query_id),
            "exec_end",
            &daft_dashboard::engine::ExecEndArgs {
                exec_end_sec: secs_from_epoch(),
            },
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
        stats: Option<&StatsEvent>,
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
            .into_iter()
            .flat_map(|event| event.stats.iter())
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
        self.try_enqueue(DashboardEvent {
            path: format!("engine/query/{query_id}/exec/emit_stats"),
            context: "exec_emit_stats",
            body: Payload::Progress(ExecEmitStatsArgs {
                source_id,
                stats,
                operator_events,
            }),
        });
    }

    fn on_task_stats_update(&self, event: &TaskStatsUpdateEvent) -> DaftResult<()> {
        if event.tasks.is_empty() {
            return Ok(());
        }
        let query_id = event.header.query_id.clone();
        self.enqueue_json(
            format!("engine/query/{}/tasks/stats", query_id),
            "tasks_stats_update",
            &daft_dashboard::engine::TasksStatsUpdateArgs {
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
            },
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
        self.enqueue_json(
            format!("engine/query/{}/task/submit", query_id),
            "task_submit",
            &daft_dashboard::engine::TaskSubmitArgs {
                submit_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                name: task.name.as_deref().map(str::to_string),
                sources,
            },
        );
        Ok(())
    }

    fn on_task_scheduled(&self, event: &TaskScheduledEvent) -> DaftResult<()> {
        if self.is_worker() {
            return Ok(());
        }

        let query_id = event.header.query_id.clone();
        let task = &event.task;
        self.enqueue_json(
            format!("engine/query/{}/task/schedule", query_id),
            "task_schedule",
            &daft_dashboard::engine::TaskScheduledArgs {
                scheduled_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                worker_id: event.worker_id.as_deref().map(str::to_string),
            },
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

        self.enqueue_json(
            format!("engine/query/{}/task/end", query_id),
            "task_end",
            &daft_dashboard::engine::TaskEndArgs {
                end_sec: event.header.timestamp_epoch_secs,
                task_id: task.id,
                last_node_id: task.last_node_id as usize,
                node_ids: task.node_ids.iter().map(|n| *n as usize).collect(),
                plan_fingerprint: task.plan_fingerprint,
                worker_id: event.worker_id.as_deref().map(str::to_string),
                outcome,
                totals,
            },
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
                if tokio::time::timeout(
                    std::time::Duration::from_millis(DASHBOARD_SHUTDOWN_TIMEOUT_MS),
                    &mut worker,
                )
                .await
                .is_err()
                {
                    log::warn!("Dashboard worker did not drain in time, aborting. Query completion or stats may be missing");
                    worker.abort();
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
                    None,
                );
            }
            Event::OperatorEnd(e) => {
                self.enqueue_progress(
                    &e.header.query_id,
                    vec![OperatorEvent::End(
                        e.operator.node_id,
                        e.header.timestamp_epoch_secs,
                    )],
                    None,
                );
            }
            Event::Stats(e) => {
                self.enqueue_progress(&e.header.query_id, vec![], Some(&e));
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
