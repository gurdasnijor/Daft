//! One Function pool with bounded concurrency. The PyO3 task and worker
//! wrappers only need a Python submit_task method; no Ray runtime is involved.
use std::{collections::HashMap, sync::Mutex};

use common_error::{DaftError, DaftResult};
use daft_logical_plan::{JoinStrategy, JoinType, LogicalPlan, SourceInfo};
use pyo3::{exceptions::PyValueError, prelude::*};

use super::ray::{RaySwordfishWorker, RayTaskResultHandle};
use crate::scheduling::{
    scheduler::WorkerSnapshot,
    task::{SwordfishTask, TaskContext, TaskResourceRequest},
    worker::{Worker, WorkerId, WorkerManager},
};

pub(super) fn validate(plan: &LogicalPlan) -> PyResult<()> {
    match plan {
        LogicalPlan::Source(s)
            if matches!(s.source_info.as_ref(), SourceInfo::Physical(_))
                && s.checkpoint.is_none() => {}
        LogicalPlan::Project(_) | LogicalPlan::Filter(_) | LogicalPlan::Sink(_) => {}
        LogicalPlan::UDFProject(udf) if !udf.is_actor_pool_udf() => {}
        // The optimizer already turned CheckpointConfig into a key filter plus
        // a staging operator. Only this generated join is supported.
        LogicalPlan::StageCheckpointKeys(stage) => {
            if let LogicalPlan::Join(join) = stage.input.as_ref()
                && join.join_type == JoinType::Anti
                && join.join_strategy == Some(JoinStrategy::KeyFiltering)
            {
                validate(&join.left)?;
                return validate(&join.right);
            }
            return Err(PyValueError::new_err("Expected a checkpoint key filter"));
        }
        _ => {
            return Err(PyValueError::new_err(format!(
                "Modal CPU runner does not support {} in this plan; use independent file scans, projections and filters",
                plan.name()
            )));
        }
    }
    for child in plan.children() {
        validate(child)?;
    }
    Ok(())
}

pub(super) struct ModalWorkerManager(Mutex<RaySwordfishWorker>);

impl ModalWorkerManager {
    pub(super) fn new(handle: Py<PyAny>, slots: u32) -> PyResult<Self> {
        if slots == 0 {
            return Err(PyValueError::new_err("max_concurrency must be positive"));
        }
        let worker = RaySwordfishWorker::new(
            "modal".into(),
            handle,
            f64::from(slots),
            0.,
            0,
            String::new(),
        );
        Ok(Self(Mutex::new(worker)))
    }
}

impl WorkerManager for ModalWorkerManager {
    type Worker = RaySwordfishWorker;

    fn worker_snapshots(&self) -> DaftResult<Vec<WorkerSnapshot>> {
        Ok(vec![WorkerSnapshot::from(&*self.0.lock().unwrap())])
    }

    fn submit_tasks_to_workers(
        &self,
        mut tasks: HashMap<WorkerId, Vec<SwordfishTask>>,
    ) -> DaftResult<Vec<RayTaskResultHandle>> {
        Python::attach(|py| {
            let mut worker = self.0.lock().unwrap();
            let batch = tasks.remove(worker.id()).unwrap_or_default();
            if !tasks.is_empty() {
                return Err(DaftError::InternalError("Unknown Modal worker pool".into()));
            }
            worker.submit_tasks(batch, py)
        })
    }

    fn mark_task_finished(&self, context: TaskContext, _: WorkerId) {
        self.0.lock().unwrap().mark_task_finished(&context);
    }

    // A container disappearing does not remove the Function pool.
    fn mark_worker_died(&self, _: WorkerId) {}

    fn try_autoscale(&self, requests: Vec<TaskResourceRequest>) -> DaftResult<()> {
        let capacity = self.0.lock().unwrap().total_num_cpus();
        if requests
            .iter()
            .any(|r| r.num_gpus() > 0. || r.num_cpus() > capacity)
        {
            return Err(DaftError::ValueError(
                "Task exceeds the Modal CPU pool capacity".into(),
            ));
        }
        Ok(())
    }

    // Modal controls container lifetime. The calling program owns the App.
    fn shutdown(&self) -> DaftResult<()> {
        Ok(())
    }
}
