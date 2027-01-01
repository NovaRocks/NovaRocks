// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Statement-local execution facts collected from the original attempt observers.

use super::execution_detail::{
    StatementDetailAttempt, StatementDetailMissingReason, StatementDetailOperators,
    StatementDetailPlan, StatementDetailStage, StatementDetailTask, StatementDetailWorker,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::protocol_facts::StageProgress;
use novarocks_coordination_types::{
    AttemptConvergenceClosure, AttemptNodeExecutionConvergence, CounterObservation,
};
use novarocks_execution_types::{
    FinalTaskInfo, TaskExecutionCounters, TaskFinalCounters, TaskIdentity, TaskState, TaskStatus,
};
use novarocks_execution_types::{QueryExecutionId, QueryId, StageId};
use novarocks_query_results::ResultPayloadBytes;
use novarocks_sql::compiler::PlanDisplay;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::Notify;

/// One member of the original frozen graph, in original exchange edge order.
pub struct StatementStagePlan {
    pub stage: StageId,
    /// The plan fragment this stage runs.
    pub fragment: u32,
    /// The public number of that fragment, which is 0 for the root.
    pub number: u32,
    /// In instance order: the position of a Task is its partition.
    pub tasks: Box<[TaskIdentity]>,
    pub upstream: Box<[StageId]>,
    pub table_scan: bool,
}

/// The stages of an execution whose statistics were not retained. A failure
/// can still name one of them.
#[derive(Clone, Debug)]
pub enum RefusedStages {
    /// In the order of their public numbers.
    Output(Box<[StageId]>),
    /// Work beside the output shows its native stage ids.
    Auxiliary,
}

impl RefusedStages {
    pub fn output(stages: &[StatementStagePlan]) -> Self {
        let mut order: Vec<_> = stages.iter().map(|row| (row.number, row.stage)).collect();
        order.sort_unstable();
        Self::Output(order.into_iter().map(|(_, stage)| stage).collect())
    }
}

/// Original create or retained membership decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementTaskAcceptance {
    Accepted,
    Rejected,
}

/// One task's facts from the original atomic publication.
pub struct StatementTaskObservation {
    pub identity: TaskIdentity,
    pub acceptance: Option<StatementTaskAcceptance>,
    pub status: Option<Arc<TaskStatus>>,
}

/// Immutable output copy from one point in the execution observation stream.
#[derive(Clone, Debug, Default)]
pub struct StatementExecutionSnapshot {
    pub scheduled: Option<bool>,
    pub nodes: Option<u64>,
    pub counters: TaskExecutionCounters,
    pub memory: StatementMemoryStatistics,
    pub output_stage: Option<StatementOutputStageGraph>,
}

impl StatementExecutionSnapshot {
    /// The caller has established that this submission did not create work.
    pub const fn no_work() -> Self {
        Self {
            scheduled: Some(false),
            nodes: Some(0),
            counters: TaskExecutionCounters::no_work(),
            memory: StatementMemoryStatistics::no_work(),
            output_stage: None,
        }
    }
}

/// Query memory observed from versioned Task resource facts.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StatementMemoryStatistics {
    pub user_reservation_bytes: Option<u64>,
    pub peak_user_reservation_bytes: Option<u64>,
    pub peak_task_user_memory_bytes: Option<u64>,
    pub cumulative_user_memory_byte_millis: Option<f64>,
    pub failed_cumulative_user_memory_byte_millis: Option<f64>,
}

impl StatementMemoryStatistics {
    pub const fn no_work() -> Self {
        Self {
            user_reservation_bytes: Some(0),
            peak_user_reservation_bytes: Some(0),
            peak_task_user_memory_bytes: Some(0),
            cumulative_user_memory_byte_millis: Some(0.0),
            failed_cumulative_user_memory_byte_millis: Some(0.0),
        }
    }
}

#[derive(Clone, Debug)]
pub struct StatementOutputStageGraph {
    pub root: usize,
    pub stages: Arc<[StatementStageSnapshot]>,
    _retention: Option<StatementObservationBacking>,
}

#[derive(Clone, Debug)]
pub struct StatementStageSnapshot {
    pub stage: StageId,
    /// The public stage number in decimal.
    pub stage_id: String,
    pub state: StatementStageState,
    pub done: bool,
    pub scheduled: bool,
    pub nodes: Option<u64>,
    pub failed_tasks: Option<u64>,
    pub counters: TaskExecutionCounters,
    pub upstream: Arc<[usize]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementStageState {
    Planned,
    Pending,
    Running,
    Finished,
    Canceled,
    Aborting,
    Aborted,
    Failed,
}

impl StatementStageState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "PLANNED",
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Finished => "FINISHED",
            Self::Canceled => "CANCELED",
            Self::Aborting => "ABORTING",
            Self::Aborted => "ABORTED",
            Self::Failed => "FAILED",
        }
    }

    const fn done(self) -> bool {
        matches!(
            self,
            Self::Finished | Self::Canceled | Self::Aborted | Self::Failed
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementExecutionError {
    RegistrationClosed,
    InvalidGraph,
    DuplicateAttempt(QueryExecutionId),
    DuplicateTask(TaskIdentity),
    UnknownAttempt(QueryExecutionId),
    UnknownTask(TaskIdentity),
    ConflictingStatus(TaskIdentity),
    ConflictingFinalTaskInfo(TaskIdentity),
    ConflictingFinalCounters(TaskIdentity),
    ConflictingCreate(TaskIdentity),
    ConflictingClosure(QueryExecutionId),
    RetentionCapacity,
}

impl std::fmt::Display for StatementExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RegistrationClosed => f.write_str("statement execution registration is closed"),
            Self::InvalidGraph => f.write_str("statement execution graph has invalid membership"),
            Self::DuplicateAttempt(attempt) => {
                write!(f, "attempt {attempt:?} is already registered")
            }
            Self::DuplicateTask(task) => write!(f, "task {task:?} occurs twice in the observation"),
            Self::UnknownAttempt(attempt) => write!(f, "attempt {attempt:?} is not registered"),
            Self::UnknownTask(task) => {
                write!(f, "task {task:?} is not a member of its registered attempt")
            }
            Self::ConflictingStatus(task) => write!(f, "conflicting status for task {task:?}"),
            Self::ConflictingFinalTaskInfo(task) => {
                write!(f, "conflicting final details for task {task:?}")
            }
            Self::ConflictingFinalCounters(task) => {
                write!(f, "conflicting final counters for task {task:?}")
            }
            Self::ConflictingCreate(task) => {
                write!(f, "conflicting create evidence for task {task:?}")
            }
            Self::RetentionCapacity => {
                f.write_str("statement execution retention capacity is unavailable")
            }
            Self::ConflictingClosure(attempt) => {
                write!(f, "conflicting observation closure for attempt {attempt:?}")
            }
        }
    }
}

impl std::error::Error for StatementExecutionError {}

/// Capability obtained from the original verified claim. It carries neither
/// the session nor permission to create, continue, or recover an attempt.
#[derive(Clone)]
pub struct StatementExecutionWriter(Arc<StatementExecutionInfo>);

impl std::fmt::Debug for StatementExecutionWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementExecutionWriter")
            .finish_non_exhaustive()
    }
}

use novarocks_coordination::diagnostics::profile::ProfileDiagnosticMissing;
use novarocks_coordination::split::observation::ScanObservation;
use novarocks_execution_types::OperationOutcome;

impl novarocks_coordination::diagnostics::TaskDetails for StatementExecutionWriter {
    fn wanted(&self) -> bool {
        self.0.state.lock().unwrap().accepts_optional_details()
    }

    fn observe(
        &self,
        task: TaskIdentity,
        result: &Result<Arc<FinalTaskInfo>, ProfileDiagnosticMissing>,
    ) {
        let written = match result {
            Ok(info) => self.observe_final_task_info(info.clone()),
            Err(missing) => self.observe_missing_task_info(task, detail_reason(*missing)),
        };
        if let Err(error) = written {
            tracing::error!(%task, %error, "Query details refused the final task info");
        }
    }
}

fn detail_reason(missing: ProfileDiagnosticMissing) -> StatementDetailMissingReason {
    match missing {
        ProfileDiagnosticMissing::Unavailable(OperationOutcome::Gone)
        | ProfileDiagnosticMissing::ReadFailed => StatementDetailMissingReason::Lost,
        ProfileDiagnosticMissing::Unavailable(OperationOutcome::ResourceExhausted) => {
            StatementDetailMissingReason::StorageUnavailable
        }
        _ => StatementDetailMissingReason::Unavailable,
    }
}

impl novarocks_coordination::runtime::ports::StatementObservation for StatementExecutionWriter {
    fn close_operator_details(&self, id: QueryExecutionId) {
        self.close_operator_details(id)
    }
    type Error = StatementExecutionError;
    async fn counter_observation_closed(&self, id: QueryExecutionId) {
        self.counter_observation_closed(id).await
    }
    fn close_unstarted_attempt(&self, id: QueryExecutionId) -> Result<(), Self::Error> {
        self.close_unstarted_attempt(id)
    }
    fn reject_create(&self, task: TaskIdentity) -> Result<(), Self::Error> {
        self.reject_create(task)
    }
    fn close_local_observation(&self, id: QueryExecutionId) -> Result<(), Self::Error> {
        self.close_local_observation(id)
    }
    fn close_attempt(
        &self,
        id: QueryExecutionId,
        closure: Arc<AttemptConvergenceClosure>,
    ) -> Result<(), Self::Error> {
        self.close_attempt(id, closure)
    }
}

impl StatementExecutionWriter {
    pub(super) fn new(info: Arc<StatementExecutionInfo>) -> Self {
        Self(info)
    }

    /// The accepted original graph supplies the exact stage set and plan root.
    /// The statement action marks the graph which produces its output. A
    /// replacement activation has its own execution identity and graph.
    pub fn register_retained_attempt(
        &self,
        root: TaskIdentity,
        stages: Vec<StatementStagePlan>,
        output: bool,
        deadline: Option<Instant>,
        retention: ResultPayloadBytes,
    ) -> Result<(), StatementExecutionError> {
        let bytes = Self::attempt_retention_bytes(
            stages.len(),
            stages
                .iter()
                .map(|stage| (stage.tasks.len(), stage.upstream.len())),
        )?;
        if retention.bytes() < bytes {
            return Err(StatementExecutionError::RetentionCapacity);
        }
        self.register_attempt_inner(root, stages, output, deadline, Some(retention))
    }

    /// Conservative owned allocation geometry for this graph. The original
    /// status publisher shares its already materialized TaskStatus values.
    /// Include the retained rows, their stage numbers, edge arrays and the
    /// terminal snapshot's independently retained presentation view.
    pub fn attempt_retention_bytes(
        stages: usize,
        membership: impl IntoIterator<Item = (usize, usize)>,
    ) -> Result<u64, StatementExecutionError> {
        use novarocks_scalar_types::owned_resources::{btree, layout::arc_layout};
        use std::alloc::Layout;
        let quote = || -> Option<usize> {
            let mut bytes = btree::node_layout::<QueryExecutionId, AttemptObservation>()
                .ok()?
                .size();
            bytes = bytes.checked_add(
                arc_layout(Layout::new::<Mutex<StatementDetailRetention>>())
                    .ok()?
                    .size(),
            )?;
            bytes = bytes.checked_add(Layout::array::<StageObservation>(stages).ok()?.size())?;
            bytes =
                bytes.checked_add(Layout::array::<StatementStageSnapshot>(stages).ok()?.size())?;
            // The snapshot's u32 stage number in decimal.
            bytes = bytes.checked_add(stages.checked_mul(10)?)?;
            for (tasks, upstream) in membership {
                let identity = Layout::array::<TaskObservation>(tasks).ok()?.size();
                let status = arc_layout(Layout::new::<TaskStatus>())
                    .ok()?
                    .size()
                    .checked_add(novarocks_execution_types::SAFE_DETAIL_MAX_BYTES)?;
                let status = status.checked_mul(tasks)?;
                let upstream = arc_layout(Layout::array::<usize>(upstream).ok()?)
                    .ok()?
                    .size();
                bytes = bytes
                    .checked_add(identity)?
                    .checked_add(status)?
                    .checked_add(upstream.checked_mul(2)?)?;
            }
            Some(bytes)
        };
        quote()
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or(StatementExecutionError::RetentionCapacity)
    }

    #[cfg(test)]
    pub(super) fn register_attempt(
        &self,
        root: TaskIdentity,
        stages: Vec<StatementStagePlan>,
        output: bool,
        deadline: Option<Instant>,
    ) -> Result<(), StatementExecutionError> {
        self.register_attempt_inner(root, stages, output, deadline, None)
    }

    fn register_attempt_inner(
        &self,
        root: TaskIdentity,
        stages: Vec<StatementStagePlan>,
        output: bool,
        deadline: Option<Instant>,
        retention: Option<ResultPayloadBytes>,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if state.finalization.is_closed() {
            return Err(StatementExecutionError::RegistrationClosed);
        }
        let attempt = root.query_execution_id();
        if state.attempts.contains_key(&attempt) {
            return Err(StatementExecutionError::DuplicateAttempt(attempt));
        }
        let output_base = output.then_some(state.next_output_base);
        let graph = AttemptObservation::new(root, stages, output_base, deadline, retention)?;
        if let Some(numbers) = &graph.output_numbers {
            state.next_output_base = numbers.end;
        }
        state.memory.unreported_tasks += graph.tasks().count();
        state.attempts.insert(attempt, graph);
        if output {
            state.output = Some(attempt);
        }
        Ok(())
    }

    /// Attach the original manifest's redacted graph to its registered attempt.
    /// A refusal affects detail only, leaving the original statistics backing.
    pub fn register_detail_plan(
        &self,
        attempt: QueryExecutionId,
        analyzed: bool,
        plan: Option<StatementDetailPlan>,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.accepts_optional_details() {
            return Ok(());
        }
        let graph = state.attempt_mut(attempt)?;
        graph.analyzed = analyzed;
        if let Some(plan) = plan {
            let retained = graph.retention.as_ref().is_some_and(|retention| {
                retention
                    .lock()
                    .unwrap()
                    .retain_detail(|| detail_plan_retention_bytes(&plan))
            });
            graph.detail_plan = if retained {
                Ok(Arc::new(plan))
            } else {
                Err(StatementDetailMissingReason::StorageUnavailable)
            };
        }
        Ok(())
    }

    /// Attach what the plan of this attempt may show and the workers its Tasks
    /// were placed on. When its descriptions do not fit, keep the graph
    /// without them.
    pub fn register_plan_display(
        &self,
        attempt: QueryExecutionId,
        display: PlanDisplay,
        mut workers: Vec<StatementDetailWorker>,
    ) -> Result<(), StatementExecutionError> {
        workers.sort_unstable_by_key(|worker| worker.process);
        let workers: Arc<[_]> = workers.into();
        let mut state = self.0.lock_for_update();
        if !state.accepts_optional_details() {
            return Ok(());
        }
        let graph = state.attempt_mut(attempt)?;
        let retain = |display: &PlanDisplay| {
            graph.retention.as_ref().is_some_and(|retention| {
                retention.lock().unwrap().retain_detail(|| {
                    let bytes = u64::try_from(display.retained_bytes()).ok()?;
                    bytes.checked_add(workers_retention_bytes(&workers)?)
                })
            })
        };
        let retained = if retain(&display) {
            Some(display)
        } else {
            Some(display.restricted()).filter(retain)
        };
        if retained.is_some() {
            graph.workers = workers;
        }
        graph.display = retained.ok_or(StatementDetailMissingReason::StorageUnavailable);
        Ok(())
    }

    /// Attach where the waits of this attempt's scans are read. Without room
    /// for them the details leave them out.
    pub fn register_scan_observation(
        &self,
        attempt: QueryExecutionId,
        scans: Arc<ScanObservation>,
    ) {
        let mut state = self.0.lock_for_update();
        if !state.accepts_optional_details() {
            return;
        }
        // An attempt whose statistics found no room was never registered.
        let Some(graph) = state.attempts.get_mut(&attempt) else {
            return;
        };
        let retained = graph.retention.as_ref().is_some_and(|retention| {
            let mut retention = retention.lock().unwrap();
            retention.retain_detail(|| Some(scans.retained_bytes()))
        });
        graph.scans = retained.then_some(scans);
    }

    /// Original startup installed work whose statistics storage was refused.
    /// Preserve that uncertainty without adding any per-Task backing.
    /// The stages of an output keep their numbers even though none of them can
    /// be shown.
    pub fn note_unobserved_attempt(&self, attempt: QueryExecutionId, stages: RefusedStages) {
        let mut state = self.0.lock_for_update();
        if state.finalization.is_closed() {
            return;
        }
        let base = state.next_output_base;
        if let RefusedStages::Output(stages) = &stages {
            state.output = None;
            let count = u32::try_from(stages.len()).unwrap_or(u32::MAX);
            state.next_output_base = base.saturating_add(count);
        }
        state.refused.insert(attempt, (base, stages));
    }

    /// Called only on original evidence that this task never entered Worker
    /// custody. A transport error or an absent response does not authorize it.
    pub fn reject_create(&self, task: TaskIdentity) -> Result<(), StatementExecutionError> {
        self.update_task(task, |record| {
            record.observe_create(CreateEvidence::Rejected)
        })
    }

    #[cfg(test)]
    pub(super) fn observe_status(&self, status: TaskStatus) -> Result<(), StatementExecutionError> {
        self.update_task(status.identity(), |record| {
            record.observe_status(Arc::new(status))
        })
    }

    /// Bind the original activation even when the expected set is empty.
    /// Status and counter publications are independent and may interleave.
    pub fn observe_counter(
        &self,
        attempt: QueryExecutionId,
        observation: &CounterObservation,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        let mut memory = state.memory;
        let graph = state.attempt_mut(attempt)?;
        match observation {
            CounterObservation::Expected(tasks) => {
                let mut expected = BTreeSet::new();
                for &task in tasks.iter() {
                    graph.task_mut(task)?;
                    if !expected.insert(task) {
                        return Err(StatementExecutionError::DuplicateTask(task));
                    }
                }
                // Validate the whole set before applying exclusions. Keep its
                // original shape for replays after a late NotTaken.
                for row in graph.tasks() {
                    let included = expected.contains(&row.task);
                    if (graph.expected_known && row.expected != included)
                        || (!included && row.create == CreateEvidence::Accepted)
                    {
                        return Err(StatementExecutionError::ConflictingClosure(attempt));
                    }
                }
                for row in graph.stages.iter_mut().flat_map(|stage| &mut stage.tasks) {
                    let included = expected.contains(&row.task);
                    row.expected = included;
                    if !included && row.create != CreateEvidence::Rejected {
                        graph.pending_counters -= usize::from(row.counter_pending());
                        let previous = row.user_memory_reservation_bytes();
                        row.observe_create(CreateEvidence::Rejected)?;
                        memory.replace_task(previous, row);
                    }
                }
                graph.expected_known = true;
            }
            CounterObservation::Stopped(counters) => {
                graph.update_task(counters.identity(), &mut memory, |row| {
                    row.observe_final_counters(*counters)
                })?;
            }
            CounterObservation::NotTaken(task) => {
                graph.update_task(*task, &mut memory, |row| {
                    if !row.expected {
                        return Err(StatementExecutionError::ConflictingCreate(*task));
                    }
                    row.observe_create(CreateEvidence::Rejected)
                })?;
            }
            CounterObservation::Unavailable(task) => {
                graph.update_task(*task, &mut memory, |row| {
                    Ok(!std::mem::replace(&mut row.unavailable, true))
                })?;
            }
        }
        memory.observe_query_peak();
        state.memory = memory;
        drop(state);
        self.0.changed.notify_waiters();
        Ok(())
    }

    /// A complete graph can retire independently of the other computations
    /// in this statement. The terminal page owner drives the shared cutoff.
    pub async fn counter_observation_closed(&self, attempt: QueryExecutionId) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.0.state.lock().unwrap();
                // Failure freezes the page without waiting. The attempt's
                // original cleanup deadline still bounds late stop facts.
                let retained_failure = state.failed && state.accepts_optional_details();
                if (!retained_failure
                    && (state.protocol_released
                        || matches!(state.finalization, Finalization::Frozen(_))))
                    || state.attempts.get(&attempt).is_none_or(|graph| {
                        graph.local_observation_closed
                            || graph.installation_refused
                            || (graph.expected_known && graph.pending_counters == 0)
                    })
                {
                    return;
                }
            }
            changed.await;
        }
    }

    /// Apply one checked batch before a concurrent client settlement can
    /// freeze a snapshot. Conflicting facts leave the whole batch unapplied.
    pub fn observe_tasks(
        &self,
        mut observations: Vec<StatementTaskObservation>,
    ) -> Result<(), StatementExecutionError> {
        observations.sort_unstable_by_key(|observation| observation.identity);
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        if let Some(duplicate) = observations
            .windows(2)
            .find(|pair| pair[0].identity == pair[1].identity)
        {
            return Err(StatementExecutionError::DuplicateTask(
                duplicate[0].identity,
            ));
        }

        let mut pending = Vec::with_capacity(observations.len());
        for observation in observations {
            let task = observation.identity;
            let graph = state.attempt_mut(task.query_execution_id())?;
            let mut next = graph.task_mut(task)?.clone();
            let mut changed = false;
            if let Some(acceptance) = observation.acceptance {
                let evidence = match acceptance {
                    StatementTaskAcceptance::Accepted => CreateEvidence::Accepted,
                    StatementTaskAcceptance::Rejected => CreateEvidence::Rejected,
                };
                changed |= next.observe_create(evidence)?;
            }
            if let Some(status) = observation.status {
                if status.identity() != task {
                    return Err(StatementExecutionError::ConflictingStatus(task));
                }
                changed |= next.observe_status(status)?;
            }
            if changed {
                pending.push(next);
            }
        }
        let changed = !pending.is_empty();
        let mut memory = state.memory;
        for next in pending {
            let task = next.task;
            state.attempt_mut(task.query_execution_id())?.update_task(
                task,
                &mut memory,
                |row| {
                    *row = next;
                    Ok(true)
                },
            )?;
        }
        if changed {
            memory.observe_query_peak();
            state.memory = memory;
        }
        drop(state);
        if changed {
            self.0.changed.notify_waiters();
        }
        Ok(())
    }

    fn update_task(
        &self,
        task: TaskIdentity,
        update: impl FnOnce(&mut TaskObservation) -> Result<bool, StatementExecutionError>,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        let mut memory = state.memory;
        let graph = state.attempt_mut(task.query_execution_id())?;
        let changed = graph.update_task(task, &mut memory, update)?;
        if changed {
            memory.observe_query_peak();
            state.memory = memory;
        }
        drop(state);
        if changed {
            self.0.changed.notify_waiters();
        }
        Ok(())
    }

    /// Preserve the bounded operator evidence if the original profile Source
    /// selected it. Its data is independent from the Task's counters and exit.
    pub fn observe_final_task_info(
        &self,
        info: Arc<FinalTaskInfo>,
    ) -> Result<(), StatementExecutionError> {
        let task = info.key().identity();
        let mut state = self.0.lock_for_update();
        if !state.accepts_optional_details() {
            return Ok(());
        }
        let graph = state.attempt_mut(task.query_execution_id())?;
        let closed = graph.operators_closed;
        let row = graph.task_mut(task)?;
        if row
            .final_counters
            .is_none_or(|receipt| receipt.final_info_key() != info.key())
        {
            return Err(StatementExecutionError::ConflictingFinalTaskInfo(task));
        }
        if let TaskProfileObservation::Available(original) = &row.profile {
            if original != &info {
                return Err(StatementExecutionError::ConflictingFinalTaskInfo(task));
            }
            return Ok(());
        }
        if closed || matches!(row.profile, TaskProfileObservation::Missing(_)) {
            return Ok(());
        }
        let retained = graph.retention.as_ref().is_some_and(|retention| {
            retention
                .lock()
                .unwrap()
                .retain_detail(|| info_retention_bytes(&info))
        });
        graph.task_mut(task)?.profile = if retained {
            TaskProfileObservation::Available(info)
        } else {
            TaskProfileObservation::Missing(StatementDetailMissingReason::StorageUnavailable)
        };
        Ok(())
    }

    /// The optional original profile selected an explicit missing row.
    pub fn observe_missing_task_info(
        &self,
        task: TaskIdentity,
        reason: StatementDetailMissingReason,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.accepts_optional_details() {
            return Ok(());
        }
        let graph = state.attempt_mut(task.query_execution_id())?;
        let closed = graph.operators_closed;
        let row = graph.task_mut(task)?;
        if !closed
            && reason != StatementDetailMissingReason::Pending
            && matches!(row.profile, TaskProfileObservation::Unobserved)
        {
            row.profile = TaskProfileObservation::Missing(reason);
        }
        Ok(())
    }

    /// Nothing will deliver operator details for this attempt any more. A row
    /// without one stops being pending, and later deliveries are ignored.
    /// An attempt that never registered has no row to conclude.
    pub fn close_operator_details(&self, attempt: QueryExecutionId) {
        let mut state = self.0.lock_for_update();
        if let Some(graph) = state.attempts.get_mut(&attempt) {
            graph.operators_closed = true;
        }
    }

    /// The owned observation Source has actually drained. Metrics that never
    /// arrived through it remain unavailable even if the Worker stopped.
    pub fn close_local_observation(
        &self,
        attempt: QueryExecutionId,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        let graph = state.attempt_mut(attempt)?;
        graph.local_observation_closed = true;
        drop(state);
        self.0.changed.notify_waiters();
        Ok(())
    }

    /// The original install refused before its startup gate was released.
    pub fn close_unstarted_attempt(
        &self,
        attempt: QueryExecutionId,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        let mut memory = state.memory;
        let graph = state.attempt_mut(attempt)?;
        if graph
            .tasks()
            .any(|record| record.create == CreateEvidence::Accepted)
        {
            return Err(StatementExecutionError::ConflictingClosure(attempt));
        }
        for record in graph.stages.iter_mut().flat_map(|stage| &mut stage.tasks) {
            let previous = record.user_memory_reservation_bytes();
            record.create = CreateEvidence::Rejected;
            memory.replace_task(previous, record);
        }
        graph.pending_counters = 0;
        graph.installation_refused = true;
        let numbers = graph.output_numbers.take();
        // Work that never started leaves its stage numbers to the next output.
        if let Some(numbers) = numbers
            && state.next_output_base == numbers.end
        {
            state.next_output_base = numbers.start;
        }
        memory.observe_query_peak();
        state.memory = memory;
        drop(state);
        self.0.changed.notify_waiters();
        Ok(())
    }

    /// Remote tracking can finish before the final Task counters. Keep the
    /// original reason and admit late exact facts without changing a frozen page.
    pub fn close_attempt(
        &self,
        attempt: QueryExecutionId,
        closure: Arc<AttemptConvergenceClosure>,
    ) -> Result<(), StatementExecutionError> {
        let mut state = self.0.lock_for_update();
        if !state.observes_execution() {
            return Ok(());
        }
        let mut memory = state.memory;
        let graph = state.attempt_mut(attempt)?;
        if let Some(original) = &graph.closure {
            return if original == &closure {
                Ok(())
            } else {
                Err(StatementExecutionError::ConflictingClosure(attempt))
            };
        }
        if let AttemptConvergenceClosure::Evidence(evidence) = closure.as_ref() {
            if evidence
                .iter()
                .any(|(node_execution, _)| node_execution.query_execution_id() != attempt)
            {
                return Err(StatementExecutionError::ConflictingClosure(attempt));
            }
            let never_established: BTreeSet<_> = evidence
                .iter()
                .filter_map(|(node_execution, fact)| {
                    (*fact == AttemptNodeExecutionConvergence::NeverEstablished)
                        .then_some(node_execution.worker_process_id())
                })
                .collect();
            let affected = |record: &TaskObservation| {
                never_established.contains(&record.task.worker_process_id())
            };
            if graph
                .tasks()
                .filter(|record| affected(record))
                .any(|record| record.create == CreateEvidence::Accepted)
            {
                return Err(StatementExecutionError::ConflictingClosure(attempt));
            }
            let replaced: BTreeSet<_> = evidence
                .iter()
                .filter_map(|(node_execution, fact)| {
                    (*fact == AttemptNodeExecutionConvergence::WorkerProcessReplaced)
                        .then_some(node_execution.worker_process_id())
                })
                .collect();
            for record in graph.stages.iter_mut().flat_map(|stage| &mut stage.tasks) {
                let pending = record.counter_pending();
                if affected(record) {
                    let previous = record.user_memory_reservation_bytes();
                    record.create = CreateEvidence::Rejected;
                    memory.replace_task(previous, record);
                }
                if replaced.contains(&record.task.worker_process_id()) {
                    record.unavailable = true;
                }
                graph.pending_counters -= usize::from(pending && !record.counter_pending());
            }
        }
        graph.closure = Some(closure);
        memory.observe_query_peak();
        state.memory = memory;
        drop(state);
        self.0.changed.notify_waiters();
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct StatementExecutionInfo {
    state: Mutex<ExecutionState>,
    changed: Notify,
}

#[derive(Default)]
struct ExecutionState {
    attempts: BTreeMap<QueryExecutionId, AttemptObservation>,
    output: Option<QueryExecutionId>,
    /// The first stage number of the next execution that produces the output.
    next_output_base: u32,
    /// With the number of the first stage of an output.
    refused: BTreeMap<QueryExecutionId, (u32, RefusedStages)>,
    memory: MemoryObservation,
    retained_history: bool,
    details_released: bool,
    protocol_released: bool,
    failed: bool,
    finalization: Finalization,
}

#[derive(Clone, Copy, Default)]
struct MemoryObservation {
    // Keep the exact sum even when it cannot be projected as a byte count.
    user_reservation_bytes: u128,
    unreported_tasks: usize,
    peak_user_reservation_bytes: Option<u64>,
    peak_task_user_memory_bytes: Option<u64>,
}

impl MemoryObservation {
    fn replace_task(&mut self, previous: Option<u64>, next: &TaskObservation) {
        self.user_reservation_bytes -= u128::from(previous.unwrap_or_default());
        self.unreported_tasks -= usize::from(previous.is_none());

        let current = next.user_memory_reservation_bytes();
        self.user_reservation_bytes += u128::from(current.unwrap_or_default());
        self.unreported_tasks += usize::from(current.is_none());
        if next.create != CreateEvidence::Rejected {
            let peak = next
                .status
                .as_ref()
                .and_then(|status| status.resources().peak_memory_reservation_bytes());
            self.peak_task_user_memory_bytes = self.peak_task_user_memory_bytes.max(peak);
        }
    }

    fn current(self) -> Option<u64> {
        if self.unreported_tasks != 0 {
            return None;
        }
        u64::try_from(self.user_reservation_bytes).ok()
    }

    fn observe_query_peak(&mut self) {
        self.peak_user_reservation_bytes = self.peak_user_reservation_bytes.max(self.current());
    }
}

fn add_cumulative(total: Option<f64>, task: Option<f64>) -> Option<f64> {
    total
        .zip(task)
        .map(|(total, task)| total + task)
        .filter(|value| value.is_finite())
}

#[derive(Default)]
enum Finalization {
    #[default]
    Open,
    FinishedPending {
        cutoff: Instant,
    },
    Frozen(Box<StatementExecutionSnapshot>),
}

impl Finalization {
    fn is_closed(&self) -> bool {
        !matches!(self, Self::Open)
    }
}

impl StatementExecutionInfo {
    /// The same Query Application settlement that publishes the client outcome
    /// closes graph registration. A failed outcome freezes its facts immediately.
    pub(super) fn settle(
        &self,
        finished: bool,
        deadline: Option<Instant>,
        timeout: std::time::Duration,
    ) {
        let mut state = self.state.lock().unwrap();
        debug_assert!(!state.finalization.is_closed());
        let now = tokio::time::Instant::now().into_std();
        let mut cutoff = now
            .checked_add(timeout)
            .expect("validated task termination timeout");
        for end in deadline
            .into_iter()
            .chain(state.attempts.values().filter_map(|graph| graph.deadline))
        {
            cutoff = cutoff.min(end);
        }
        state.failed = !finished;
        state.finalization = if finished
            && now < cutoff
            && state.attempts.values().any(|graph| graph.pending(now))
        {
            Finalization::FinishedPending { cutoff }
        } else {
            Finalization::Frozen(Box::new(state.snapshot(true)))
        };
        drop(state);
        self.changed.notify_waiters();
    }

    // A wake may race a late publication. Select the snapshot under the same
    // lock before applying any fact beyond the original observation window.
    fn lock_for_update(&self) -> std::sync::MutexGuard<'_, ExecutionState> {
        let mut state = self.state.lock().unwrap();
        if let Finalization::FinishedPending { cutoff } = state.finalization {
            let now = tokio::time::Instant::now().into_std();
            if now >= cutoff || !state.attempts.values().any(|graph| graph.pending(now)) {
                state.finalization = Finalization::Frozen(Box::new(state.snapshot(true)));
                self.changed.notify_waiters();
            }
        }
        state
    }

    pub(super) fn snapshot(&self) -> StatementExecutionSnapshot {
        let state = self.state.lock().unwrap();
        match &state.finalization {
            Finalization::Frozen(snapshot) => snapshot.as_ref().clone(),
            other => state.snapshot(other.is_closed()),
        }
    }

    /// The history owner keeps the existing observation graph after settlement.
    /// Return the active result-window receipts for release outside the lifecycle lock.
    pub(super) fn retain_history(&self) -> (bool, Vec<ResultPayloadBytes>) {
        let mut state = self.state.lock().unwrap();
        let previous = state
            .attempts
            .values()
            .filter_map(|graph| graph.retention.as_ref())
            .map(|backing| {
                let mut retention = backing.lock().unwrap();
                let StatementDetailRetention::Active(active) =
                    std::mem::replace(&mut *retention, StatementDetailRetention::History)
                else {
                    unreachable!("settlement transfers each attempt to history once");
                };
                active
            })
            .collect();
        state.retained_history = !state.attempts.is_empty();
        (state.retained_history, previous)
    }

    pub(super) fn pruned_execution_summary(
        &self,
    ) -> (
        StatementExecutionSnapshot,
        Option<StatementDetailStage>,
        bool,
    ) {
        let state = self.state.lock().unwrap();
        let final_values = state.finalization.is_closed();
        let stage = state
            .output
            .and_then(|id| state.attempts.get(&id))
            .filter(|graph| !graph.installation_refused)
            .map(|graph| {
                graph.stages[graph.root].detail(
                    graph.observation_closed(),
                    final_values,
                    Box::default(),
                    Box::default(),
                )
            });
        (
            state.snapshot_with_scan_scope(final_values, true, true),
            stage,
            state.has_refused_attempt(),
        )
    }

    pub(super) fn history_detail_finalized_with_stage(&self, now: Instant) -> bool {
        let state = self.state.lock().unwrap();
        !state.protocol_waiting()
            && state
                .output
                .and_then(|id| state.attempts.get(&id))
                .is_some_and(|graph| !graph.installation_refused)
            && !state
                .attempts
                .values()
                .any(|graph| graph.detail_pending(now))
    }

    pub(super) fn history_detail_pending(&self, now: Instant) -> bool {
        let state = self.state.lock().unwrap();
        state.protocol_waiting()
            || state
                .attempts
                .values()
                .any(|graph| graph.detail_pending(now))
    }

    pub(super) fn queries(&self) -> BTreeSet<QueryId> {
        let state = self.state.lock().unwrap();
        state.attempts.keys().map(|id| id.query_id()).collect()
    }

    pub(super) fn release_history_details(&self) -> ReleasedStatementDetails {
        let mut state = self.state.lock().unwrap();
        state.details_released = true;
        let released = state.release_unneeded_attempts();
        drop(state);
        self.changed.notify_waiters();
        released
    }

    pub(super) fn release_protocol_delivery(&self) {
        let mut state = self.state.lock().unwrap();
        state.protocol_released = true;
        let protocol_graph = if state.retained_history {
            match &mut state.finalization {
                Finalization::Frozen(snapshot) => snapshot.output_stage.take(),
                _ => None,
            }
        } else {
            None
        };
        let attempts = state.release_unneeded_attempts();
        drop(state);
        self.changed.notify_waiters();
        drop((protocol_graph, attempts));
    }

    /// Read counters, graph membership and operator availability in one revision.
    /// Request pruning does not mutate the underlying observation.
    pub(super) fn detail_observation(
        &self,
        pruned: bool,
    ) -> (
        StatementExecutionSnapshot,
        Box<[StatementDetailAttempt]>,
        bool,
    ) {
        let state = self.state.lock().unwrap();
        let final_values = state.finalization.is_closed();
        let summary = state.snapshot_with_scan_scope(final_values, true, pruned);
        let attempts = state
            .attempts
            .iter()
            .filter(|(id, graph)| {
                !graph.installation_refused && (!pruned || state.output == Some(**id))
            })
            .map(|(&id, graph)| graph.detail(id, state.output == Some(id), pruned, final_values))
            .collect();
        (summary, attempts, state.has_refused_attempt())
    }

    /// The current output alone, and whether a report can still change it.
    /// Only a reader who may see the query asks, and nothing waits for it.
    pub(super) fn output_observation(
        &self,
        now: Instant,
    ) -> (Option<StatementDetailAttempt>, bool) {
        let state = self.state.lock().unwrap();
        let output = state
            .output
            .and_then(|id| state.attempts.get(&id).map(|graph| (id, graph)))
            .filter(|(_, graph)| !graph.installation_refused);
        let Some((id, graph)) = output else {
            return (None, false);
        };
        let final_values = state.finalization.is_closed();
        (
            Some(graph.detail(id, true, false, final_values)),
            graph.detail_pending(now),
        )
    }

    async fn wait_on_original_observation(&self) -> StatementExecutionSnapshot {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            // The snapshot is frozen while holding the same lock as updates.
            // No registration or observation lock lives across the wait.
            let cutoff = {
                let mut state = self.lock_for_update();
                match &state.finalization {
                    Finalization::Frozen(snapshot) => {
                        let snapshot = snapshot.as_ref().clone();
                        let attempts = state.release_unneeded_attempts();
                        drop(state);
                        drop(attempts);
                        return snapshot;
                    }
                    Finalization::FinishedPending { cutoff } => *cutoff,
                    Finalization::Open => {
                        unreachable!("only the settled success waits for counters")
                    }
                }
            };
            tokio::select! {
                () = changed => {}
                () = tokio::time::sleep_until(cutoff.into()) => {}
            }
        }
    }

    pub(super) fn stage_output_number(
        &self,
        execution: QueryExecutionId,
        stage: StageId,
    ) -> Option<u32> {
        let state = self.state.lock().unwrap();
        let Some(graph) = state.attempts.get(&execution) else {
            return match state.refused.get(&execution)? {
                (base, RefusedStages::Output(stages)) => {
                    let number = stages.iter().position(|row| *row == stage)?;
                    base.checked_add(u32::try_from(number).ok()?)
                }
                (_, RefusedStages::Auxiliary) => Some(stage.get()),
            };
        };
        let index = graph
            .stages
            .binary_search_by_key(&stage, |row| row.id)
            .ok()?;
        Some(graph.stages[index].output_number)
    }

    pub(super) fn observed_task_final_counters(
        &self,
        task: TaskIdentity,
    ) -> Option<TaskFinalCounters> {
        let mut state = self.state.lock().unwrap();
        let graph = state.attempt_mut(task.query_execution_id()).ok()?;
        graph.task_mut(task).ok()?.final_counters
    }

    pub(super) async fn finished_snapshot(&self) -> StatementExecutionSnapshot {
        self.wait_on_original_observation().await
    }
}

impl ExecutionState {
    fn accepts_optional_details(&self) -> bool {
        !self.details_released
    }

    fn has_refused_attempt(&self) -> bool {
        !self.refused.is_empty()
    }

    fn protocol_waiting(&self) -> bool {
        !self.protocol_released && matches!(self.finalization, Finalization::FinishedPending { .. })
    }

    fn observes_execution(&self) -> bool {
        !self.details_released || self.protocol_waiting()
    }

    fn release_unneeded_attempts(&mut self) -> ReleasedStatementDetails {
        let attempts = if self.details_released && !self.protocol_waiting() {
            std::mem::take(&mut self.attempts)
        } else {
            BTreeMap::new()
        };
        ReleasedStatementDetails {
            _attempts: attempts,
        }
    }

    fn attempt_mut(
        &mut self,
        attempt: QueryExecutionId,
    ) -> Result<&mut AttemptObservation, StatementExecutionError> {
        self.attempts
            .get_mut(&attempt)
            .ok_or(StatementExecutionError::UnknownAttempt(attempt))
    }

    fn snapshot(&self, final_values: bool) -> StatementExecutionSnapshot {
        self.snapshot_with_scan_scope(final_values, false, false)
    }

    fn snapshot_with_scan_scope(
        &self,
        final_values: bool,
        scan_only: bool,
        root_only: bool,
    ) -> StatementExecutionSnapshot {
        let frozen_memory = match &self.finalization {
            Finalization::Frozen(snapshot) => Some(snapshot.memory),
            _ => None,
        };
        if self.attempts.is_empty() && !self.has_refused_attempt() {
            let mut empty = StatementExecutionSnapshot::no_work();
            empty.memory = frozen_memory.unwrap_or(empty.memory);
            return empty;
        }

        let mut cumulative = Some(0.0);
        let mut failed_cumulative = Some(0.0);
        let mut may_have_tasks = false;
        let mut overall = Aggregation::default();
        let mut any_stage = false;
        let mut all_scheduled = Some(true);
        for graph in self
            .attempts
            .values()
            .filter(|graph| !graph.installation_refused)
        {
            for stage in &graph.stages {
                any_stage = true;
                let state = stage.state(graph.observation_closed());
                let scheduled = state.map(|state| state != StatementStageState::Planned);
                all_scheduled = match (all_scheduled, scheduled) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                for record in &stage.tasks {
                    if frozen_memory.is_none() && record.create != CreateEvidence::Rejected {
                        may_have_tasks = true;
                        let (task_cumulative, failed_task_cumulative) = record.cumulative_memory();
                        cumulative = add_cumulative(cumulative, task_cumulative);
                        failed_cumulative =
                            add_cumulative(failed_cumulative, failed_task_cumulative);
                    }
                    overall.accumulate(
                        record,
                        final_values,
                        stage.table_scan || (!scan_only && !final_values),
                    );
                }
            }
        }

        let memory = frozen_memory.unwrap_or_else(|| {
            if self.has_refused_attempt() {
                StatementMemoryStatistics::default()
            } else if !may_have_tasks {
                StatementMemoryStatistics::no_work()
            } else {
                StatementMemoryStatistics {
                    user_reservation_bytes: self.memory.current(),
                    peak_user_reservation_bytes: self.memory.peak_user_reservation_bytes,
                    peak_task_user_memory_bytes: self.memory.peak_task_user_memory_bytes,
                    cumulative_user_memory_byte_millis: cumulative,
                    failed_cumulative_user_memory_byte_millis: failed_cumulative,
                }
            }
        });
        StatementExecutionSnapshot {
            scheduled: if self.has_refused_attempt() {
                None
            } else if any_stage {
                all_scheduled
            } else {
                Some(false)
            },
            nodes: if self.has_refused_attempt() {
                None
            } else {
                overall.nodes()
            },
            counters: if self.has_refused_attempt() {
                TaskExecutionCounters::default()
            } else {
                overall.counters
            },
            memory,
            output_stage: self
                .output
                .and_then(|id| self.attempts.get(&id))
                .and_then(|graph| {
                    if root_only {
                        graph.root_snapshot(final_values)
                    } else {
                        graph.snapshot(final_values)
                    }
                }),
        }
    }
}

pub(super) enum StatementDetailRetention {
    Active(ResultPayloadBytes),
    History,
}

#[derive(Clone, Debug)]
pub(super) struct StatementObservationBacking(Arc<Mutex<StatementDetailRetention>>);

impl StatementObservationBacking {
    fn new(active: ResultPayloadBytes) -> Self {
        Self(Arc::new(Mutex::new(StatementDetailRetention::Active(
            active,
        ))))
    }

    fn lock(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, StatementDetailRetention>> {
        self.0.lock()
    }
}

impl StatementDetailRetention {
    fn retain_detail(&mut self, bytes: impl FnOnce() -> Option<u64>) -> bool {
        match self {
            Self::Active(backing) => bytes().is_some_and(|bytes| backing.try_grow(bytes).is_ok()),
            Self::History => true,
        }
    }
}

impl std::fmt::Debug for StatementDetailRetention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Active(_) => "Active",
            Self::History => "History",
        })
    }
}

pub(super) struct ReleasedStatementDetails {
    _attempts: BTreeMap<QueryExecutionId, AttemptObservation>,
}

struct AttemptObservation {
    root: usize,
    stages: Box<[StageObservation]>,
    deadline: Option<Instant>,
    closure: Option<Arc<AttemptConvergenceClosure>>,
    installation_refused: bool,
    local_observation_closed: bool,
    operators_closed: bool,
    expected_known: bool,
    pending_counters: usize,
    detail_plan: Result<Arc<StatementDetailPlan>, StatementDetailMissingReason>,
    display: Result<PlanDisplay, StatementDetailMissingReason>,
    workers: Arc<[StatementDetailWorker]>,
    scans: Option<Arc<ScanObservation>>,
    /// The public stage numbers of an execution that produces the output.
    output_numbers: Option<Range<u32>>,
    analyzed: bool,
    retention: Option<StatementObservationBacking>,
}

impl AttemptObservation {
    fn new(
        root: TaskIdentity,
        mut plan: Vec<StatementStagePlan>,
        output_base: Option<u32>,
        deadline: Option<Instant>,
        retention: Option<ResultPayloadBytes>,
    ) -> Result<Self, StatementExecutionError> {
        plan.sort_unstable_by_key(|stage| stage.stage);
        let output_numbers = output_base
            .map(|base| {
                let mut numbers = BTreeSet::new();
                if !plan.iter().all(|stage| numbers.insert(stage.number)) {
                    return None;
                }
                let end = base.checked_add(*numbers.last()?)?.checked_add(1)?;
                Some(base..end)
            })
            .map(|numbers| numbers.ok_or(StatementExecutionError::InvalidGraph))
            .transpose()?;
        let ids: Vec<_> = plan.iter().map(|stage| stage.stage).collect();
        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StatementExecutionError::InvalidGraph);
        }
        let root_index = ids
            .binary_search(&root.stage_id())
            .map_err(|_| StatementExecutionError::InvalidGraph)?;
        let mut stages = Vec::with_capacity(plan.len());
        for stage in plan {
            let mut tasks = stage
                .tasks
                .into_vec()
                .into_iter()
                .zip(0..)
                .map(|(task, partition)| TaskObservation::new(task, partition))
                .collect::<Box<[_]>>();
            tasks.sort_unstable_by_key(|row| row.task);
            if tasks.is_empty()
                || tasks.windows(2).any(|pair| pair[0].task == pair[1].task)
                || tasks.iter().any(|row| {
                    row.task.query_execution_id() != root.query_execution_id()
                        || row.task.stage_id() != stage.stage
                })
            {
                return Err(StatementExecutionError::InvalidGraph);
            }
            let upstream: Result<Arc<_>, _> = stage
                .upstream
                .iter()
                .map(|id| ids.binary_search(id))
                .collect();
            stages.push(StageObservation {
                id: stage.stage,
                fragment: stage.fragment,
                output_number: match output_base {
                    Some(base) => base + stage.number,
                    None => stage.stage.get(),
                },
                upstream: upstream.map_err(|_| StatementExecutionError::InvalidGraph)?,
                table_scan: stage.table_scan,
                user_memory_bytes: 0,
                peak_user_memory_bytes: 0,
                tasks,
            });
        }
        if stages[root_index].find_task(root).is_err() {
            return Err(StatementExecutionError::InvalidGraph);
        }
        Ok(Self {
            root: root_index,
            expected_known: false,
            pending_counters: stages.iter().map(|stage| stage.tasks.len()).sum(),
            stages: stages.into_boxed_slice(),
            deadline,
            closure: None,
            installation_refused: false,
            local_observation_closed: false,
            operators_closed: false,
            retention: retention.map(StatementObservationBacking::new),
            detail_plan: Err(StatementDetailMissingReason::Unavailable),
            display: Err(StatementDetailMissingReason::Unavailable),
            workers: Arc::default(),
            scans: None,
            output_numbers,
            analyzed: false,
        })
    }

    fn detail(
        &self,
        execution: QueryExecutionId,
        output: bool,
        pruned: bool,
        final_values: bool,
    ) -> StatementDetailAttempt {
        let root = self.stages[self.root].id;
        let closed = self.observation_closed();
        let stages = self
            .stages
            .iter()
            .filter(|stage| !pruned || stage.id == root)
            .map(|stage| {
                let tasks = if pruned {
                    Box::default()
                } else {
                    stage
                        .tasks
                        .iter()
                        .map(|row| row.detail(self.operator_pending(row)))
                        .collect()
                };
                let upstream = if pruned {
                    Box::default()
                } else {
                    stage
                        .upstream
                        .iter()
                        .map(|&index| self.stages[index].id)
                        .collect()
                };
                stage.detail(closed, final_values, tasks, upstream)
            })
            .collect();
        StatementDetailAttempt {
            execution,
            root,
            output,
            output_base: self.output_numbers.as_ref().map(|numbers| numbers.start),
            analyzed: self.analyzed,
            stages,
            plan: if pruned {
                Err(StatementDetailMissingReason::Unavailable)
            } else {
                self.detail_plan.clone()
            },
            display: if pruned {
                Err(StatementDetailMissingReason::Unavailable)
            } else {
                self.display.clone()
            },
            workers: if pruned {
                Arc::default()
            } else {
                Arc::clone(&self.workers)
            },
            scans: if pruned { None } else { self.scans.clone() },
            _retention: if pruned { None } else { self.retention.clone() },
        }
    }

    fn stage_mut(
        &mut self,
        task: TaskIdentity,
    ) -> Result<&mut StageObservation, StatementExecutionError> {
        self.stages
            .binary_search_by_key(&task.stage_id(), |stage| stage.id)
            .map(|index| &mut self.stages[index])
            .map_err(|_| StatementExecutionError::UnknownTask(task))
    }

    fn task_mut(
        &mut self,
        task: TaskIdentity,
    ) -> Result<&mut TaskObservation, StatementExecutionError> {
        let stage = self.stage_mut(task)?;
        let index = stage.find_task(task)?;
        Ok(&mut stage.tasks[index])
    }

    fn tasks(&self) -> impl Iterator<Item = &TaskObservation> {
        self.stages.iter().flat_map(|stage| &stage.tasks)
    }

    // Registration fixes the upper bound. Each Task leaves the pending
    // set once, even when a late stop follows an unavailable observation.
    fn update_task(
        &mut self,
        task: TaskIdentity,
        memory: &mut MemoryObservation,
        update: impl FnOnce(&mut TaskObservation) -> Result<bool, StatementExecutionError>,
    ) -> Result<bool, StatementExecutionError> {
        let row = self.task_mut(task)?;
        let pending = row.counter_pending();
        let previous = row.user_memory_reservation_bytes();
        let changed = update(row)?;
        if changed {
            memory.replace_task(previous, row);
            let current = row.user_memory_reservation_bytes();
            let settled = pending && !row.counter_pending();
            self.pending_counters -= usize::from(settled);
            self.stage_mut(task)?.replace_task_memory(previous, current);
        }
        Ok(changed)
    }

    fn pending(&self, now: Instant) -> bool {
        !self.local_observation_closed
            && self.deadline.is_none_or(|deadline| now < deadline)
            && self.pending_counters != 0
    }

    fn detail_pending(&self, now: Instant) -> bool {
        self.pending(now) || self.tasks().any(|row| self.operator_pending(row))
    }

    fn operator_pending(&self, row: &TaskObservation) -> bool {
        !self.operators_closed && row.operator_pending(self.observation_closed())
    }

    // Incomplete stage status is no longer a live progress sample after
    // remote tracking ends. Counter collection has its own window above.
    fn observation_closed(&self) -> bool {
        self.local_observation_closed
            || self.installation_refused
            || matches!(
                self.closure.as_deref(),
                Some(AttemptConvergenceClosure::RemoteTrackingEnded { .. })
            )
    }

    fn snapshot(&self, final_values: bool) -> Option<StatementOutputStageGraph> {
        if self.installation_refused {
            return None;
        }
        // Preserve all upstream relations of the reachable output graph. A
        // stage outside this root's graph cannot suppress an otherwise valid
        // presentation, and still contributes to the statement totals.
        let mut selected = Vec::with_capacity(self.stages.len());
        let mut indices = vec![None; self.stages.len()];
        indices[self.root] = Some(0);
        selected.push(self.root);
        let mut cursor = 0;
        while let Some(&index) = selected.get(cursor) {
            cursor += 1;
            for &upstream in self.stages[index].upstream.iter() {
                if indices[upstream].is_none() {
                    indices[upstream] = Some(selected.len());
                    selected.push(upstream);
                }
            }
        }
        let stages = selected
            .into_iter()
            .map(|index| {
                let stage = &self.stages[index];
                let stages = stage
                    .upstream
                    .iter()
                    .map(|&index| indices[index].expect("reachable upstream"));
                stage.snapshot(self.observation_closed(), final_values, stages.collect())
            })
            .collect::<Option<Arc<[_]>>>()?;
        Some(StatementOutputStageGraph {
            root: 0,
            stages,
            _retention: self.retention.clone(),
        })
    }

    fn root_snapshot(&self, final_values: bool) -> Option<StatementOutputStageGraph> {
        if self.installation_refused {
            return None;
        }
        let root = self.stages[self.root].snapshot(
            self.observation_closed(),
            final_values,
            Arc::from([]),
        )?;
        Some(StatementOutputStageGraph {
            root: 0,
            stages: Arc::from([root]),
            _retention: None,
        })
    }
}

struct StageObservation {
    id: StageId,
    fragment: u32,
    /// Continuous over the executions that produce the output. Other stages
    /// keep their native number and never appear in the public graph.
    output_number: u32,
    upstream: Arc<[usize]>,
    table_scan: bool,
    /// The sum of the last reports of its Tasks.
    user_memory_bytes: u128,
    peak_user_memory_bytes: u64,
    tasks: Box<[TaskObservation]>,
}

impl StageObservation {
    fn replace_task_memory(&mut self, previous: Option<u64>, current: Option<u64>) {
        self.user_memory_bytes -= u128::from(previous.unwrap_or_default());
        self.user_memory_bytes += u128::from(current.unwrap_or_default());
        let held = u64::try_from(self.user_memory_bytes).unwrap_or(u64::MAX);
        self.peak_user_memory_bytes = self.peak_user_memory_bytes.max(held);
    }

    /// The Tasks report now and then. A peak one of them kept itself can lie
    /// above every sum seen here.
    fn peak_user_memory_bytes(&self) -> u64 {
        self.tasks
            .iter()
            .filter(|task| task.create != CreateEvidence::Rejected)
            .filter_map(|task| {
                let resources = task.status.as_ref()?.resources();
                resources.peak_memory_reservation_bytes()
            })
            .fold(self.peak_user_memory_bytes, u64::max)
    }

    fn detail(
        &self,
        observation_closed: bool,
        final_values: bool,
        tasks: Box<[StatementDetailTask]>,
        upstream: Box<[StageId]>,
    ) -> StatementDetailStage {
        let mut counters = Aggregation::default();
        for row in &self.tasks {
            counters.accumulate(row, final_values, true);
        }
        StatementDetailStage {
            id: self.id,
            fragment: self.fragment,
            output_number: self.output_number,
            state: self.state(observation_closed),
            counters: counters.counters,
            peak_user_memory_bytes: self.peak_user_memory_bytes(),
            tasks,
            upstream,
        }
    }

    fn find_task(&self, task: TaskIdentity) -> Result<usize, StatementExecutionError> {
        self.tasks
            .binary_search_by_key(&task, |record| record.task)
            .map_err(|_| StatementExecutionError::UnknownTask(task))
    }

    fn state(&self, observation_closed: bool) -> Option<StatementStageState> {
        let mut all_terminal = true;
        let mut progress = StageProgress {
            tasks: self.tasks.len(),
            ..Default::default()
        };
        let mut aborting = false;
        let mut aborted = false;
        let mut canceled = false;
        for record in &self.tasks {
            if record.create == CreateEvidence::Rejected {
                progress.rejected += 1;
                continue;
            }
            let Some(status) = record.status.as_ref() else {
                all_terminal = false;
                continue;
            };
            let state = status.state();
            if state == TaskState::Failed {
                // The original stage is already failed. A missing or still
                // running peer cannot revise this terminal observation.
                return Some(StatementStageState::Failed);
            }
            all_terminal &= status.is_terminal();
            progress.installed += usize::from(status.installed() || status.is_terminal());
            progress.advanced += usize::from(state != TaskState::Planned);
            aborting |= state == TaskState::Aborting;
            aborted |= state == TaskState::Aborted;
            canceled |= state == TaskState::Canceled;
        }
        if observation_closed && !all_terminal {
            return None;
        }
        Some(if aborting || (aborted && !all_terminal) {
            StatementStageState::Aborting
        } else if all_terminal {
            if aborted || progress.rejected != 0 {
                StatementStageState::Aborted
            } else if canceled {
                StatementStageState::Canceled
            } else {
                StatementStageState::Finished
            }
        } else if !progress.scheduled() {
            StatementStageState::Planned
        } else if progress.advanced != 0 {
            StatementStageState::Running
        } else {
            StatementStageState::Pending
        })
    }

    fn snapshot(
        &self,
        observation_closed: bool,
        final_values: bool,
        upstream: Arc<[usize]>,
    ) -> Option<StatementStageSnapshot> {
        let state = self.state(observation_closed)?;
        let mut aggregation = Aggregation::default();
        let mut failed_tasks = Some(0u64);
        for record in &self.tasks {
            aggregation.accumulate(record, final_values, true);
            let failed = match (record.create, record.status.as_ref()) {
                (CreateEvidence::Rejected, _) => Some(0),
                (_, Some(status)) if status.state() == TaskState::Failed => Some(1),
                (_, Some(status)) if !final_values || status.is_terminal() => Some(0),
                _ => None,
            };
            failed_tasks = add(failed_tasks, failed);
        }
        Some(StatementStageSnapshot {
            stage: self.id,
            stage_id: self.output_number.to_string(),
            state,
            done: state.done(),
            scheduled: state != StatementStageState::Planned,
            nodes: aggregation.nodes(),
            failed_tasks,
            counters: aggregation.counters,
            upstream,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CreateEvidence {
    Uncertain,
    Accepted,
    Rejected,
}

#[derive(Clone, Default)]
enum TaskProfileObservation {
    #[default]
    Unobserved,
    Missing(StatementDetailMissingReason),
    Available(Arc<FinalTaskInfo>),
}

#[derive(Clone)]
struct TaskObservation {
    task: TaskIdentity,
    partition: u32,
    create: CreateEvidence,
    status: Option<Arc<TaskStatus>>,
    expected: bool,
    unavailable: bool,
    final_counters: Option<TaskFinalCounters>,
    profile: TaskProfileObservation,
}

impl TaskObservation {
    fn new(task: TaskIdentity, partition: u32) -> Self {
        Self {
            task,
            partition,
            create: CreateEvidence::Uncertain,
            status: None,
            expected: false,
            unavailable: false,
            final_counters: None,
            profile: TaskProfileObservation::Unobserved,
        }
    }

    fn counter_pending(&self) -> bool {
        self.create != CreateEvidence::Rejected
            && self.final_counters.is_none()
            && !self.unavailable
    }

    fn detail(&self, operator_pending: bool) -> StatementDetailTask {
        use StatementDetailMissingReason as Missing;
        let operators = match &self.profile {
            TaskProfileObservation::Available(info) => {
                StatementDetailOperators::Available(Arc::clone(info))
            }
            TaskProfileObservation::Missing(reason) => StatementDetailOperators::Missing(*reason),
            TaskProfileObservation::Unobserved => {
                let reason = if self.create == CreateEvidence::Rejected {
                    Missing::Unavailable
                } else if operator_pending {
                    Missing::Pending
                } else {
                    Missing::Lost
                };
                StatementDetailOperators::Missing(reason)
            }
        };
        StatementDetailTask {
            identity: self.task,
            partition: self.partition,
            acceptance: match self.create {
                CreateEvidence::Uncertain => None,
                CreateEvidence::Accepted => Some(StatementTaskAcceptance::Accepted),
                CreateEvidence::Rejected => Some(StatementTaskAcceptance::Rejected),
            },
            status: self.status.clone(),
            final_counters: self.final_counters,
            operators,
        }
    }

    fn operator_pending(&self, closed: bool) -> bool {
        self.create != CreateEvidence::Rejected
            && matches!(self.profile, TaskProfileObservation::Unobserved)
            && (self.final_counters.is_some() || (!closed && !self.unavailable))
    }

    fn observe_create(
        &mut self,
        evidence: CreateEvidence,
    ) -> Result<bool, StatementExecutionError> {
        if self.create == evidence {
            return Ok(false);
        }
        if self.create != CreateEvidence::Uncertain {
            return Err(StatementExecutionError::ConflictingCreate(self.task));
        }
        self.create = evidence;
        Ok(true)
    }

    fn observe_status(&mut self, status: Arc<TaskStatus>) -> Result<bool, StatementExecutionError> {
        if let Some(original) = &self.status {
            match status.version().cmp(&original.version()) {
                std::cmp::Ordering::Less => return Ok(false),
                std::cmp::Ordering::Equal if original == &status => return Ok(false),
                std::cmp::Ordering::Equal => {
                    return Err(StatementExecutionError::ConflictingStatus(self.task));
                }
                std::cmp::Ordering::Greater => {}
            }
        }
        if status.installed() || status.is_terminal() {
            self.observe_create(CreateEvidence::Accepted)?;
        }
        self.status = Some(status);
        Ok(true)
    }

    fn observe_final_counters(
        &mut self,
        receipt: TaskFinalCounters,
    ) -> Result<bool, StatementExecutionError> {
        if let Some(original) = self.final_counters {
            return if original == receipt {
                Ok(false)
            } else {
                Err(StatementExecutionError::ConflictingFinalCounters(self.task))
            };
        }
        self.observe_create(CreateEvidence::Accepted)?;
        self.final_counters = Some(receipt);
        Ok(true)
    }

    fn user_memory_reservation_bytes(&self) -> Option<u64> {
        if self.create == CreateEvidence::Rejected {
            return Some(0);
        }
        self.status.as_ref()?.resources().memory_reservation_bytes()
    }

    fn cumulative_memory(&self) -> (Option<f64>, Option<f64>) {
        let Some(status) = &self.status else {
            return (None, None);
        };
        let cumulative = status.resources().cumulative_user_memory_byte_millis();
        let failed = if status.state().is_failure() {
            cumulative
        } else {
            Some(0.0)
        };
        (cumulative, failed)
    }

    fn counters(&self, final_values: bool) -> TaskExecutionCounters {
        if self.create == CreateEvidence::Rejected {
            return TaskExecutionCounters::no_work();
        }
        if let Some(receipt) = self.final_counters {
            return receipt.final_counters();
        }
        if final_values {
            return TaskExecutionCounters::default();
        }
        self.status
            .as_deref()
            .and_then(TaskStatus::execution_counters)
            .unwrap_or_default()
    }
}

struct Aggregation {
    confirmed: BTreeSet<WorkerProcessId>,
    possible: BTreeSet<WorkerProcessId>,
    counters: TaskExecutionCounters,
}

impl Default for Aggregation {
    fn default() -> Self {
        Self {
            confirmed: BTreeSet::new(),
            possible: BTreeSet::new(),
            counters: TaskExecutionCounters::no_work(),
        }
    }
}

impl Aggregation {
    fn accumulate(&mut self, record: &TaskObservation, final_values: bool, include_rows: bool) {
        let backend = record.task.worker_process_id();
        match record.create {
            CreateEvidence::Accepted => {
                self.confirmed.insert(backend);
            }
            CreateEvidence::Uncertain => {
                self.possible.insert(backend);
            }
            CreateEvidence::Rejected => {}
        }
        let sum = &mut self.counters;
        let task = record.counters(final_values);
        sum.total_drivers = add(sum.total_drivers, task.total_drivers);
        sum.queued_drivers = add(sum.queued_drivers, task.queued_drivers);
        sum.running_drivers = add(sum.running_drivers, task.running_drivers);
        sum.completed_drivers = add(sum.completed_drivers, task.completed_drivers);
        sum.physical_input_bytes = add(sum.physical_input_bytes, task.physical_input_bytes);
        sum.internal_network_input_bytes = add(
            sum.internal_network_input_bytes,
            task.internal_network_input_bytes,
        );
        sum.physical_written_bytes = add(sum.physical_written_bytes, task.physical_written_bytes);
        sum.cpu_time_nanos = add(sum.cpu_time_nanos, task.cpu_time_nanos);
        sum.blocked_drivers = add(sum.blocked_drivers, task.blocked_drivers);
        sum.waiting_for_memory = match (sum.waiting_for_memory, task.waiting_for_memory) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        };
        sum.scheduled_nanos = add(sum.scheduled_nanos, task.scheduled_nanos);
        sum.physical_input_read_nanos = add(
            sum.physical_input_read_nanos,
            task.physical_input_read_nanos,
        );
        sum.physical_input_rows = add(sum.physical_input_rows, task.physical_input_rows);
        sum.internal_network_input_rows = add(
            sum.internal_network_input_rows,
            task.internal_network_input_rows,
        );
        sum.output_rows = add(sum.output_rows, task.output_rows);
        sum.output_bytes = add(sum.output_bytes, task.output_bytes);
        sum.written_rows = add(sum.written_rows, task.written_rows);
        sum.logical_written_bytes = add(sum.logical_written_bytes, task.logical_written_bytes);
        if include_rows {
            sum.processed_rows = add(sum.processed_rows, task.processed_rows);
            sum.processed_bytes = add(sum.processed_bytes, task.processed_bytes);
        }
    }

    fn nodes(&self) -> Option<u64> {
        self.possible
            .is_subset(&self.confirmed)
            .then(|| u64::try_from(self.confirmed.len()).ok())
            .flatten()
    }
}

/// FinalTaskInfo comes from the codec's bounded, exact-count vectors.
fn detail_plan_retention_bytes(plan: &StatementDetailPlan) -> Option<u64> {
    use super::execution_detail::{
        StatementDetailEdge, StatementDetailPlanInput, StatementDetailPlanNode,
        StatementDetailStagePlan,
    };
    use novarocks_scalar_types::owned_resources::layout::arc_layout;
    use std::alloc::Layout;

    let mut bytes = arc_layout(Layout::new::<StatementDetailPlan>())
        .ok()?
        .size();
    bytes = bytes.checked_add(
        Layout::array::<StatementDetailStagePlan>(plan.stages.len())
            .ok()?
            .size(),
    )?;
    bytes = bytes.checked_add(
        Layout::array::<StatementDetailEdge>(plan.edges.len())
            .ok()?
            .size(),
    )?;
    for stage in &plan.stages {
        bytes = bytes.checked_add(
            Layout::array::<StatementDetailPlanNode>(stage.nodes.len())
                .ok()?
                .size(),
        )?;
        for node in &stage.nodes {
            bytes = bytes.checked_add(
                Layout::array::<StatementDetailPlanInput>(node.inputs.len())
                    .ok()?
                    .size(),
            )?;
            if let Some(relation) = &node.relation {
                bytes = bytes.checked_add(relation.len())?;
            }
        }
    }
    u64::try_from(bytes).ok()
}

fn workers_retention_bytes(workers: &[StatementDetailWorker]) -> Option<u64> {
    let mut bytes = std::mem::size_of_val(workers);
    for worker in workers {
        bytes = bytes
            .checked_add(worker.node_id.len())?
            .checked_add(worker.data_endpoint.host().len())?;
    }
    u64::try_from(bytes).ok()
}

fn info_retention_bytes(info: &FinalTaskInfo) -> Option<u64> {
    use novarocks_execution_types::{OperatorCounter, OperatorStats, SAFE_DETAIL_MAX_BYTES};
    use novarocks_scalar_types::owned_resources::layout::arc_layout;
    use std::alloc::Layout;

    let mut bytes = arc_layout(Layout::new::<FinalTaskInfo>()).ok()?.size();
    bytes = bytes.checked_add(SAFE_DETAIL_MAX_BYTES)?;
    bytes = bytes.checked_add(
        Layout::array::<OperatorStats>(info.operator_stats().len())
            .ok()?
            .size(),
    )?;
    for operator in info.operator_stats() {
        bytes = bytes.checked_add(SAFE_DETAIL_MAX_BYTES)?;
        bytes = bytes.checked_add(
            Layout::array::<OperatorCounter>(operator.counters().len())
                .ok()?
                .size(),
        )?;
        for counter in operator.counters() {
            bytes = bytes.checked_add(counter.name().as_str().len())?;
        }
    }
    u64::try_from(bytes).ok()
}

fn add(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    left?.checked_add(right?)
}
impl novarocks_coordination::protocol_facts::StatementTasks for StatementExecutionWriter {
    type Observation = StatementTaskObservation;
    fn observation(
        identity: TaskIdentity,
        accepted: Option<bool>,
        status: Option<Arc<TaskStatus>>,
    ) -> Self::Observation {
        StatementTaskObservation {
            identity,
            status,
            acceptance: accepted.map(|accepted| {
                if accepted {
                    StatementTaskAcceptance::Accepted
                } else {
                    StatementTaskAcceptance::Rejected
                }
            }),
        }
    }
    fn observe_tasks(
        &self,
        changes: Vec<Self::Observation>,
    ) -> Result<(), novarocks_coordination::error::TaskExecutionError> {
        StatementExecutionWriter::observe_tasks(self, changes).map_err(|error| {
            novarocks_coordination::error::TaskExecutionError::Schedule(error.to_string())
        })
    }
}
