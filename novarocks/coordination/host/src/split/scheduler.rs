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

//! The per-round split-assignment scheduler.
//!
//! Each scan keeps the splits it has not placed yet. A split goes to the task
//! with the least outstanding weight among preferred targets with space,
//! or among all available targets if none of them can accept the split. Tasks are
//! sent to and sealed independently, with at most one update in flight each.
//! Every admitted task — including one that receives no work at all — is told
//! no-more-splits so it can finish.
//!
//! The writer owns the scheduler. It passes in verdicts and queue facts and
//! submits the updates that come back.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{
    MeasuredSplit, SplitAssignmentError, SplitCodec, SplitUpdateSource,
    scheduling::PlanNodeAssignmentState,
};
use crate::manifest::FragmentId;
use novarocks_attempt::split_delivery::{SplitDeliverySettlement, TaskSplitSnapshot};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::ConnectorReadWireEncoder;
use novarocks_coordination_types::ExecutionFailureInput;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::QueryId;
use novarocks_failure_types::SharedFailureCause;

#[cfg(novarocks_dev_controls)]
use super::window::{WindowDecision, WindowObserver, WindowSend};

mod affinity;
pub use affinity::SplitAffinityPolicy;
use affinity::{ScanAffinity, WorkerRankInput};

pub struct SplitDestination {
    pub task: novarocks_execution_types::TaskIdentity,
    pub node_id: novarocks_cluster_types::InstallationNodeId,
}
mod target;

use target::{Seal, TargetScan};

/// Splits nobody will send any more, in the containers they were held in.
pub type DiscardedSplits = Vec<VecDeque<MeasuredSplit>>;

/// Which scan of a plan a split source, its admitted tasks and its encoder
/// belong to.
///
/// A node id alone names a scan only while node ids are unique across a whole
/// plan. They are unique within a fragment, and a plan that numbers its nodes
/// per fragment -- every completed physical plan -- has one node 0 per
/// fragment, so keying by the node alone merges two scans into one entry and
/// hands one of them no work at all.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ScanNodeKey {
    fragment_id: FragmentId,
    plan_node_id: i32,
}

impl ScanNodeKey {
    pub const fn new(fragment_id: FragmentId, plan_node_id: i32) -> Self {
        Self {
            fragment_id,
            plan_node_id,
        }
    }

    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    /// The node id this scan carries inside its own fragment, which is what a
    /// task update names.
    pub const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }
}

impl fmt::Display for ScanNodeKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "fragment {} node {}",
            self.fragment_id, self.plan_node_id
        )
    }
}

/// Tells the jobs of one execution that its split assignment stopped. A job
/// that sees it closes its source instead of asking for more splits.
#[derive(Clone, Default)]
pub struct SplitAssignmentStop {
    stopped: Arc<AtomicBool>,
}

impl SplitAssignmentStop {
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// One admitted task this scheduler may assign work to.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AssignmentTarget {
    pub worker_index: usize,
    pub task_key: UniqueId,
}

#[derive(Clone, Debug)]
pub enum SplitAssignmentSchedulerError {
    DeferredOpen {
        scan: ScanNodeKey,
        cause: Arc<dyn std::error::Error + Send + Sync>,
        input: ExecutionFailureInput,
    },
    /// One original source's close author projected this fact before retiring
    /// its raw error/panic payload on the original protected job.
    SourceClose {
        scan: ScanNodeKey,
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::SafeDetail,
    },
    /// Neutral facts projected before the original enumeration job retires
    /// its raw Connector error or panic payload.
    SourceEnumeration {
        scan: ScanNodeKey,
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::SafeDetail,
    },
    /// The original executor refused or lost its worker. Preserve the same
    /// typed thread creation, source contract, or worker failure.
    Executor(novarocks_failure_types::SharedFailureCause),
    /// No admitted task exists for this plan node, so a split has nowhere to
    /// go. Failing closed is required: silently dropping it would produce a
    /// query that returns fewer rows than it should.
    NoAdmittedTask {
        scan: ScanNodeKey,
    },
    Assignment(SplitAssignmentError),
    Codec(SharedFailureCause),
    Transport {
        target: AssignmentTarget,
        detail: String,
    },
    Rejected {
        target: AssignmentTarget,
        reason: String,
        detail: String,
    },
    /// The connector's own enumeration failed. It is never retried blindly:
    /// re-enumerating could produce a different split set for the same pinned
    /// snapshot only if something is wrong, and silently continuing would drop
    /// work.
    SplitSource {
        /// Which scan failed, or none when the round itself did.
        scan: Option<ScanNodeKey>,
        detail: String,
    },
}

impl fmt::Display for SplitAssignmentSchedulerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeferredOpen { scan, cause, .. } => {
                write!(formatter, "opening split source at {scan}: {cause}")
            }
            Self::SourceEnumeration { scan, detail, .. } => write!(
                formatter,
                "enumerating split source at {scan}: {}",
                detail.as_str()
            ),
            Self::SourceClose { scan, detail, .. } => write!(
                formatter,
                "closing split source at {scan}: {}",
                detail.as_str()
            ),
            Self::Executor(cause) => write!(formatter, "split executor: {cause}"),
            Self::NoAdmittedTask { scan } => write!(
                formatter,
                "scan at {scan} has no admitted task to receive splits"
            ),
            Self::Codec(error) => write!(formatter, "{error}"),
            Self::Assignment(error) => write!(formatter, "{error}"),
            Self::Transport { target, detail } => write!(
                formatter,
                "task update to backend {} failed: {detail}",
                target.worker_index
            ),
            Self::Rejected {
                target,
                reason,
                detail,
            } => write!(
                formatter,
                "backend {} rejected a task update ({reason}): {detail}",
                target.worker_index
            ),
            Self::SplitSource { scan, detail } => match scan {
                Some(scan) => write!(
                    formatter,
                    "split enumeration for the scan at {scan} failed: {detail}"
                ),
                None => write!(formatter, "split assignment failed: {detail}"),
            },
        }
    }
}

impl std::error::Error for SplitAssignmentSchedulerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DeferredOpen { cause, .. } => Some(cause.as_ref()),
            Self::Executor(cause) => Some(cause),
            Self::Codec(cause) => Some(cause),
            _ => None,
        }
    }
}

impl SplitAssignmentSchedulerError {
    pub fn execution_failure(&self) -> Option<novarocks_coordination_types::ExecutionFailureInput> {
        use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};
        match self {
            Self::DeferredOpen { input, .. } => Some(input.clone()),
            Self::Codec(error) => {
                use novarocks_failure_types::FailureProjection;
                Some(ExecutionFailureInput::new(
                    error.failure_fact(),
                    novarocks_execution_types::SafeDetail::truncating(&error.to_string()),
                    ExecutionFailureSite::Coordinator,
                ))
            }
            Self::Executor(cause) => {
                use novarocks_failure_types::FailureProjection;
                Some(ExecutionFailureInput::new(
                    cause.failure_fact(),
                    novarocks_execution_types::SafeDetail::truncating(cause.detail()),
                    ExecutionFailureSite::Coordinator,
                ))
            }
            Self::SourceClose { fact, detail, .. }
            | Self::SourceEnumeration { fact, detail, .. } => Some(ExecutionFailureInput::new(
                *fact,
                detail.clone(),
                ExecutionFailureSite::Coordinator,
            )),
            _ => None,
        }
    }
}

impl From<SplitAssignmentError> for SplitAssignmentSchedulerError {
    fn from(error: SplitAssignmentError) -> Self {
        Self::Assignment(error)
    }
}

/// One scan's undelivered input, before any task was chosen for it.
struct ScanAssignment {
    /// Admitted tasks, frozen before the first round.
    targets: Vec<AssignmentTarget>,
    affinity: ScanAffinity,
    #[cfg(novarocks_dev_controls)]
    identities: Vec<novarocks_execution_types::TaskIdentity>,
    #[cfg(novarocks_dev_controls)]
    placed: u64,
    /// Enumerated splits that no target had room for yet.
    suffix: VecDeque<MeasuredSplit>,
    /// The source is exhausted and its close succeeded.
    source_ended: bool,
    /// Where the search for the lightest target starts, so ties rotate.
    next_target: usize,
}

impl ScanAssignment {
    fn is_exhausted(&self) -> bool {
        self.source_ended && self.suffix.is_empty()
    }
}

/// How far the splits of one scan got.
#[derive(Default)]
pub(super) struct ScanDelivery {
    pub(super) unplaced: bool,
    pub(super) enumerated: bool,
    pub(super) unsealed_tasks: u32,
}

struct InFlight {
    scan: ScanNodeKey,
    sealed: bool,
}

/// One task's scans share a single update slot.
#[derive(Default)]
struct TaskSplitState {
    scans: BTreeMap<ScanNodeKey, TargetScan>,
    /// Placed and not yet reported dequeued, over every scan of this task.
    outstanding_weight: u64,
    sequences: PlanNodeAssignmentState,
    in_flight: Option<InFlight>,
    /// The scan that sent last. The next update starts looking after it.
    last_sent: Option<ScanNodeKey>,
}

impl TaskSplitState {
    fn retire(&mut self, scan: ScanNodeKey, discarded: &mut DiscardedSplits) {
        let state = self.scans.get_mut(&scan).expect("frozen target scan");
        self.outstanding_weight -= state.retire(discarded);
    }

    fn retire_all(&mut self, discarded: &mut DiscardedSplits) {
        for state in self.scans.values_mut() {
            self.outstanding_weight -= state.retire(discarded);
        }
    }

    fn place(
        &mut self,
        scan: ScanNodeKey,
        split: MeasuredSplit,
    ) -> Result<&mut TargetScan, SplitAssignmentSchedulerError> {
        let state = self.scans.get_mut(&scan).expect("frozen target scan");
        self.outstanding_weight += state.place(split)?;
        Ok(state)
    }

    /// The next scan with something to send, after the one that sent last.
    fn next_to_send(
        &self,
        assignments: &BTreeMap<ScanNodeKey, ScanAssignment>,
    ) -> Option<ScanNodeKey> {
        use std::ops::Bound::{Excluded, Unbounded};
        let ready = |(scan, state): (&ScanNodeKey, &TargetScan)| {
            (state.is_needed()
                && state.latest.is_some()
                && (!state.pending().is_empty()
                    || (state.seal == Seal::Open && assignments[scan].is_exhausted())))
            .then_some(*scan)
        };
        let Some(last) = self.last_sent else {
            return self.scans.iter().find_map(ready);
        };
        self.scans
            .range((Excluded(last), Unbounded))
            .chain(self.scans.range(..=last))
            .find_map(ready)
    }
}

/// The admitted tasks that will read each connector scan node.
///
/// Derived from the schedule rather than from placed splits: with runtime
/// assignment every instance of a fragment that owns the scan node is a
/// legitimate destination, and deriving from placement would silently exclude
/// an instance that happened to receive nothing at planning time.
pub fn assignment_targets(
    placements_by_fragment: &BTreeMap<FragmentId, Vec<crate::placement::TaskPlacement>>,
    scan_nodes: &[(FragmentId, i32)],
) -> BTreeMap<ScanNodeKey, Vec<AssignmentTarget>> {
    let mut targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>> = BTreeMap::new();
    for &(fragment_id, plan_node_id) in scan_nodes {
        let Some(placements) = placements_by_fragment.get(&fragment_id) else {
            continue;
        };
        let entry = targets
            .entry(ScanNodeKey::new(fragment_id, plan_node_id))
            .or_default();
        for placement in placements {
            entry.push(AssignmentTarget {
                worker_index: placement.worker_index,
                task_key: placement.task_key,
            });
        }
    }
    targets
}

/// Freeze the original placement identity for each task before starting its source.
pub fn task_targets(
    targets: &BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
    tasks: &BTreeMap<UniqueId, SplitDestination>,
) -> BTreeMap<novarocks_execution_types::TaskIdentity, AssignmentTarget> {
    targets
        .values()
        .flatten()
        .map(|target| {
            let task = tasks
                .get(&target.task_key)
                .expect("every split target is a frozen Task");
            (task.task, target.clone())
        })
        .collect()
}

/// The coordinator-side scheduler for one execution round.
pub struct SplitAssignmentScheduler {
    codec: &'static dyn SplitCodec,
    execution_id: QueryExecutionId,
    scans: BTreeMap<ScanNodeKey, ScanAssignment>,
    tasks: BTreeMap<AssignmentTarget, TaskSplitState>,
    encoders: BTreeMap<ScanNodeKey, Arc<dyn ConnectorReadWireEncoder>>,
    discarded: DiscardedSplits,
    #[cfg(novarocks_dev_controls)]
    window: Option<Box<dyn WindowObserver>>,
}

impl SplitAssignmentScheduler {
    /// The source and scheduler must use the same wire size model.
    pub(super) fn codec(&self) -> &'static dyn SplitCodec {
        self.codec
    }

    pub fn new(
        codec: &'static dyn SplitCodec,
        execution_id: QueryExecutionId,
        targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        encoders: BTreeMap<ScanNodeKey, Arc<dyn ConnectorReadWireEncoder>>,
        policy: SplitAffinityPolicy,
        destinations: &BTreeMap<UniqueId, SplitDestination>,
    ) -> Self {
        let mut tasks = BTreeMap::<_, TaskSplitState>::new();
        for (scan, targets) in &targets {
            for target in targets {
                tasks
                    .entry(target.clone())
                    .or_default()
                    .scans
                    .insert(*scan, TargetScan::default());
            }
        }
        let scans = targets
            .into_iter()
            .map(|(scan, targets)| {
                let assignment = ScanAssignment {
                    #[cfg(novarocks_dev_controls)]
                    identities: targets
                        .iter()
                        .map(|target| destinations[&target.task_key].task)
                        .collect(),
                    #[cfg(novarocks_dev_controls)]
                    placed: 0,
                    affinity: ScanAffinity::new(
                        policy,
                        targets.iter().map(|target| {
                            let destination = &destinations[&target.task_key];
                            WorkerRankInput {
                                worker_process_id: destination.task.worker_process_id(),
                                node_id: destination.node_id.clone(),
                            }
                        }),
                    ),
                    next_target: first_target(execution_id.query_id(), scan, targets.len()),
                    targets,
                    suffix: VecDeque::new(),
                    source_ended: false,
                };
                (scan, assignment)
            })
            .collect();
        Self {
            codec,
            execution_id,
            scans,
            tasks,
            encoders,
            discarded: Vec::new(),
            #[cfg(novarocks_dev_controls)]
            window: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe_windows(&mut self, observer: Option<Box<dyn WindowObserver>>) {
        self.window = observer;
    }

    fn target_scans(&self, scan: ScanNodeKey) -> impl Iterator<Item = &TargetScan> {
        self.scans
            .get(&scan)
            .into_iter()
            .flat_map(|assignment| &assignment.targets)
            .map(move |target| &self.tasks[target].scans[&scan])
    }

    /// Whether every target of this scan confirmed its seal or stopped needing
    /// the scan.
    #[cfg(any(test, feature = "test-support"))]
    pub fn is_terminal_for(&self, scan: ScanNodeKey) -> bool {
        self.scans
            .get(&scan)
            .is_some_and(ScanAssignment::is_exhausted)
            && self.target_scans(scan).all(TargetScan::is_settled)
    }

    /// A closed queue stops only its own scan, even when other scans share the
    /// same task. A scan without targets keeps its demand and fails on arrival.
    pub fn has_demand(&self, scan: ScanNodeKey) -> bool {
        self.scans
            .get(&scan)
            .is_none_or(|assignment| assignment.targets.is_empty())
            || self.target_scans(scan).any(TargetScan::is_needed)
    }

    /// Whether the next batch of this scan may be requested. At most one batch
    /// waits with the scan while every window is full.
    pub fn can_fetch(&self, scan: ScanNodeKey) -> bool {
        self.has_demand(scan)
            && self
                .scans
                .get(&scan)
                .is_none_or(|assignment| assignment.suffix.is_empty() && !assignment.source_ended)
    }

    /// Whether some Task still needs this scan and not all of its splits were
    /// placed. A placed split counts even while its update waits to be sent.
    pub fn is_placing(&self, scan: ScanNodeKey) -> bool {
        self.has_demand(scan)
            && self
                .scans
                .get(&scan)
                .is_some_and(|assignment| !assignment.is_exhausted())
    }

    pub(super) fn delivery(&self, scan: ScanNodeKey) -> ScanDelivery {
        let Some(assignment) = self.scans.get(&scan) else {
            return ScanDelivery::default();
        };
        let unsealed = self
            .target_scans(scan)
            .filter(|target| !target.is_settled());
        ScanDelivery {
            unplaced: !assignment.suffix.is_empty(),
            enumerated: assignment.source_ended,
            unsealed_tasks: u32::try_from(unsealed.count()).unwrap_or(u32::MAX),
        }
    }

    pub fn start_empty_scope_delivery(
        &mut self,
        scan: ScanNodeKey,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        self.accept_batch(scan, Vec::new(), true)?;
        let query = self.execution_id.query_id();
        let attempt = self.execution_id.attempt_id();
        tracing::info!(
            marker = novarocks_observation_markers::MV_AGGREGATE_SCOPE_SCAN_SKIPPED,
            execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), attempt.get()),
            fragment_id = scan.fragment_id,
            plan_node_id = scan.plan_node_id,
            "the authorized empty scope skipped opening the scan"
        );
        Ok(())
    }

    /// Takes over one enumerated batch. `source_ended` means the source is
    /// exhausted and its close succeeded.
    pub fn accept_batch(
        &mut self,
        scan: ScanNodeKey,
        splits: Vec<MeasuredSplit>,
        source_ended: bool,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        let assignment = self
            .scans
            .get_mut(&scan)
            .filter(|assignment| !assignment.targets.is_empty())
            .ok_or(SplitAssignmentSchedulerError::NoAdmittedTask { scan })?;
        if assignment.source_ended {
            return Err(SplitAssignmentError::AlreadyTerminal {
                plan_node_id: scan.plan_node_id(),
            }
            .into());
        }
        assignment.suffix.extend(splits);
        assignment.source_ended = source_ended;
        Ok(())
    }

    /// Places what the scans hold and returns the updates to submit, at most
    /// one for each task without an unsettled update.
    pub fn advance(
        &mut self,
    ) -> Result<Vec<Arc<SplitUpdateSource>>, SplitAssignmentSchedulerError> {
        self.place_suffixes()?;
        let updates = self.issue_updates()?;
        #[cfg(novarocks_dev_controls)]
        self.report_pauses();
        Ok(updates)
    }

    /// Applies the final verdict of this task's one submitted update.
    pub fn settle(
        &mut self,
        target: &AssignmentTarget,
        settlement: SplitDeliverySettlement,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        let task = self.tasks.get_mut(target).expect("frozen target");
        let update = task.in_flight.take().expect("the submitted update");
        match settlement {
            SplitDeliverySettlement::Accepted(answer) if answer.no_demand => {
                task.retire(update.scan, &mut self.discarded);
            }
            SplitDeliverySettlement::Accepted(_) => {
                if update.sealed {
                    task.scans
                        .get_mut(&update.scan)
                        .expect("frozen target scan")
                        .seal = Seal::Confirmed;
                }
            }
            SplitDeliverySettlement::Rejected { reason, detail } => {
                return Err(SplitAssignmentSchedulerError::Rejected {
                    target: target.clone(),
                    reason,
                    detail,
                });
            }
            SplitDeliverySettlement::DestinationFinished(detail) => {
                tracing::debug!(
                    target = ?target,
                    detail = %detail,
                    "split delivery stopped for a destination that already finished"
                );
                task.retire_all(&mut self.discarded);
            }
            SplitDeliverySettlement::Local(detail) => {
                return Err(SplitAssignmentSchedulerError::Transport {
                    target: target.clone(),
                    detail,
                });
            }
        }
        Ok(())
    }

    /// Adopts one task's latest queue facts. They free window space and reveal
    /// scans the task stopped needing, even when nothing is outstanding.
    pub fn adopt(
        &mut self,
        target: &AssignmentTarget,
        progress: &TaskSplitSnapshot,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        #[cfg(novarocks_dev_controls)]
        if let Some(window) = &self.window {
            window.adopted(progress);
        }
        let Some(task) = self.tasks.get_mut(target) else {
            return Ok(());
        };
        if progress.terminal {
            task.retire_all(&mut self.discarded);
            return Ok(());
        }
        for (scan, state) in &mut task.scans {
            if !state.is_needed() {
                continue;
            }
            let queue = *progress
                .queues
                .iter()
                .find(|queue| queue.plan_node_id.get() == scan.plan_node_id())
                .ok_or_else(|| SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(*scan),
                    detail: "installed split target omitted a bound scan node".into(),
                })?;
            task.outstanding_weight -= if queue.closed {
                state.retire(&mut self.discarded)
            } else {
                state.release_through(queue.dequeued_through)
            };
            state.latest = Some((progress.clone(), queue));
        }
        Ok(())
    }

    /// Prefer the current range’s hosts, falling through to other targets
    /// when all preferred windows are full. A target whose update is
    /// unacknowledged stays eligible: the query needs it to finish anyway.
    fn place_suffixes(&mut self) -> Result<(), SplitAssignmentSchedulerError> {
        for (scan, assignment) in &mut self.scans {
            if assignment.suffix.is_empty() {
                continue;
            }
            let count = assignment.targets.len();
            let mut needed = false;
            // Placement only changes the entry it picks, so the weights are
            // read once here instead of once per split.
            let mut candidates = Vec::with_capacity(count);
            for (index, target) in assignment.targets.iter().enumerate() {
                let task = &self.tasks[target];
                let state = &task.scans[scan];
                needed |= state.is_needed();
                if state.is_needed() && state.has_room(self.codec.window_bytes()) {
                    candidates.push((task.outstanding_weight, index));
                }
            }
            if !needed {
                self.discarded.push(std::mem::take(&mut assignment.suffix));
                continue;
            }
            while let Some(head) = assignment.suffix.front() {
                let Some(position) = assignment.affinity.select(
                    head.remote_affinity_key(),
                    &candidates,
                    assignment.next_target,
                ) else {
                    break;
                };
                let index = candidates[position].1;
                #[cfg(novarocks_dev_controls)]
                if let Some(observer) = self.window.as_deref() {
                    let window_bytes = self.codec.window_bytes();
                    assignment.placed += 1;
                    observer.placement(super::window::SplitPlacement {
                        scan: *scan,
                        ordinal: assignment.placed,
                        catalog: head.catalog_name(),
                        key: head.remote_affinity_key(),
                        next: assignment.next_target,
                        chosen: index,
                        window_bytes,
                        targets: assignment
                            .targets
                            .iter()
                            .enumerate()
                            .map(|(i, target)| {
                                let task = &self.tasks[target];
                                let state = &task.scans[scan];
                                super::window::WindowTarget {
                                    node_id: assignment.affinity.worker(i).node_id.as_str(),
                                    task: assignment.identities[i],
                                    preferred: assignment.affinity.is_preferred(i),
                                    ready: state.is_needed() && state.has_room(window_bytes),
                                    needed: state.is_needed(),
                                    outstanding_weight: task.outstanding_weight,
                                    usage: state.usage(),
                                }
                            })
                            .collect(),
                    });
                }
                let split = assignment.suffix.pop_front().expect("nonempty suffix");
                let task = self
                    .tasks
                    .get_mut(&assignment.targets[index])
                    .expect("frozen target");
                let state = task.place(*scan, split)?;
                #[cfg(novarocks_dev_controls)]
                if std::mem::take(&mut state.pause_reported) {
                    observe_wait(
                        self.window.as_deref(),
                        novarocks_observation_markers::TASK_SPLIT_WINDOW_RESUME,
                        state,
                        assignment.suffix.len(),
                    );
                }
                if state.has_room(self.codec.window_bytes()) {
                    candidates[position].0 = task.outstanding_weight;
                } else {
                    candidates.swap_remove(position);
                }
                assignment.next_target = (index + 1) % count;
            }
        }
        Ok(())
    }

    /// Freezes one update for every task without an unsettled one. The window
    /// was already applied at placement, so only the message limit cuts a
    /// prefix.
    fn issue_updates(
        &mut self,
    ) -> Result<Vec<Arc<SplitUpdateSource>>, SplitAssignmentSchedulerError> {
        let mut updates = Vec::new();
        for task in self.tasks.values_mut() {
            if task.in_flight.is_some() {
                continue;
            }
            let Some(scan) = task.next_to_send(&self.scans) else {
                continue;
            };
            let node = scan.plan_node_id();
            let encoder = self.encoders.get(&scan).ok_or_else(|| {
                SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(scan),
                    detail: "missing exact connector read encoder".into(),
                }
            })?;
            let state = task.scans.get_mut(&scan).expect("frozen target scan");
            let (progress, queue) = state.latest.as_ref().expect("an installed target");
            let count = state.pending().len();
            let first = if count == 0 {
                0
            } else {
                task.sequences.preview(node, queue.received_through)?
            };
            first
                .checked_add(count as u64)
                .ok_or(SplitAssignmentError::SequenceOverflow { plan_node_id: node })?;
            let quote = self
                .codec
                .quote(
                    progress,
                    queue.plan_node_id,
                    first,
                    state.pending(),
                    self.scans[&scan].is_exhausted(),
                )
                .map_err(SplitAssignmentSchedulerError::Codec)?;
            #[cfg(novarocks_dev_controls)]
            if let Some(window) = &self.window {
                window.decided(
                    novarocks_observation_markers::TASK_SPLIT_WINDOW_SEND,
                    progress,
                    *queue,
                    &WindowDecision {
                        occupancy: state.occupancy(self.scans[&scan].suffix.len()),
                        send: Some(WindowSend::new(first, &quote, state.pending())),
                    },
                );
            }
            let (identity, node) = (progress.task, queue.plan_node_id);
            let sealed = quote.sealed;
            let offer = task.sequences.issue(node, first, quote.splits, sealed)?;
            let splits = state.issue(first, quote.splits);
            if sealed {
                state.seal = Seal::Sent;
            }
            updates.push(Arc::new(SplitUpdateSource::new(
                self.codec,
                identity,
                node,
                offer,
                splits,
                quote.assignment_bytes,
                Arc::clone(encoder),
            )));
            task.in_flight = Some(InFlight { scan, sealed });
            task.last_sent = Some(scan);
        }
        Ok(updates)
    }

    /// Reports each installed target that holds a suffix back, once per wait. A
    /// target can fill up before it is installed, so this checks every round.
    #[cfg(novarocks_dev_controls)]
    fn report_pauses(&mut self) {
        for (scan, assignment) in &self.scans {
            if assignment.suffix.is_empty() {
                continue;
            }
            for target in &assignment.targets {
                let state = self
                    .tasks
                    .get_mut(target)
                    .and_then(|task| task.scans.get_mut(scan))
                    .expect("frozen target scan");
                if state.pause_reported
                    || !state.is_needed()
                    || state.has_room(self.codec.window_bytes())
                    || state.latest.is_none()
                {
                    continue;
                }
                state.pause_reported = true;
                observe_wait(
                    self.window.as_deref(),
                    novarocks_observation_markers::TASK_SPLIT_WINDOW_PAUSE,
                    state,
                    assignment.suffix.len(),
                );
            }
        }
    }

    /// Gives up everything that has not left yet.
    pub fn stop(&mut self) {
        for assignment in self.scans.values_mut() {
            self.discarded.push(std::mem::take(&mut assignment.suffix));
        }
        for task in self.tasks.values_mut() {
            task.retire_all(&mut self.discarded);
        }
    }

    /// Splits that will not be sent. A caller with a deadline drops them
    /// elsewhere.
    pub fn take_discarded(&mut self) -> Option<DiscardedSplits> {
        self.discarded.retain(|splits| !splits.is_empty());
        (!self.discarded.is_empty()).then(|| std::mem::take(&mut self.discarded))
    }
}

/// Spreads the first split of small scans over the targets. Tasks are placed in
/// the same worker order for every query, so a fixed start would send every
/// single-split scan to one worker. The same query always starts at the same
/// target.
fn first_target(query: QueryId, scan: ScanNodeKey, targets: usize) -> usize {
    // SplitMix64 over the identities.
    let mixed = [
        query.high() as u64,
        query.low() as u64,
        u64::from(scan.fragment_id),
        scan.plan_node_id as u64,
    ]
    .into_iter()
    .fold(0u64, |state, word| {
        let mut value = (state ^ word).wrapping_add(0x9e3779b97f4a7c15);
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    });
    (mixed % targets.max(1) as u64) as usize
}

#[cfg(novarocks_dev_controls)]
fn observe_wait(
    window: Option<&dyn WindowObserver>,
    marker: &'static str,
    state: &TargetScan,
    suffix: usize,
) {
    let Some(window) = window else {
        return;
    };
    let (progress, queue) = state.latest.as_ref().expect("an installed target");
    window.decided(
        marker,
        progress,
        *queue,
        &WindowDecision {
            occupancy: state.occupancy(suffix),
            send: None,
        },
    );
}

#[cfg(any(test, feature = "test-support"))]
impl SplitAssignmentScheduler {
    pub fn start_at_first_target(&mut self) {
        for assignment in self.scans.values_mut() {
            assignment.next_target = 0;
        }
    }
    pub fn has_unsettled_update(&self) -> bool {
        self.tasks.values().any(|task| task.in_flight.is_some())
    }
    pub fn pending_count(&self, scan: ScanNodeKey) -> usize {
        self.scans[&scan].suffix.len()
    }
}
