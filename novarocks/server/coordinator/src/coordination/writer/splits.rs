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
//! Split assignment of one execution, driven by its writer.
//!
//! Each scan's source is in exactly one state. Jobs take the source with them
//! and bring it back, so no lock or lending mark is needed.
// Design: ADR-0399 (docs/adr/ADR-0399-let-the-execution-writer-own-split-assignment.md)

use super::super::{
    jobs::{JobKey, Request, Running, SplitJob, SplitJobId, SplitJobKind, Work},
    message::{Message, Sender},
};
use super::*;
use crate::{
    query_execution::{
        attempt_initialization::{DeferredRoundSplitSource, ScopePresence},
        connector_domain::SplitUpdateSource,
        split_assignment::{
            AssignmentTarget, ScanNodeKey, SplitAssignmentScheduler, SplitAssignmentSchedulerError,
            SplitAssignmentStop,
            source::{self, OwnedSource, RetiredSource, SourceClosed, SplitJobResult},
        },
        split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    runtime_filter::{
        feedback::InitialSplitFeedbackWait,
        scan_inquiry::{ScanAnswer, ScanInquiry},
    },
    task_execution::{
        blocking_io::ConnectorBlockingIoSupervisor,
        profile_diagnostics::{ProfileSplitDiagnostic, ProfileSplitDiagnosticMissing},
    },
};
use novarocks_attempt::split_delivery::{SplitDeliverySettlement, TaskSplitSnapshot};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::{task::Wake, time::Duration};
use tokio::sync::oneshot;

const STOPPED: &str = "the split assignment stopped";

pub(super) type SchedulerResult = std::result::Result<(), SplitAssignmentSchedulerError>;

/// Moves forward only.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Dormant,
    Running { since: MonotonicInstant },
    Stopped,
}

enum SourceState {
    /// Waits to hear whether its scan has anything to read.
    Deferred(Box<DeferredRoundSplitSource>),
    /// Dropping `_wanted` gives the open up unless it already began.
    Opening {
        _wanted: oneshot::Sender<()>,
    },
    Idle(OwnedSource),
    /// Nothing was ready. The connector will wake this job's identity.
    Parked {
        source: OwnedSource,
        job: SplitJobId,
    },
    /// A job has the source. The wake may arrive before its answer does.
    Running {
        job: SplitJobId,
        woken: bool,
    },
    /// Closed, being closed, or never needed.
    Done,
}

/// Whether the first batch still waits for dynamic filters.
struct FirstWait {
    inquiry: ScanInquiry,
    feedback: InitialSplitFeedbackWait,
    /// Unknown until the scan has reported whether it has rows.
    presence_pending: bool,
    over: bool,
}

pub(crate) struct SplitSupply {
    execution: QueryExecutionId,
    scheduler: SplitAssignmentScheduler,
    targets: BTreeMap<TaskIdentity, AssignmentTarget>,
    sources: BTreeMap<ScanNodeKey, SourceState>,
    waits: BTreeMap<ScanNodeKey, FirstWait>,
    wait_cap: Duration,
    phase: Phase,
    stop: SplitAssignmentStop,
    /// Something happened that placement or sending may react to.
    changed: bool,
    blocking_io: ConnectorBlockingIoSupervisor,
    next_job: u64,
    /// Sources given up, with the reason their close is reported under.
    retired: Vec<(ScanNodeKey, &'static str, RetiredSource)>,
    /// Large or foreign values that must not drop on the coordination thread.
    discarded: Vec<Box<dyn Send>>,
    profile: SplitSourceProfile,
    profile_lost: bool,
    /// Where an EXPLAIN ANALYZE waits for the counters. Dropping it says that
    /// none will come.
    published: Option<oneshot::Sender<ProfileSplitDiagnostic>>,
}

impl SplitSupply {
    pub(crate) fn prepare(
        execution: QueryExecutionId,
        mut plan: RoundSplitAssignmentPlan,
        tasks: BTreeMap<UniqueId, TaskIdentity>,
        runtime: &CoordinatorDataRuntime,
        published: Option<oneshot::Sender<ProfileSplitDiagnostic>>,
    ) -> Self {
        let (opened, deferred) = plan.take_sources();
        let targets = plan.take_targets();
        let encoders = opened
            .iter()
            .map(|source| (source.scan(), source.encoder()))
            .chain(
                deferred
                    .iter()
                    .map(|(scan, source)| (*scan, source.encoder())),
            )
            .collect();
        let waits = opened
            .iter()
            .map(|source| (source.inquiry(), source.feedback()))
            .chain(
                deferred
                    .values()
                    .map(|source| (source.inquiry(), source.feedback())),
            )
            .map(|(inquiry, feedback)| {
                let wait = FirstWait {
                    feedback: inquiry.wait(feedback),
                    presence_pending: inquiry.asks_presence(),
                    over: false,
                    inquiry,
                };
                (wait.inquiry.scan(), wait)
            })
            .collect();
        let by_task = targets
            .values()
            .flatten()
            .map(|target| {
                let task = tasks
                    .get(&target.task_key)
                    .expect("every split target is a frozen Task");
                (*task, target.clone())
            })
            .collect();
        let scheduler = SplitAssignmentScheduler::new(execution, targets, encoders);
        #[cfg(novarocks_dev_controls)]
        let scheduler = {
            let mut scheduler = scheduler;
            scheduler.observe_windows(
                crate::query_execution::split_assignment::WindowObserver::granted(runtime),
            );
            scheduler
        };
        Self {
            execution,
            scheduler,
            targets: by_task,
            sources: opened
                .into_iter()
                .map(|source| (source.scan(), SourceState::Idle(source)))
                .chain(
                    deferred
                        .into_iter()
                        .map(|(scan, source)| (scan, SourceState::Deferred(source))),
                )
                .collect(),
            waits,
            wait_cap: plan.first_wait_cap(),
            phase: Phase::Dormant,
            stop: SplitAssignmentStop::default(),
            changed: false,
            blocking_io: runtime.connector_blocking_io().clone(),
            next_job: 1,
            retired: Vec::new(),
            discarded: Vec::new(),
            profile: SplitSourceProfile::default(),
            profile_lost: false,
            published,
        }
    }

    const fn is_running(&self) -> bool {
        matches!(self.phase, Phase::Running { .. })
    }

    /// Follows the core's condition. Once withdrawn it never comes back.
    pub(super) fn permit(&mut self, allowed: bool, now: MonotonicInstant) {
        match (self.phase, allowed) {
            (Phase::Dormant, true) => {
                self.phase = Phase::Running { since: now };
                self.changed = true;
            }
            (Phase::Running { .. }, false) => self.stop(),
            _ => {}
        }
    }

    /// Gives up everything that did not leave yet. Running jobs see the flag
    /// and close their sources themselves.
    pub(crate) fn stop(&mut self) {
        if self.phase == Phase::Stopped {
            return;
        }
        self.phase = Phase::Stopped;
        self.stop.stop();
        self.scheduler.stop();
        for (scan, state) in &mut self.sources {
            retire(*scan, state, STOPPED, &mut self.retired);
        }
    }

    pub(super) fn settle(
        &mut self,
        task: TaskIdentity,
        settlement: SplitDeliverySettlement,
    ) -> SchedulerResult {
        if !self.is_running() {
            return Ok(());
        }
        self.changed = true;
        self.scheduler.settle(&self.targets[&task], settlement)
    }

    pub(super) fn adopt(&mut self, progress: &TaskSplitSnapshot) -> SchedulerResult {
        let Some(target) = self.targets.get(&progress.task) else {
            return Ok(());
        };
        self.changed = true;
        self.scheduler.adopt(target, progress)
    }

    /// Everything a feedback admission can still resolve, including scans
    /// whose source is not open yet.
    pub(super) fn open_inquiries(&self) -> Vec<ScanInquiry> {
        self.waits
            .values()
            .filter(|wait| {
                wait.presence_pending
                    || (!wait.over && wait.feedback == InitialSplitFeedbackWait::Pending)
            })
            .map(|wait| wait.inquiry.clone())
            .collect()
    }

    pub(super) fn answer(&mut self, answers: Vec<ScanAnswer>) -> SchedulerResult {
        if self.phase == Phase::Stopped {
            return Ok(());
        }
        for ScanAnswer {
            scan,
            wait,
            presence,
        } in answers
        {
            let first = self.waits.get_mut(&scan).expect("an inquired scan");
            if first.feedback == InitialSplitFeedbackWait::Pending {
                first.feedback = wait;
            }
            if !first.presence_pending {
                continue;
            }
            let presence = match presence {
                None => continue,
                Some(Err(cause)) => {
                    return Err(SplitAssignmentSchedulerError::DeferredOpen { scan, cause });
                }
                Some(Ok(presence)) => presence,
            };
            first.presence_pending = false;
            if presence == ScopePresence::Empty {
                let state = self.sources.get_mut(&scan).expect("a deferred scan");
                retire(
                    scan,
                    state,
                    "the scan has nothing to read",
                    &mut self.retired,
                );
                self.changed = true;
                self.scheduler.start_empty_scope_delivery(scan)?;
            }
        }
        Ok(())
    }

    /// An expired wait of a source nothing else holds back.
    pub(super) fn next_deadline(&self) -> Option<MonotonicInstant> {
        let Phase::Running { since } = self.phase else {
            return None;
        };
        self.sources
            .iter()
            .filter_map(|(scan, state)| match state {
                SourceState::Idle(source) if !self.waits[scan].over => {
                    Some(since.saturating_add(source.first_wait().min(self.wait_cap)))
                }
                _ => None,
            })
            .min()
    }

    pub(super) fn wake(&mut self, scan: ScanNodeKey, job: SplitJobId) {
        let Some(state) = self.sources.get_mut(&scan) else {
            return;
        };
        match state {
            SourceState::Running {
                job: running,
                woken,
            } if *running == job => *woken = true,
            SourceState::Parked { job: parked, .. } if *parked == job => {
                let SourceState::Parked { source, .. } =
                    std::mem::replace(state, SourceState::Done)
                else {
                    unreachable!()
                };
                *state = SourceState::Idle(source);
            }
            // An earlier registration of the same source.
            _ => {}
        }
    }

    /// Takes a job's result. The source is stored before its splits are
    /// looked at, so an error here never loses it.
    pub(in crate::coordination) fn finish(
        &mut self,
        id: SplitJobId,
        job: SplitJobKind,
        result: SplitJobResult,
    ) -> SchedulerResult {
        let scan = job.scan;
        if let SplitJob::Close(reason) = job.job {
            match result {
                SplitJobResult::Closed(closed) => self.closed(scan, reason, closed),
                SplitJobResult::Unclosed { source, error } => {
                    self.profile_lost = true;
                    self.report_close(scan, reason, &error);
                    self.discarded.push(Box::new(source));
                }
                SplitJobResult::Failed { error, .. } => {
                    self.profile_lost = true;
                    self.report_close(scan, reason, &error);
                }
                _ => unreachable!("a close job only closes its source"),
            }
            return Ok(());
        }
        let running = self.is_running();
        let state = self.sources.get_mut(&scan).expect("the job's source");
        let woken = matches!(state, SourceState::Running { woken: true, .. });
        *state = SourceState::Done;
        let mut keep = |source: OwnedSource, parked: bool| {
            if !running {
                self.retired
                    .push((scan, STOPPED, RetiredSource::Opened(source)));
            } else if parked {
                *state = SourceState::Parked { source, job: id };
            } else {
                *state = SourceState::Idle(source);
            }
        };
        let (splits, ended) = match result {
            SplitJobResult::NotReady(source) => {
                keep(source, !woken);
                return Ok(());
            }
            SplitJobResult::Opened(source) => {
                keep(source, false);
                return Ok(());
            }
            SplitJobResult::Batch { source, splits } => {
                keep(source, false);
                (splits, false)
            }
            SplitJobResult::Last { splits, profile } => {
                source::add_profile(&mut self.profile, profile);
                (splits, true)
            }
            SplitJobResult::Unopened(source) => {
                self.retired
                    .push((scan, STOPPED, RetiredSource::Unopened(source)));
                return Ok(());
            }
            SplitJobResult::Closed(closed) => {
                self.closed(scan, STOPPED, closed);
                return Ok(());
            }
            SplitJobResult::Failed { source, error } => {
                match source {
                    Some(source) => {
                        self.retired
                            .push((scan, "its last connector call failed", source));
                    }
                    None => self.profile_lost = true,
                }
                if running && self.scheduler.has_demand(scan) {
                    return Err(error);
                }
                tracing::warn!(
                    execution = ?self.execution,
                    %scan,
                    %error,
                    "A split source call failed after its scan stopped needing splits"
                );
                return Ok(());
            }
            SplitJobResult::Unclosed { .. } => {
                unreachable!("only a close job reports an unclosed source")
            }
        };
        if !running {
            self.discarded.push(Box::new(splits));
            return Ok(());
        }
        self.changed = true;
        self.scheduler.accept_batch(scan, splits, ended)
    }

    /// The job's task ended without a result, taking its source along.
    pub(in crate::coordination) fn lost(&mut self, job: SplitJobKind) -> bool {
        self.profile_lost = true;
        if let SplitJob::Close(reason) = job.job {
            self.report_close(job.scan, reason, &"the close job returned no result");
            return false;
        }
        self.sources.insert(job.scan, SourceState::Done);
        tracing::warn!(
            execution = ?self.execution,
            scan = %job.scan,
            "A split source call ended without returning its source"
        );
        self.is_running()
    }

    fn closed(&mut self, scan: ScanNodeKey, reason: &'static str, closed: SourceClosed) {
        source::add_profile(&mut self.profile, closed.profile);
        if let Some(failure) = closed.error {
            self.report_close(
                scan,
                reason,
                &format_args!("{}: {}", failure.error, failure.cause),
            );
        }
    }

    /// The statement keeps only a fact and a short text of this error.
    pub(super) fn report_failure(&self, error: &SplitAssignmentSchedulerError) {
        tracing::warn!(
            execution = ?self.execution,
            %error,
            "Split assignment failed the query"
        );
    }

    fn report_close(&self, scan: ScanNodeKey, reason: &str, error: &dyn std::fmt::Display) {
        tracing::warn!(
            execution = ?self.execution,
            %scan,
            reason,
            %error,
            "Closing a split source failed"
        );
    }

    /// Places new splits and returns the updates to submit.
    pub(super) fn advance(
        &mut self,
    ) -> std::result::Result<Vec<Arc<SplitUpdateSource>>, SplitAssignmentSchedulerError> {
        if !std::mem::take(&mut self.changed) || !self.is_running() {
            return Ok(Vec::new());
        }
        self.scheduler.advance()
    }

    pub(in crate::coordination) fn take_discarded(&mut self) -> Option<Vec<Box<dyn Send>>> {
        if let Some(splits) = self.scheduler.take_discarded() {
            self.discarded.push(Box::new(splits));
        }
        (!self.discarded.is_empty()).then(|| std::mem::take(&mut self.discarded))
    }

    /// The first batch waits for useful filters, but no longer than asked.
    fn first_wait_over(&mut self, scan: ScanNodeKey, now: MonotonicInstant) -> bool {
        let Phase::Running { since } = self.phase else {
            return false;
        };
        let wait = self.waits.get_mut(&scan).expect("every source has a wait");
        if wait.over {
            return true;
        }
        let Some(SourceState::Idle(source)) = self.sources.get(&scan) else {
            return false;
        };
        let limit = source.first_wait().min(self.wait_cap);
        let expired = now.has_reached(since.saturating_add(limit));
        wait.over = expired
            || wait.inquiry.is_unfiltered()
            || wait.feedback != InitialSplitFeedbackWait::Pending;
        #[cfg(novarocks_dev_controls)]
        if wait.over && !limit.is_zero() && !wait.inquiry.is_unfiltered() {
            source.observe_first_wait(match wait.feedback {
                _ if expired => "deadline_elapsed",
                InitialSplitFeedbackWait::Ready => "ready",
                InitialSplitFeedbackWait::IneligibleCycle => "cycle_skip",
                InitialSplitFeedbackWait::Pending => unreachable!("the wait is still on"),
            });
        }
        wait.over
    }

    /// Starts at most one job for every source that can move.
    pub(in crate::coordination) fn start_jobs(
        &mut self,
        now: MonotonicInstant,
        jobs: &mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
        output: &mut VecDeque<Request>,
        sender: &Arc<Sender>,
    ) {
        if self.is_running() {
            for scan in self.sources.keys().copied().collect::<Vec<_>>() {
                self.start_source(scan, now, jobs, output, sender);
            }
        }
        for (scan, reason, source) in std::mem::take(&mut self.retired) {
            let work = source::close(self.blocking_io.clone(), source);
            let id = self.issue_job();
            launch(
                id,
                scan,
                SplitJob::Close(reason),
                work,
                jobs,
                output,
                sender,
            );
        }
    }

    fn start_source(
        &mut self,
        scan: ScanNodeKey,
        now: MonotonicInstant,
        jobs: &mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
        output: &mut VecDeque<Request>,
        sender: &Arc<Sender>,
    ) {
        if !self.scheduler.has_demand(scan) {
            let state = self.sources.get_mut(&scan).expect("a listed scan");
            retire(
                scan,
                state,
                "no Task needs the scan any more",
                &mut self.retired,
            );
            return;
        }
        let ready = match &self.sources[&scan] {
            SourceState::Deferred(_) => !self.waits[&scan].presence_pending,
            SourceState::Idle(_) => {
                self.first_wait_over(scan, now) && self.scheduler.can_fetch(scan)
            }
            _ => false,
        };
        if !ready {
            return;
        }
        let id = self.issue_job();
        let state = self.sources.get_mut(&scan).expect("a listed scan");
        match std::mem::replace(state, SourceState::Done) {
            SourceState::Deferred(source) => {
                let (wanted, given_up) = oneshot::channel();
                *state = SourceState::Opening { _wanted: wanted };
                let work = source::open(source, given_up);
                launch(id, scan, SplitJob::Open, work, jobs, output, sender);
            }
            SourceState::Idle(source) => {
                *state = SourceState::Running {
                    job: id,
                    woken: false,
                };
                let ready = Arc::new(SourceReady {
                    sender: sender.clone(),
                    scan,
                    job: id,
                });
                let work = source::fetch(
                    self.blocking_io.clone(),
                    source,
                    self.stop.clone(),
                    ready.into(),
                );
                launch(id, scan, SplitJob::Fetch, work, jobs, output, sender);
            }
            _ => unreachable!("only a waiting source starts a job"),
        }
    }

    fn issue_job(&mut self) -> SplitJobId {
        let id = SplitJobId(self.next_job);
        self.next_job += 1;
        id
    }

    /// Hands over the counters of every source, once none is open.
    pub(super) fn publish_profile(&mut self, jobs_exited: bool) {
        let settled = jobs_exited
            && self.retired.is_empty()
            && self
                .sources
                .values()
                .all(|state| matches!(state, SourceState::Done));
        let Some(reader) = self.published.take_if(|_| settled) else {
            return;
        };
        let observation = if self.profile_lost {
            ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::Failed)
        } else {
            ProfileSplitDiagnostic::Available(self.profile)
        };
        // The collector may have finished without it.
        let _ = reader.send(observation);
    }

    /// Closes the sources of an execution that never started.
    pub(crate) async fn close_unstarted(mut self) {
        drop(self.published.take());
        self.stop();
        for (scan, reason, source) in std::mem::take(&mut self.retired) {
            let result = source::close(self.blocking_io.clone(), source).await;
            let job = SplitJobKind {
                scan,
                job: SplitJob::Close(reason),
            };
            let _ = self.finish(SplitJobId(0), job, result);
        }
    }
}

/// Moves an unused source to the ones being closed. A job's source comes back
/// with its result.
fn retire(
    scan: ScanNodeKey,
    state: &mut SourceState,
    reason: &'static str,
    retired: &mut Vec<(ScanNodeKey, &'static str, RetiredSource)>,
) {
    if matches!(state, SourceState::Running { .. }) {
        return;
    }
    let source = match std::mem::replace(state, SourceState::Done) {
        SourceState::Deferred(source) => RetiredSource::Unopened(source),
        SourceState::Idle(source) | SourceState::Parked { source, .. } => {
            RetiredSource::Opened(source)
        }
        SourceState::Opening { .. } | SourceState::Running { .. } | SourceState::Done => return,
    };
    retired.push((scan, reason, source));
}

fn launch(
    id: SplitJobId,
    scan: ScanNodeKey,
    job: SplitJob,
    work: impl Future<Output = SplitJobResult> + Send + 'static,
    jobs: &mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
    output: &mut VecDeque<Request>,
    sender: &Arc<Sender>,
) {
    jobs.insert(id, Running::new(SplitJobKind { scan, job }));
    let sender = sender.clone();
    output.push_back(Request {
        key: JobKey::Split(id),
        control: false,
        closing: matches!(job, SplitJob::Close(_)),
        work: Work::Future(Box::pin(async move {
            let result = work.await;
            sender.emit(Message::Split(id, Box::new(result)));
        })),
    });
}

/// A connector may wake more than once and long after the source moved on.
struct SourceReady {
    sender: Arc<Sender>,
    scan: ScanNodeKey,
    job: SplitJobId,
}

impl Wake for SourceReady {
    fn wake(self: Arc<Self>) {
        self.sender.emit(Message::SplitWake(self.scan, self.job));
    }
}
