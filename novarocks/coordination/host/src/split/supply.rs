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

use super::observation::{ScanObservation, SourceProgress, SupplyProgress, SupplyReporter};
use super::{
    AssignmentTarget, MeasuredSplit, ScanNodeKey, SplitAssignmentScheduler,
    SplitAssignmentSchedulerError, SplitAssignmentStop, SplitUpdateSource,
};
use novarocks_attempt::split_delivery::{SplitDeliverySettlement, TaskSplitSnapshot};
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    sync::Arc,
    task::Waker,
    time::Duration,
};
use tokio::sync::oneshot;

/// Counted by the split assignment, apart from the core's actions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SplitJobId(pub u64);

#[derive(Clone, Copy)]
pub enum SplitJob {
    Open,
    Fetch,
    /// Carries why the source is closed, for the log.
    Close(&'static str),
}

#[derive(Clone, Copy)]
pub struct SplitJobKind {
    pub scan: ScanNodeKey,
    pub job: SplitJob,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScopePresence {
    Present,
    Empty,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InitialSplitFeedbackWait {
    Pending,
    /// Every filter worth waiting for ended, the last one at this time.
    Ready {
        at: MonotonicInstant,
    },
    /// The build of each filter needs this scan first.
    IneligibleCycle,
    /// No filter of this scan reports here.
    NoFilter,
}

pub struct ScanAnswer {
    pub scan: ScanNodeKey,
    pub presence: Option<Result<ScopePresence, SplitAssignmentSchedulerError>>,
}

/// What one job hands back. A source is in here whenever it is still open.
pub enum SplitJobResult<P: SourceJobs> {
    /// The connector will use the waker it was given.
    NotReady(P::Opened),
    Batch {
        source: P::Opened,
        splits: Vec<MeasuredSplit>,
    },
    /// The source is exhausted and its close succeeded.
    Last {
        splits: Vec<MeasuredSplit>,
        profile: SplitSourceProfile,
    },
    Opened(P::Opened),
    /// Stopped before the connector was asked to open it.
    Unopened(P::Deferred),
    Failed {
        source: Option<P::Retired>,
        error: SplitAssignmentSchedulerError,
    },
    Closed(SourceClosed<P::CloseCause>),
    /// No thread was available to close it.
    Unclosed {
        source: Option<P::Retired>,
        error: P::Refusal,
    },
}

pub struct SourceClosed<C> {
    pub profile: SplitSourceProfile,
    pub error: Option<SourceCloseFailure<C>>,
}

pub struct SourceCloseFailure<C> {
    pub error: SplitAssignmentSchedulerError,
    pub cause: C,
}

impl<C> Default for SourceClosed<C> {
    fn default() -> Self {
        Self {
            profile: SplitSourceProfile::default(),
            error: None,
        }
    }
}

/// The preparation side binds one connector, its access and its feedback.
/// The writer decides when that same source may move to its next job.
pub trait SourceJobs: Send + Sized + 'static {
    type Opened: Send + 'static;
    type Deferred: Send + 'static;
    type Retired: Send + 'static;
    type Inquiry: Clone + Send + 'static;
    type CloseCause: Display + Send + 'static;
    type Refusal: Display + Send + 'static;
    fn retire_opened(source: Self::Opened) -> Self::Retired;
    fn retire_deferred(source: Self::Deferred) -> Self::Retired;
    /// Zero when the first batch has nothing to wait for.
    fn first_wait(source: &Self::Opened) -> Duration;
    /// The runtime filter bindings whose column this source prunes by.
    fn filter_targets(source: &Self::Opened) -> &BTreeSet<u32>;
    /// Runs on the writer, so it must not block or decode a filter.
    fn filters(source: &Self::Opened) -> InitialSplitFeedbackWait;
    #[cfg(novarocks_dev_controls)]
    fn observe_first_wait(source: &Self::Opened, outcome: &'static str);
    fn open(
        source: Self::Deferred,
        wanted: oneshot::Receiver<()>,
    ) -> impl Future<Output = SplitJobResult<Self>> + Send + 'static;
    fn fetch(
        &self,
        source: Self::Opened,
        codec: &'static dyn super::SplitCodec,
        stop: SplitAssignmentStop,
        waker: Waker,
    ) -> impl Future<Output = SplitJobResult<Self>> + Send + 'static;
    fn close(
        &self,
        source: Self::Retired,
    ) -> impl Future<Output = SplitJobResult<Self>> + Send + 'static;
}

pub trait SourceLaunch<P: SourceJobs> {
    fn waker(&self, scan: ScanNodeKey, id: SplitJobId) -> Waker;
    fn launch(
        &mut self,
        id: SplitJobId,
        scan: ScanNodeKey,
        job: SplitJob,
        work: impl Future<Output = SplitJobResult<P>> + Send + 'static,
    );
}

pub enum BoundSource<P: SourceJobs> {
    Opened(P::Opened),
    /// Opens only once its scan is known to have something to read.
    Deferred(P::Deferred, P::Inquiry),
}
pub type ProfileCallback = Box<dyn FnOnce(Option<SplitSourceProfile>) + Send>;
const STOPPED: &str = "the split assignment stopped";

pub type SchedulerResult = std::result::Result<(), SplitAssignmentSchedulerError>;

/// Moves forward only.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Dormant,
    Running { since: MonotonicInstant },
    Stopped,
}

enum SourceState<P: SourceJobs> {
    /// Waits to hear whether its scan has anything to read.
    Deferred(P::Deferred),
    /// Dropping `_wanted` gives the open up unless it already began.
    Opening {
        _wanted: oneshot::Sender<()>,
    },
    Idle(P::Opened),
    /// Nothing was ready. The connector will wake this job's identity.
    Parked {
        source: P::Opened,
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

/// For each scan, the scans whose splits must all be placed before it opens
/// its source or takes a batch.
pub type SplitOrder = BTreeMap<ScanNodeKey, BTreeSet<ScanNodeKey>>;

pub struct SplitSupply<P: SourceJobs> {
    execution: QueryExecutionId,
    scheduler: SplitAssignmentScheduler,
    targets: BTreeMap<TaskIdentity, AssignmentTarget>,
    sources: BTreeMap<ScanNodeKey, SourceState<P>>,
    /// Scans that have not reported yet whether they have rows.
    unreported: BTreeMap<ScanNodeKey, P::Inquiry>,
    /// The predecessors each held scan still waits for.
    held: SplitOrder,
    /// Scans whose first batch no longer waits for dynamic filters.
    released: BTreeSet<ScanNodeKey>,
    phase: Phase,
    stop: SplitAssignmentStop,
    /// Something happened that placement or sending may react to.
    changed: bool,
    blocking_io: P,
    next_job: u64,
    /// Sources given up, with the reason their close is reported under.
    retired: Vec<(ScanNodeKey, &'static str, P::Retired)>,
    /// Large or foreign values that must not drop on the coordination thread.
    discarded: Vec<Box<dyn Send>>,
    profile: SplitSourceProfile,
    profile_lost: bool,
    /// Where an EXPLAIN ANALYZE waits for the counters. Dropping it says that
    /// none will come.
    published: Option<ProfileCallback>,
    /// Where the statement's details and an EXPLAIN ANALYZE read the waits.
    reporter: Option<SupplyReporter>,
}

impl<P: SourceJobs> SplitSupply<P> {
    pub fn new(
        execution: QueryExecutionId,
        scheduler: SplitAssignmentScheduler,
        targets: BTreeMap<TaskIdentity, AssignmentTarget>,
        scans: BTreeMap<ScanNodeKey, BoundSource<P>>,
        predecessors: SplitOrder,
        blocking_io: P,
        published: Option<ProfileCallback>,
    ) -> Self {
        let mut unreported = BTreeMap::new();
        let sources = scans
            .into_iter()
            .map(|(scan, source)| {
                let state = match source {
                    BoundSource::Opened(source) => SourceState::Idle(source),
                    BoundSource::Deferred(source, inquiry) => {
                        unreported.insert(scan, inquiry);
                        SourceState::Deferred(source)
                    }
                };
                (scan, state)
            })
            .collect();
        Self {
            execution,
            scheduler,
            targets,
            sources,
            unreported,
            held: predecessors,
            released: BTreeSet::new(),
            blocking_io,
            phase: Phase::Dormant,
            stop: SplitAssignmentStop::default(),
            changed: false,

            next_job: 1,
            retired: Vec::new(),
            discarded: Vec::new(),
            profile: SplitSourceProfile::default(),
            profile_lost: false,
            published,
            reporter: None,
        }
    }

    pub fn with_observation(mut self, observation: Arc<ScanObservation>) -> Self {
        let scans = self.sources.keys().copied();
        let reporter = SupplyReporter::new(observation, scans, &self.held);
        for (scan, state) in &self.sources {
            match state {
                SourceState::Idle(source) => report_open::<P>(&reporter, *scan, source),
                SourceState::Deferred(_) => reporter.required_scope(*scan, None),
                _ => {}
            }
        }
        self.reporter = Some(reporter);
        self
    }

    const fn is_running(&self) -> bool {
        matches!(self.phase, Phase::Running { .. })
    }

    /// Follows the core's condition. Once withdrawn it never comes back.
    pub fn permit(&mut self, allowed: bool, now: MonotonicInstant) {
        match (self.phase, allowed) {
            (Phase::Dormant, true) => {
                self.phase = Phase::Running { since: now };
                if let Some(reporter) = &self.reporter {
                    reporter.started(now);
                }
                self.changed = true;
            }
            (Phase::Running { .. }, false) => self.stop(),
            _ => {}
        }
    }

    /// Gives up everything that did not leave yet. Running jobs see the flag
    /// and close their sources themselves.
    pub fn stop(&mut self) {
        if self.phase == Phase::Stopped {
            return;
        }
        self.phase = Phase::Stopped;
        if let Some(reporter) = &self.reporter {
            reporter.stopped();
        }
        self.stop.stop();
        self.scheduler.stop();
        for (scan, state) in &mut self.sources {
            retire(*scan, state, STOPPED, &mut self.retired);
        }
    }

    pub fn settle(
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

    pub fn adopt(&mut self, progress: &TaskSplitSnapshot) -> SchedulerResult {
        let Some(target) = self.targets.get(&progress.task) else {
            return Ok(());
        };
        self.changed = true;
        self.scheduler.adopt(target, progress)
    }

    /// The scans a feedback admission can still open or skip.
    pub fn open_inquiries(&self) -> Vec<P::Inquiry> {
        self.unreported.values().cloned().collect()
    }

    pub fn answer(&mut self, answers: Vec<ScanAnswer>) -> SchedulerResult {
        if self.phase == Phase::Stopped {
            return Ok(());
        }
        for ScanAnswer { scan, presence } in answers {
            if !self.unreported.contains_key(&scan) {
                continue;
            }
            let presence = match presence {
                None => continue,
                Some(Err(cause)) => return Err(cause),
                Some(Ok(presence)) => presence,
            };
            self.unreported.remove(&scan);
            if let Some(reporter) = &self.reporter {
                reporter.required_scope(scan, Some(presence));
            }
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

    /// When a first wait expires. A held scan is looked at again once its
    /// predecessors are placed, so its own deadline wakes nobody.
    pub fn next_deadline(&self) -> Option<MonotonicInstant> {
        let Phase::Running { since } = self.phase else {
            return None;
        };
        self.sources
            .iter()
            .filter_map(|(scan, state)| match state {
                SourceState::Idle(source)
                    if !self.released.contains(scan) && !self.held.contains_key(scan) =>
                {
                    Some(since.saturating_add(P::first_wait(source)))
                }
                _ => None,
            })
            .min()
    }

    pub fn wake(&mut self, scan: ScanNodeKey, job: SplitJobId) {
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
    pub fn finish(
        &mut self,
        id: SplitJobId,
        job: SplitJobKind,
        result: SplitJobResult<P>,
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
        let mut keep = |source: P::Opened, parked: bool| {
            if !running {
                self.retired.push((scan, STOPPED, P::retire_opened(source)));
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
                if let Some(reporter) = &self.reporter {
                    report_open::<P>(reporter, scan, &source);
                }
                keep(source, false);
                return Ok(());
            }
            SplitJobResult::Batch { source, splits } => {
                keep(source, false);
                (splits, false)
            }
            SplitJobResult::Last { splits, profile } => {
                add_profile(&mut self.profile, profile);
                (splits, true)
            }
            SplitJobResult::Unopened(source) => {
                self.retired
                    .push((scan, STOPPED, P::retire_deferred(source)));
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
    pub fn lost(&mut self, job: SplitJobKind) -> bool {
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

    fn closed(
        &mut self,
        scan: ScanNodeKey,
        reason: &'static str,
        closed: SourceClosed<P::CloseCause>,
    ) {
        add_profile(&mut self.profile, closed.profile);
        if let Some(failure) = closed.error {
            self.report_close(
                scan,
                reason,
                &format_args!("{}: {}", failure.error, failure.cause),
            );
        }
    }

    /// The statement keeps only a fact and a short text of this error.
    pub fn report_failure(&self, error: &SplitAssignmentSchedulerError) {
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
    pub fn advance(
        &mut self,
    ) -> std::result::Result<Vec<Arc<SplitUpdateSource>>, SplitAssignmentSchedulerError> {
        if !std::mem::take(&mut self.changed) || !self.is_running() {
            return Ok(Vec::new());
        }
        self.scheduler.advance()
    }

    pub fn take_discarded(&mut self) -> Option<Vec<Box<dyn Send>>> {
        if let Some(splits) = self.scheduler.take_discarded() {
            self.discarded.push(Box::new(splits));
        }
        (!self.discarded.is_empty()).then(|| std::mem::take(&mut self.discarded))
    }

    /// The first batch waits until every useful filter ended, but no longer
    /// than asked. An outcome accepted at the deadline came too late to be
    /// waited for. Its domain still applies to the batch.
    fn first_wait_over(&mut self, scan: ScanNodeKey, now: MonotonicInstant) -> bool {
        let Phase::Running { since } = self.phase else {
            return false;
        };
        if self.released.contains(&scan) {
            return true;
        }
        let Some(SourceState::Idle(source)) = self.sources.get(&scan) else {
            return false;
        };
        let limit = P::first_wait(source);
        if !limit.is_zero() {
            let deadline = since.saturating_add(limit);
            let _outcome = match P::filters(source) {
                InitialSplitFeedbackWait::Ready { at } if at < deadline => "ready",
                InitialSplitFeedbackWait::IneligibleCycle => "cycle_skip",
                InitialSplitFeedbackWait::NoFilter => "no_filter",
                _ if now.has_reached(deadline) => "deadline_elapsed",
                _ => return false,
            };
            #[cfg(novarocks_dev_controls)]
            P::observe_first_wait(source, _outcome);
        }
        self.released.insert(scan);
        true
    }

    /// Looks at all predecessors before any source moves, so the order of the
    /// scans never costs a successor a turn.
    fn release_successors(&mut self, now: MonotonicInstant) {
        let (scheduler, reporter) = (&self.scheduler, &self.reporter);
        self.held.retain(|scan, builds| {
            let before = builds.len();
            builds.retain(|build| scheduler.is_placing(*build));
            if let Some(reporter) = reporter
                && builds.len() != before
            {
                reporter.builds(*scan, builds, now);
            }
            !builds.is_empty()
        });
    }

    /// Runs at the end of a turn, when every source has settled in a state.
    fn report_progress(&mut self, now: MonotonicInstant) {
        let Some(reporter) = &mut self.reporter else {
            return;
        };
        for (scan, state) in &self.sources {
            let source = match state {
                SourceState::Deferred(_) => SourceProgress::Unopened,
                SourceState::Opening { .. } => SourceProgress::Opening,
                SourceState::Idle(_) => SourceProgress::Idle,
                SourceState::Parked { .. } => SourceProgress::NotReady,
                SourceState::Running { .. } => SourceProgress::Fetching,
                SourceState::Done => SourceProgress::Closed,
            };
            let delivery = self.scheduler.delivery(*scan);
            let progress = SupplyProgress {
                source,
                unplaced: delivery.unplaced,
                enumerated: delivery.enumerated,
                unsealed_tasks: delivery.unsealed_tasks,
            };
            reporter.progress(*scan, progress, now);
        }
    }

    /// Starts at most one job for every source that can move.
    pub fn start_jobs(&mut self, now: MonotonicInstant, launcher: &mut impl SourceLaunch<P>) {
        if self.is_running() {
            self.release_successors(now);
            for scan in self.sources.keys().copied().collect::<Vec<_>>() {
                self.start_source(scan, now, launcher);
            }
        }
        for (scan, reason, source) in std::mem::take(&mut self.retired) {
            let work = self.blocking_io.close(source);
            let id = self.issue_job();
            launcher.launch(id, scan, SplitJob::Close(reason), work);
        }
        self.report_progress(now);
    }

    fn start_source(
        &mut self,
        scan: ScanNodeKey,
        now: MonotonicInstant,
        launcher: &mut impl SourceLaunch<P>,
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
        if self.held.contains_key(&scan) {
            return;
        }
        let ready = match &self.sources[&scan] {
            SourceState::Deferred(_) => !self.unreported.contains_key(&scan),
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
                let work = P::open(source, given_up);
                launcher.launch(id, scan, SplitJob::Open, work);
            }
            SourceState::Idle(source) => {
                *state = SourceState::Running {
                    job: id,
                    woken: false,
                };
                let work = self.blocking_io.fetch(
                    source,
                    self.scheduler.codec(),
                    self.stop.clone(),
                    launcher.waker(scan, id),
                );
                launcher.launch(id, scan, SplitJob::Fetch, work);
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
    pub fn publish_profile(&mut self, jobs_exited: bool) {
        let settled = jobs_exited
            && self.retired.is_empty()
            && self
                .sources
                .values()
                .all(|state| matches!(state, SourceState::Done));
        let Some(reader) = self.published.take_if(|_| settled) else {
            return;
        };
        reader((!self.profile_lost).then_some(self.profile));
    }

    /// Closes the sources of an execution that never started.
    pub async fn close_unstarted(mut self) {
        drop(self.published.take());
        self.stop();
        for (scan, reason, source) in std::mem::take(&mut self.retired) {
            let result = self.blocking_io.close(source).await;
            let job = SplitJobKind {
                scan,
                job: SplitJob::Close(reason),
            };
            let _ = self.finish(SplitJobId(0), job, result);
        }
    }
}

fn report_open<P: SourceJobs>(reporter: &SupplyReporter, scan: ScanNodeKey, source: &P::Opened) {
    reporter.opened(
        scan,
        P::first_wait(source),
        P::filter_targets(source).clone(),
    );
}

/// Moves an unused source to the ones being closed. A job's source comes back
/// with its result.
fn retire<P: SourceJobs>(
    scan: ScanNodeKey,
    state: &mut SourceState<P>,
    reason: &'static str,
    retired: &mut Vec<(ScanNodeKey, &'static str, P::Retired)>,
) {
    if matches!(state, SourceState::Running { .. }) {
        return;
    }
    let source = match std::mem::replace(state, SourceState::Done) {
        SourceState::Deferred(source) => P::retire_deferred(source),
        SourceState::Idle(source) | SourceState::Parked { source, .. } => P::retire_opened(source),
        SourceState::Opening { .. } | SourceState::Running { .. } | SourceState::Done => return,
    };
    retired.push((scan, reason, source));
}

fn add_profile(total: &mut SplitSourceProfile, profile: SplitSourceProfile) {
    let SplitSourceProfile {
        manifests_selected,
        manifests_pruned_static,
        manifests_pruned_dynamic,
        files_considered,
        files_pruned,
        files_expanded,
        splits_emitted,
    } = profile;
    for (total, count) in [
        (&mut total.manifests_selected, manifests_selected),
        (&mut total.manifests_pruned_static, manifests_pruned_static),
        (
            &mut total.manifests_pruned_dynamic,
            manifests_pruned_dynamic,
        ),
        (&mut total.files_considered, files_considered),
        (&mut total.files_pruned, files_pruned),
        (&mut total.files_expanded, files_expanded),
        (&mut total.splits_emitted, splits_emitted),
    ] {
        *total = total.saturating_add(count);
    }
}
