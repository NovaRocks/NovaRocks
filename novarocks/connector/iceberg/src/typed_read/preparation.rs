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

//! Speculative Iceberg data input. Metadata decisions stay on the scan CPU;
//! the shared range service remains the only owner of physical read dispatch.

use std::sync::{Arc, Mutex};

use futures::FutureExt;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPreparationControl, ConnectorPreparationProgress,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureEvidence, FailureProjection};
use novarocks_fs::{
    BoundFile, FileCancellation, FileIoJob, FileRangeBinding, FileRangeClass, FileRangeControl,
    FileRangeStart, FileReadContext, FileReadRange, PreparedFileInput,
};
use tokio::sync::Notify;

use crate::file_reader::map_file_error;

pub(super) struct PlannedInput {
    pub file: BoundFile,
    pub range: FileReadRange,
}

type Planner =
    dyn Fn(FileReadContext) -> Result<Option<PlannedInput>, ConnectorError> + Send + Sync;

enum Phase {
    New,
    Planned(Option<Box<PlannedInput>>),
    Reading,
    Ready,
    Failed,
    Stopped,
}

struct State {
    generation: u64,
    phase: Phase,
    paused: bool,
    active_jobs: usize,
    /// The service allocates exactly this requested capacity before dispatch.
    reserved_bytes: u64,
    ready_input: Option<PreparedFileInput>,
    present_input: Option<PreparedFileInput>,
    failure: Option<ConnectorError>,
    cancellation: Option<FileCancellation>,
    request_control: Option<FileRangeControl>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            generation: 0,
            phase: Phase::New,
            paused: false,
            active_jobs: 0,
            reserved_bytes: 0,
            ready_input: None,
            present_input: None,
            failure: None,
            cancellation: None,
            request_control: None,
        }
    }
}

/// The watcher ended without completing its body.
#[derive(Debug)]
enum PreparationWatcherFailure {
    Join(tokio::task::JoinError),
    SpawnPanicked(String),
}
impl PreparationWatcherFailure {
    fn into_connector_error(self) -> ConnectorError {
        let kind = match &self {
            Self::Join(error) if error.is_cancelled() => ConnectorErrorKind::Cancelled,
            Self::Join(_) | Self::SpawnPanicked(_) => ConnectorErrorKind::Internal,
        };
        ConnectorError::from_domain(kind, self)
    }
}
impl std::fmt::Display for PreparationWatcherFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Join(error) => write!(f, "preparation watcher did not complete: {error}"),
            Self::SpawnPanicked(detail) => {
                write!(f, "preparation watcher spawn panicked: {detail}")
            }
        }
    }
}
impl std::error::Error for PreparationWatcherFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Join(error) => Some(error),
            Self::SpawnPanicked(_) => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for PreparationWatcherFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::Join(_) => 184,
            Self::SpawnPanicked(_) => 185,
        };
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// Join the outcomes of several drained scopes. The caller drops the error of
/// a scope that only observed its stop, so any other error goes first.
pub(super) fn first_exit_error(
    outcomes: impl IntoIterator<Item = Result<(), ConnectorError>>,
) -> Result<(), ConnectorError> {
    let observed_stop = |error: &ConnectorError| {
        error.failure_fact().evidence() == FailureEvidence::StopObservation
    };
    let mut first: Option<ConnectorError> = None;
    for error in outcomes.into_iter().filter_map(Result::err) {
        let secondary = match &mut first {
            None => {
                first = Some(error);
                continue;
            }
            Some(kept) if observed_stop(kept) && !observed_stop(&error) => {
                std::mem::replace(kept, error)
            }
            Some(_) => error,
        };
        tracing::warn!(error = %secondary, "another read-ahead scope also failed to exit cleanly");
    }
    first.map_or(Ok(()), Err)
}

enum Watcher {
    Idle,
    Spawning,
    Running(FileIoJob),
}
struct WatcherSlot {
    watcher: Watcher,
    /// Kept after a failed exit, so every wait observes the same error.
    outcome: Result<(), ConnectorError>,
}
struct WatcherWake(Arc<Notify>);
impl std::task::Wake for WatcherWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_waiters();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_waiters();
    }
}
#[cfg(test)]
type BooleanObservationHook = Arc<dyn Fn(bool) + Send + Sync>;
#[cfg(test)]
type PreparedInputDropHook = Arc<dyn Fn(&PreparedFileInput) + Send + Sync>;

struct Shared {
    state: Mutex<State>,
    watcher: Mutex<WatcherSlot>,
    changed: Arc<Notify>,
    join_wake: Arc<WatcherWake>,
    #[cfg(test)]
    before_watcher_return: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_result_publication: Mutex<Option<BooleanObservationHook>>,
    #[cfg(test)]
    before_result_transaction: Mutex<Option<BooleanObservationHook>>,
    #[cfg(test)]
    before_unused_input_drop: Mutex<Option<PreparedInputDropHook>>,
    #[cfg(test)]
    after_unused_input_drop: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Shared {
    #[cfg(test)]
    fn new() -> Arc<Self> {
        Self::new_with_state(State::default())
    }
    fn new_with_state(state: State) -> Arc<Self> {
        let changed = Arc::new(Notify::new());
        Arc::new(Self {
            state: Mutex::new(state),
            watcher: Mutex::new(WatcherSlot {
                watcher: Watcher::Idle,
                outcome: Ok(()),
            }),
            changed: changed.clone(),
            join_wake: Arc::new(WatcherWake(changed)),
            #[cfg(test)]
            before_watcher_return: Mutex::new(None),
            #[cfg(test)]
            before_result_publication: Mutex::new(None),
            #[cfg(test)]
            before_result_transaction: Mutex::new(None),
            #[cfg(test)]
            before_unused_input_drop: Mutex::new(None),
            #[cfg(test)]
            after_unused_input_drop: Mutex::new(None),
        })
    }
    fn watcher_lock(&self) -> std::sync::MutexGuard<'_, WatcherSlot> {
        self.watcher.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn install_watcher(&self) {
        let mut slot = self.watcher_lock();
        assert!(matches!(slot.watcher, Watcher::Idle) && slot.outcome.is_ok());
        slot.watcher = Watcher::Spawning;
    }

    /// The watcher no longer runs, whether it completed, was refused, was
    /// cancelled or panicked. Its input went with it.
    fn watcher_exited(&self, outcome: Result<(), ConnectorError>) {
        {
            let mut slot = self.watcher_lock();
            slot.watcher = Watcher::Idle;
            slot.outcome = outcome;
        }
        {
            let mut state = self.lock();
            state.active_jobs = state.active_jobs.saturating_sub(1);
            state.reserved_bytes = 0;
        }
        self.changed.notify_waiters();
    }
    fn spawn_watcher(
        &self,
        spawner: &dyn novarocks_fs::FileIoSpawner,
        body: novarocks_fs::FileIoFuture,
    ) {
        // Without this boundary a panicking spawner would leave the slot in
        // Spawning, and every later wait would never end.
        let spawned =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| spawner.spawn(body)));
        match spawned {
            Ok(Ok(task)) => {
                self.watcher_lock().watcher = Watcher::Running(task);
                self.changed.notify_waiters();
            }
            Ok(Err(error)) => {
                let error = map_file_error(error);
                {
                    let mut state = self.lock();
                    if !matches!(state.phase, Phase::Stopped) {
                        state.failure.get_or_insert(error);
                        state.phase = Phase::Failed;
                    }
                }
                self.watcher_exited(Ok(()));
            }
            Err(payload) => {
                let detail = payload
                    .downcast_ref::<&str>()
                    .map(|detail| (*detail).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "opaque panic payload".to_owned());
                self.watcher_exited(Err(
                    PreparationWatcherFailure::SpawnPanicked(detail).into_connector_error()
                ));
            }
        }
    }
    fn poll_watcher(&self) -> std::task::Poll<Result<(), ConnectorError>> {
        let joined = {
            let mut slot = self.watcher_lock();
            match &mut slot.watcher {
                Watcher::Idle => return std::task::Poll::Ready(slot.outcome.clone()),
                Watcher::Spawning => return std::task::Poll::Pending,
                Watcher::Running(task) => {
                    let waker = std::task::Waker::from(self.join_wake.clone());
                    std::task::ready!(task.poll_drain(&mut std::task::Context::from_waker(&waker)))
                }
            }
        };
        let outcome =
            joined.map_err(|error| PreparationWatcherFailure::Join(error).into_connector_error());
        self.watcher_exited(outcome.clone());
        std::task::Poll::Ready(outcome)
    }
    fn reap_finished_watcher(&self) {
        let ready =
            matches!(&self.watcher_lock().watcher, Watcher::Running(task) if task.is_finished());
        if ready {
            let _ = self.poll_watcher();
        }
    }
    fn watcher_is_exited(&self) -> bool {
        self.reap_finished_watcher();
        matches!(self.watcher_lock().watcher, Watcher::Idle)
    }
}

#[derive(Default)]
struct GroupState {
    epoch: u64,
    paused: bool,
    stopped: bool,
    reclaim_epoch: u64,
    held_input: Option<PreparedFileInput>,
    controls: Vec<Arc<dyn ConnectorPreparationControl>>,
    /// Exit error of a candidate that already left `controls`.
    retired_error: Option<ConnectorError>,
}

/// Stable control for the lifetime of one active source. A row-group candidate
/// can retire while its physical request is still draining; replacing the
/// candidate never makes those bytes disappear from the source's B ledger.
pub(super) struct SuccessorPreparationGroup {
    state: Mutex<GroupState>,
    changed: Notify,
}

impl SuccessorPreparationGroup {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(GroupState::default()),
            changed: Notify::new(),
        }
    }

    pub fn add(&self, control: Arc<dyn ConnectorPreparationControl>) {
        let mut drained = Vec::new();
        for entry in self.controls() {
            if !entry.is_drained() {
                continue;
            }
            // A drained scope answers at once.
            let outcome = entry.wait_drained().now_or_never();
            if let Some(outcome) = outcome {
                drained.push((entry, outcome));
            }
        }
        let (retired, stopped, paused) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let old = std::mem::take(&mut state.controls);
            let mut retired = Vec::new();
            for entry in old {
                match drained.iter().find(|(done, _)| Arc::ptr_eq(done, &entry)) {
                    Some((_, outcome)) => {
                        let kept = state.retired_error.take().map_or(Ok(()), Err);
                        state.retired_error = first_exit_error([kept, outcome.clone()]).err();
                        retired.push(entry);
                    }
                    None => state.controls.push(entry),
                }
            }
            state.controls.push(control.clone());
            state.epoch = state.epoch.wrapping_add(1);
            (retired, state.stopped, state.paused)
        };
        drop(retired);
        if stopped {
            control.request_stop();
        } else if paused {
            control.request_pause();
        }
        self.changed.notify_waiters();
    }

    pub fn reclaim_epoch(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .reclaim_epoch
    }

    pub fn hold_input(&self, input: PreparedFileInput) {
        let retired = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .held_input
            .replace(input);
        drop(retired);
    }

    pub fn take_input(&self) -> Option<PreparedFileInput> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .held_input
            .take()
    }

    pub fn input(&self) -> Option<PreparedFileInput> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .held_input
            .clone()
    }

    pub fn undrained_candidate_count(&self) -> usize {
        self.controls()
            .iter()
            .filter(|control| !control.is_drained())
            .count()
    }

    fn controls(&self) -> Vec<Arc<dyn ConnectorPreparationControl>> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .controls
            .clone()
    }
}

impl ConnectorPreparationControl for SuccessorPreparationGroup {
    fn request_pause(&self) {
        let controls = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.paused = true;
            state.controls.clone()
        };
        for control in controls {
            control.request_pause();
        }
    }

    fn request_resume(&self) {
        let controls = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.paused = false;
            state.controls.clone()
        };
        for control in controls {
            control.request_resume();
        }
    }

    fn request_reclaim(&self) {
        let (held, controls) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.reclaim_epoch = state.reclaim_epoch.wrapping_add(1);
            state.epoch = state.epoch.wrapping_add(1);
            (state.held_input.take(), state.controls.clone())
        };
        drop(held);
        for control in controls {
            control.request_reclaim();
        }
        self.changed.notify_waiters();
    }

    fn request_stop(&self) {
        let (held, controls) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.stopped = true;
            state.epoch = state.epoch.wrapping_add(1);
            (state.held_input.take(), state.controls.clone())
        };
        drop(held);
        for control in controls {
            control.request_stop();
        }
        self.changed.notify_waiters();
    }

    fn retained_input_bytes(&self) -> u64 {
        let (held, controls) = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (
                state
                    .held_input
                    .as_ref()
                    .map_or(0, |input| input.retained_backing_capacity() as u64),
                state.controls.clone(),
            )
        };
        controls.iter().fold(held, |sum, control| {
            sum.saturating_add(control.retained_input_bytes())
        })
    }

    fn is_drained(&self) -> bool {
        self.controls().iter().all(|control| control.is_drained())
    }

    fn wait_drained(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ConnectorError>> + Send + '_>>
    {
        Box::pin(async move {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let (epoch, controls) = {
                    let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    (state.epoch, state.controls.clone())
                };
                let joined = futures::future::join_all(
                    controls.iter().map(|control| control.wait_drained()),
                );
                tokio::pin!(joined);
                tokio::select! {
                    outcomes = &mut joined => {
                        let retired = {
                            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                            if state.epoch != epoch { continue; }
                            state.retired_error.clone().map_or(Ok(()), Err)
                        };
                        return first_exit_error(std::iter::once(retired).chain(outcomes));
                    }
                    _ = &mut changed => {},
                }
            }
        })
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn publish_job(&self, generation: u64, result: Result<PreparedFileInput, ConnectorError>) {
        let (mut input, mut failure) = match result {
            Ok(input) => (Some(input), None),
            Err(error) => (None, Some(error)),
        };
        #[cfg(test)]
        {
            // Observation only: never authorizes publication. A concurrent
            // stop/reclaim must still win at the one transaction below.
            let observed_current = {
                let state = self.lock();
                state.generation == generation && !matches!(state.phase, Phase::Stopped)
            };
            let hook = self.before_result_transaction.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(observed_current);
            }
        }
        let (retired_control, retired_phase, retired_ready) = {
            let mut state = self.lock();
            let current = state.generation == generation && !matches!(state.phase, Phase::Stopped);
            let mut retired_control = None;
            let mut retired_phase = None;
            let mut retired_ready = None;
            if current {
                retired_control = state.request_control.take();
                if failure.is_some() || state.failure.is_some() {
                    if state.failure.is_none() {
                        state.failure = failure.take();
                    }
                    retired_phase = Some(std::mem::replace(&mut state.phase, Phase::Failed));
                    // An unused successful input may still need destruction.
                    // Keep its original reservation until the real watcher join.
                } else {
                    retired_ready = state
                        .ready_input
                        .replace(input.take().expect("successful prepared input"));
                    retired_phase = Some(std::mem::replace(&mut state.phase, Phase::Ready));
                    // Move responsibility to the exact ready backing. If an
                    // older holder was replaced, its exit remains in this job.
                    state.reserved_bytes = retired_ready
                        .as_ref()
                        .map_or(0, |input| input.retained_backing_capacity() as u64);
                }
            } else if !matches!(state.phase, Phase::Stopped)
                && failure
                    .as_ref()
                    .is_some_and(|error| error.kind() != ConnectorErrorKind::Cancelled)
            {
                // Reclaim invalidates generation, not an already observed
                // non-cancellation I/O verdict. Stop does not resurrect it.
                if state.failure.is_none() {
                    state.failure = failure.take();
                }
                retired_phase = Some(std::mem::replace(&mut state.phase, Phase::Failed));
            }
            (retired_control, retired_phase, retired_ready)
        };
        // No actual holder or rich source is destroyed under the state lock.
        drop(retired_control);
        drop(retired_phase);
        drop(retired_ready);
        #[cfg(test)]
        if let Some(input) = &input {
            let hook = self.before_unused_input_drop.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(input);
            }
        }
        drop(input);
        #[cfg(test)]
        {
            let hook = self.after_unused_input_drop.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        drop(failure);
        self.changed.notify_waiters();
    }
}

impl ConnectorPreparationControl for Shared {
    fn request_pause(&self) {
        let control = {
            let mut state = self.lock();
            state.paused = true;
            state.request_control.clone()
        };
        if let Some(control) = control {
            control.request_pause();
        }
    }

    fn request_resume(&self) {
        let control = {
            let mut state = self.lock();
            state.paused = false;
            state.request_control.clone()
        };
        if let Some(control) = control {
            control.request_resume();
        }
        self.changed.notify_waiters();
    }

    fn request_reclaim(&self) {
        let (cancel, control, ready, present, retired_phase) = {
            let mut state = self.lock();
            state.generation = state.generation.wrapping_add(1);
            let retired_phase = if matches!(state.phase, Phase::Failed) {
                None
            } else {
                Some(std::mem::replace(&mut state.phase, Phase::New))
            };
            if state.active_jobs == 0 {
                state.reserved_bytes = 0;
            }
            (
                state.cancellation.take(),
                state.request_control.take(),
                state.ready_input.take(),
                state.present_input.take(),
                retired_phase,
            )
        };
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        drop(control);
        drop(ready);
        drop(present);
        drop(retired_phase);
        self.changed.notify_waiters();
    }

    fn request_stop(&self) {
        let (cancel, control, ready, present, failure, retired_phase) = {
            let mut state = self.lock();
            state.generation = state.generation.wrapping_add(1);
            let retired_phase = std::mem::replace(&mut state.phase, Phase::Stopped);
            if state.active_jobs == 0 {
                state.reserved_bytes = 0;
            }
            (
                state.cancellation.take(),
                state.request_control.take(),
                state.ready_input.take(),
                state.present_input.take(),
                state.failure.take(),
                retired_phase,
            )
        };
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        drop(control);
        drop(ready);
        drop(present);
        drop(failure);
        drop(retired_phase);
        self.changed.notify_waiters();
    }

    fn retained_input_bytes(&self) -> u64 {
        let state = self.lock();
        state
            .reserved_bytes
            .saturating_add(
                state
                    .present_input
                    .as_ref()
                    .map_or(0, |input| input.retained_backing_capacity() as u64),
            )
            .saturating_add(
                state
                    .ready_input
                    .as_ref()
                    .map_or(0, |input| input.retained_backing_capacity() as u64),
            )
    }

    fn is_drained(&self) -> bool {
        if !self.watcher_is_exited() {
            return false;
        }
        let state = self.lock();
        state.active_jobs == 0 && state.reserved_bytes == 0
    }

    fn wait_drained(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ConnectorError>> + Send + '_>>
    {
        Box::pin(async move {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                match self.poll_watcher() {
                    std::task::Poll::Ready(outcome) if self.is_drained() => return outcome,
                    _ => notified.await,
                }
            }
        })
    }
}

/// One bounded candidate. Reclaim discards its input without affecting the
/// active source and allows the same immutable planner to re-arm later.
pub(super) struct PreparedRangeCandidate {
    context: FileReadContext,
    range: FileRangeBinding,
    planner: Arc<Planner>,
    allow_partial: bool,
    shared: Arc<Shared>,
}

impl PreparedRangeCandidate {
    pub fn new(context: FileReadContext, planner: Arc<Planner>) -> Option<Self> {
        Self::new_with_present(context, planner, None, true)
    }

    pub fn new_with_present(
        context: FileReadContext,
        planner: Arc<Planner>,
        present_input: Option<PreparedFileInput>,
        allow_partial: bool,
    ) -> Option<Self> {
        let state = State {
            present_input,
            ..State::default()
        };
        Some(Self {
            range: context.range.clone()?,
            context,
            planner,
            allow_partial,
            shared: Shared::new_with_state(state),
        })
    }

    pub fn control(&self) -> Arc<dyn ConnectorPreparationControl> {
        Arc::clone(&self.shared) as Arc<dyn ConnectorPreparationControl>
    }

    pub fn advance(
        &mut self,
        remaining_input_bytes: u64,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        self.shared.reap_finished_watcher();
        // A watcher that failed to complete publishes no result. The active read
        // still fetches this input itself, and the scope's exit reports the error.
        if self.shared.watcher_lock().outcome.is_err() {
            return Ok(ConnectorPreparationProgress::Deferred);
        }
        let mut state = self.shared.lock();
        if state.paused || state.active_jobs > 0 && matches!(state.phase, Phase::New) {
            return Ok(ConnectorPreparationProgress::Pending);
        }
        match &state.phase {
            Phase::New => {
                let mut context = self.context.clone();
                context.cancellation = self.context.cancellation.child();
                let generation = state.generation;
                drop(state);
                let planned = (self.planner)(context);
                let mut state = self.shared.lock();
                if state.generation != generation || matches!(state.phase, Phase::Stopped) {
                    drop(state);
                    drop(planned);
                    return Ok(ConnectorPreparationProgress::Deferred);
                }
                match planned {
                    Ok(planned) => state.phase = Phase::Planned(planned.map(Box::new)),
                    Err(error) => {
                        state.failure = Some(error);
                        state.phase = Phase::Failed;
                    }
                }
                Ok(ConnectorPreparationProgress::Pending)
            }
            Phase::Reading => Ok(ConnectorPreparationProgress::Pending),
            Phase::Ready | Phase::Failed => Ok(ConnectorPreparationProgress::Ready),
            Phase::Stopped => Ok(ConnectorPreparationProgress::Deferred),
            Phase::Planned(planned) => {
                let Some(planned) = planned.as_ref() else {
                    state.phase = Phase::Ready;
                    return Ok(ConnectorPreparationProgress::Ready);
                };
                let (offset, available) = match planned.range {
                    FileReadRange::Bounded { offset, length } => (offset, length),
                    FileReadRange::WholeFile => (0, planned.file.identity().file_size()),
                };
                let length = if !self.allow_partial {
                    if available > remaining_input_bytes {
                        return Ok(ConnectorPreparationProgress::Deferred);
                    }
                    available
                } else {
                    available.min(8 * 1024 * 1024).min(remaining_input_bytes)
                };
                if length == 0 {
                    return Ok(ConnectorPreparationProgress::Deferred);
                }
                let planned_snapshot = Some(Box::new(PlannedInput {
                    file: planned.file.clone(),
                    range: planned.range,
                }));
                let cancellation = self.context.cancellation.child();
                let range = FileReadRange::bounded(offset, length).map_err(map_file_error)?;
                let file = planned.file.clone();
                let present_bytes = state
                    .present_input
                    .as_ref()
                    .map_or(0, |input| input.retained_backing_capacity() as u64);
                let retained_after_start = length.checked_add(present_bytes).ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::Internal,
                        "prepared range capacity overflow",
                    )
                })?;
                // Install original ownership before allocation, dispatch or spawn.
                state.reserved_bytes = length;
                state.active_jobs += 1;
                state.cancellation = Some(cancellation.clone());
                state.phase = Phase::Reading;
                let generation = state.generation;
                let present = state.present_input.clone();
                drop(state);
                self.shared.install_watcher();
                let start = self
                    .range
                    .try_start_with_present(
                        FileRangeClass::Prefetch,
                        file,
                        range,
                        cancellation,
                        present,
                    )
                    .map_err(map_file_error);
                let mut request = match start {
                    Ok(FileRangeStart::Started(request)) => request,
                    outcome => {
                        let mut state = self.shared.lock();
                        if state.generation == generation && !matches!(state.phase, Phase::Stopped)
                        {
                            match outcome {
                                Ok(FileRangeStart::Deferred) => {
                                    state.phase = Phase::Planned(planned_snapshot)
                                }
                                Err(error) => {
                                    state.failure = Some(error);
                                    state.phase = Phase::Failed;
                                }
                                Ok(FileRangeStart::Started(_)) => unreachable!(),
                            }
                        }
                        drop(state);
                        self.shared.watcher_exited(Ok(()));
                        return Ok(ConnectorPreparationProgress::Deferred);
                    }
                };
                let retired_present = {
                    let mut state = self.shared.lock();
                    if state.generation == generation && !matches!(state.phase, Phase::Stopped) {
                        state.request_control = Some(request.control());
                    }
                    state.reserved_bytes = retained_after_start;
                    state.present_input.take()
                };
                drop(retired_present);
                let weak = Arc::downgrade(&self.shared);
                let body = Box::pin(async move {
                    let result = request.prepared_input_ready().await.map_err(map_file_error);
                    drop(request);
                    let Some(shared) = weak.upgrade() else {
                        return;
                    };
                    #[cfg(test)]
                    {
                        let hook = shared.before_result_publication.lock().unwrap().take();
                        if let Some(hook) = hook {
                            hook(result.is_ok());
                        }
                    }
                    shared.publish_job(generation, result);
                    #[cfg(test)]
                    {
                        let hook = shared.before_watcher_return.lock().unwrap().take();
                        if let Some(hook) = hook {
                            hook();
                        }
                    }
                });
                self.shared
                    .spawn_watcher(self.context.io_spawner.as_ref(), body);
                Ok(ConnectorPreparationProgress::Pending)
            }
        }
    }

    pub fn take_ready(&mut self) -> Result<Option<PreparedFileInput>, ConnectorError> {
        let mut state = self.shared.lock();
        if let Some(error) = state.failure.take() {
            return Err(error);
        }
        let input = state.ready_input.take();
        if input.is_some() {
            state.phase = Phase::Stopped;
        }
        Ok(input)
    }
}

impl Drop for PreparedRangeCandidate {
    fn drop(&mut self) {
        self.shared.request_stop();
    }
}

#[cfg(test)]
mod tests;
