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

//! Control for one connector scan's speculative successor window. The flow lock
//! never encloses a network wait or a stream poll; timeout reclaim issues
//! nonblocking control requests under it to preserve generation ordering.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::Instant;

use futures::FutureExt;
use novarocks_connector_api::connector::read_stack::ConnectorPreparationControl;
use novarocks_connector_types::ConnectorError;
use novarocks_memory::LaneShards;

use crate::ScanPreparationConfig;

pub(super) struct StreamPreparationFlow {
    config: ScanPreparationConfig,
    timer: Arc<ScanPreparationTimer>,
    changed: tokio::sync::Notify,
    failure_wakers: Box<[futures::task::AtomicWaker]>,
    state: Mutex<FlowState>,
}

/// One BE-local timer worker schedules all scan pause deadlines. Short pauses
/// create a queued deadline, never an OS thread per buffered chunk.
pub struct ScanPreparationTimer {
    sender: Mutex<Option<mpsc::Sender<TimerEntry>>>,
    observation: LaneShards,
    next_sequence: AtomicU64,
}

struct TimerEntry {
    deadline: Instant,
    sequence: u64,
    pause_epoch: u64,
    flow: Weak<StreamPreparationFlow>,
}

impl PartialEq for TimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.sequence == other.sequence
    }
}

impl Eq for TimerEntry {}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.deadline, self.sequence).cmp(&(other.deadline, other.sequence))
    }
}

/// Kept by the Worker, never by an operation running on the timer.
pub struct ScanPreparationTimerService {
    scheduler: Arc<ScanPreparationTimer>,
    thread: Option<std::thread::JoinHandle<()>>,
    finished: Mutex<mpsc::Receiver<()>>,
    stopping: bool,
}

impl ScanPreparationTimerService {
    #[expect(
        clippy::disallowed_methods,
        reason = "The Worker owns this timer thread and joins it on rollback and shutdown."
    )]
    pub fn start(observation: LaneShards) -> std::io::Result<Self> {
        let (sender, receiver) = observation.run_service(mpsc::channel);
        let timer_observation = observation.clone();
        let (exit, finished) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("nova-scan-pause-timer".to_string())
            .spawn(move || {
                // Disconnect on return or unwind, after the timer loop has exited.
                let _exit = exit;
                novarocks_memory::attribution::roles::enter_registered_thread_role("scan_control");
                run_timer(receiver, timer_observation)
            })?;
        Ok(Self {
            scheduler: Arc::new(ScanPreparationTimer {
                sender: Mutex::new(Some(sender)),
                observation,
                next_sequence: AtomicU64::new(0),
            }),
            thread: Some(thread),
            finished: Mutex::new(finished),
            stopping: false,
        })
    }

    pub fn scheduler(&self) -> Arc<ScanPreparationTimer> {
        self.scheduler.clone()
    }

    pub fn request_stop(&mut self) {
        self.stopping = true;
        self.scheduler.close();
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn interrupt_for_test(&self) {
        self.scheduler.close();
    }

    pub fn poll_failure(&mut self) -> Option<String> {
        if self.stopping
            || !self
                .thread
                .as_ref()
                .is_some_and(|thread| thread.is_finished())
        {
            return None;
        }
        Some(
            self.collect()
                .err()
                .unwrap_or_else(|| "scan preparation timer exited unexpectedly".to_owned()),
        )
    }

    fn collect(&mut self) -> Result<(), String> {
        if let Some(thread) = self.thread.take()
            && let Err(payload) = thread.join()
        {
            discard_panic(payload);
            return Err("scan preparation timer panicked".to_owned());
        }
        Ok(())
    }

    pub fn shutdown_before(&mut self, deadline: Option<Instant>) -> Option<Result<(), String>> {
        self.request_stop();
        if let Some(deadline) = deadline
            && self.thread.is_some()
        {
            let finished = self
                .finished
                .get_mut()
                .expect("exclusive timer exit receiver");
            if matches!(
                finished.recv_timeout(deadline.saturating_duration_since(Instant::now())),
                Err(mpsc::RecvTimeoutError::Timeout)
            ) {
                return None;
            }
        }
        Some(self.collect())
    }
}

impl Drop for ScanPreparationTimerService {
    fn drop(&mut self) {
        // A partially built Worker has no host yet to drive normal shutdown.
        if self.thread.is_some() {
            self.request_stop();
            if let Err(error) = self.collect() {
                tracing::error!(%error, "scan preparation timer failed during cleanup");
            }
        }
    }
}

fn discard_panic(payload: Box<dyn std::any::Any + Send>) {
    if let Err(secondary) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
    {
        std::mem::forget(secondary);
    }
}

impl ScanPreparationTimer {
    fn close(&self) {
        self.sender.lock().expect("scan timer admission").take();
    }

    fn schedule(
        &self,
        flow: &Arc<StreamPreparationFlow>,
        pause_epoch: u64,
        deadline: Instant,
    ) -> bool {
        let entry = TimerEntry {
            deadline,
            sequence: self.next_sequence.fetch_add(1, AtomicOrdering::Relaxed),
            pause_epoch,
            flow: Arc::downgrade(flow),
        };
        // The shared channel block can outlive the Work that sends this deadline.
        self.observation.run_service(|| {
            self.sender
                .lock()
                .expect("scan timer admission")
                .as_ref()
                .is_some_and(|sender| sender.send(entry).is_ok())
        })
    }
}

fn run_timer(receiver: mpsc::Receiver<TimerEntry>, observation: LaneShards) {
    let mut deadlines = BinaryHeap::<Reverse<TimerEntry>>::new();
    loop {
        let next_wait = deadlines
            .peek()
            .map(|entry| entry.0.deadline.saturating_duration_since(Instant::now()));
        let received = match next_wait {
            Some(wait) => receiver.recv_timeout(wait),
            None => match receiver.recv() {
                Ok(entry) => {
                    observation.run(|| deadlines.push(Reverse(entry)));
                    continue;
                }
                Err(_) => return,
            },
        };
        match received {
            Ok(entry) => observation.run(|| deadlines.push(Reverse(entry))),
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        let now = Instant::now();
        while deadlines
            .peek()
            .is_some_and(|entry| entry.0.deadline <= now)
        {
            let entry = deadlines.pop().expect("due deadline").0;
            if let Some(flow) = entry.flow.upgrade() {
                flow.expire_pause(entry.pause_epoch, now);
            }
        }
    }
}

struct FlowState {
    closed: bool,
    paused_drivers: BTreeSet<usize>,
    paused_since: Option<Instant>,
    pause_epoch: u64,
    control_epoch: u64,
    reclaimed_pause_epoch: Option<u64>,
    rearm_required: bool,
    rearm_eligible: bool,
    recovery_started: Option<Instant>,
    last_progress_bucket: Option<u128>,
    consecutive_progress_buckets: u128,
    next_control_id: u64,
    controls: BTreeMap<u64, Arc<dyn ConnectorPreparationControl>>,
    retired: BTreeSet<u64>,
    /// Exit errors of retired candidates that already left `controls`.
    exit_errors: Vec<ConnectorError>,
    control_failure: Option<ConnectorError>,
}

impl StreamPreparationFlow {
    pub(super) fn new(
        config: ScanPreparationConfig,
        timer: Arc<ScanPreparationTimer>,
        width: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            timer,
            changed: tokio::sync::Notify::new(),
            failure_wakers: (0..width)
                .map(|_| futures::task::AtomicWaker::new())
                .collect(),
            state: Mutex::new(FlowState {
                closed: false,
                paused_drivers: BTreeSet::new(),
                paused_since: None,
                pause_epoch: 0,
                control_epoch: 0,
                reclaimed_pause_epoch: None,
                rearm_required: false,
                rearm_eligible: false,
                recovery_started: None,
                last_progress_bucket: None,
                consecutive_progress_buckets: 0,
                next_control_id: 0,
                controls: BTreeMap::new(),
                retired: BTreeSet::new(),
                exit_errors: Vec::new(),
                control_failure: None,
            }),
        })
    }

    /// Registers a candidate's control. A flow that already stopped stops
    /// the candidate at once; its drain is observed by [`Self::drain`].
    pub(super) fn register(&self, control: Arc<dyn ConnectorPreparationControl>) -> u64 {
        let id = {
            let mut state = self.state.lock().expect("connector preparation flow lock");
            let id = state.next_control_id;
            state.next_control_id = state.next_control_id.wrapping_add(1);
            state.controls.insert(id, Arc::clone(&control));
            state.control_epoch = state.control_epoch.wrapping_add(1);
            id
        };
        self.sync_control(&control);
        self.changed.notify_waiters();
        id
    }

    pub(super) fn unregister(&self, id: u64) {
        let retired = {
            let mut state = self.state.lock().expect("connector preparation flow lock");
            let retired = state.controls.remove(&id);
            state.retired.remove(&id);
            state.control_epoch = state.control_epoch.wrapping_add(1);
            retired
        };
        drop(retired);
        self.changed.notify_waiters();
    }

    /// A promoted candidate no longer owns its ready backing, but its old
    /// speculative operation keeps its B/N occupancy until actual exit.
    pub(super) fn retire(&self, id: u64) {
        self.state
            .lock()
            .expect("connector preparation flow lock")
            .retired
            .insert(id);
        self.reap_retired();
    }

    pub(super) fn retired_count(&self) -> usize {
        self.reap_retired();
        self.state
            .lock()
            .expect("connector preparation flow lock")
            .retired
            .len()
    }

    fn reap_retired(&self) {
        let retired = {
            let state = self.state.lock().expect("connector preparation flow lock");
            state
                .retired
                .iter()
                .filter_map(|id| {
                    state
                        .controls
                        .get(id)
                        .map(|control| (*id, Arc::clone(control)))
                })
                .collect::<Vec<_>>()
        };
        let drained = retired
            .into_iter()
            .filter(|(_, control)| control.is_drained())
            // A drained candidate answers at once.
            .filter_map(|(id, control)| {
                let outcome = control.wait_drained().now_or_never();
                outcome.map(|outcome| (id, outcome))
            })
            .collect::<Vec<_>>();
        let retired = {
            let mut state = self.state.lock().expect("connector preparation flow lock");
            let mut retired = Vec::new();
            for (id, outcome) in drained {
                state.retired.remove(&id);
                if let Some(control) = state.controls.remove(&id) {
                    retired.push(control);
                    state.exit_errors.extend(outcome.err());
                }
                state.control_epoch = state.control_epoch.wrapping_add(1);
            }
            retired
        };
        if !retired.is_empty() {
            self.changed.notify_waiters();
        }
        drop(retired);
    }

    pub(super) fn retained_input_bytes(&self) -> u64 {
        self.reap_retired();
        let controls = self.controls();
        controls.iter().fold(0_u64, |sum, control| {
            sum.saturating_add(control.retained_input_bytes())
        })
    }

    pub(super) fn may_prepare(&self) -> bool {
        self.reap_retired();
        let (epoch, controls) = {
            let state = self.state.lock().expect("connector preparation flow lock");
            if state.closed || state.paused_since.is_some() {
                return false;
            }
            if !state.rearm_required {
                return true;
            }
            if !state.rearm_eligible {
                return false;
            }
            (
                state.control_epoch,
                state.controls.values().cloned().collect::<Vec<_>>(),
            )
        };
        if controls.iter().any(|control| !control.is_drained()) {
            return false;
        }
        let mut state = self.state.lock().expect("connector preparation flow lock");
        if state.closed || state.paused_since.is_some() || state.control_epoch != epoch {
            return false;
        }
        state.rearm_required = false;
        state.rearm_eligible = false;
        state.recovery_started = None;
        state.last_progress_bucket = None;
        state.consecutive_progress_buckets = 0;
        state.control_epoch = state.control_epoch.wrapping_add(1);
        drop(state);
        for control in &controls {
            self.sync_control(control);
        }
        true
    }

    pub(super) fn on_backpressure(self: &Arc<Self>, slot: usize, paused: bool) {
        let now = Instant::now();
        if !paused {
            // A delayed timer must not turn an already-long pause into a
            // short one merely because the consumer resumed first.
            let expired_epoch = {
                let state = self.state.lock().expect("connector preparation flow lock");
                state.paused_since.and_then(|since| {
                    (now.duration_since(since) >= self.config.pause_release)
                        .then_some(state.pause_epoch)
                })
            };
            if let Some(epoch) = expired_epoch {
                self.expire_pause(epoch, now);
            }
        }
        let (epoch, controls) = {
            let mut state = self.state.lock().expect("connector preparation flow lock");
            if state.closed {
                return;
            }
            if paused {
                if !state.paused_drivers.insert(slot) || state.paused_drivers.len() > 1 {
                    return;
                }
                state.paused_since = Some(now);
            } else {
                if !state.paused_drivers.remove(&slot) || !state.paused_drivers.is_empty() {
                    return;
                }
                state.paused_since = None;
                if state.rearm_required && state.recovery_started.is_none() {
                    state.recovery_started = Some(now);
                }
            }
            state.pause_epoch = state.pause_epoch.wrapping_add(1);
            state.control_epoch = state.control_epoch.wrapping_add(1);
            (
                state.pause_epoch,
                state.controls.values().cloned().collect::<Vec<_>>(),
            )
        };
        for control in controls {
            self.sync_control(&control);
        }
        if paused
            && !self
                .timer
                .schedule(self, epoch, now + self.config.pause_release)
        {
            self.stop();
        }
    }

    fn expire_pause(&self, epoch: u64, now: Instant) {
        let mut state = self.state.lock().expect("connector preparation flow lock");
        if state.closed
            || state.pause_epoch != epoch
            || state.reclaimed_pause_epoch == Some(epoch)
            || !state
                .paused_since
                .is_some_and(|since| now.duration_since(since) >= self.config.pause_release)
        {
            return;
        }
        state.rearm_required = true;
        state.reclaimed_pause_epoch = Some(epoch);
        state.control_epoch = state.control_epoch.wrapping_add(1);
        state.rearm_eligible = false;
        state.recovery_started = None;
        state.last_progress_bucket = None;
        state.consecutive_progress_buckets = 0;
        // The timeout owns this generation's reclaim verdict. These control
        // requests are nonblocking; keeping the small flow lock prevents a
        // concurrent resume or rearm from skipping or overtaking reclaim.
        for control in state.controls.values() {
            // Keep the unwind inside the guard so this stream can still
            // stop and collect all its original candidates.
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                control.request_reclaim();
            })) {
                Self::record_control_failure(&mut state);
                drop(state);
                discard_panic(payload);
                self.stop();
                self.wake_drivers();
                break;
            }
        }
    }

    fn record_control_failure(state: &mut FlowState) {
        state.closed = true;
        state.control_failure.get_or_insert_with(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Internal,
                "scan preparation control panicked",
            )
        });
    }

    pub(super) fn wake_drivers(&self) {
        for waker in &self.failure_wakers {
            waker.wake();
        }
    }

    pub(super) fn forget_driver(&self, slot: usize) {
        drop(self.failure_wakers[slot].take());
    }

    pub(super) fn poll_failure(
        &self,
        slot: usize,
        waker: &std::task::Waker,
    ) -> Option<ConnectorError> {
        self.failure_wakers[slot].register(waker);
        self.state
            .lock()
            .expect("connector preparation flow lock")
            .control_failure
            .take()
    }

    pub(super) fn on_nonempty_chunk_consumed(&self) {
        self.record_consumption(Instant::now());
    }

    fn record_consumption(&self, now: Instant) {
        let mut state = self.state.lock().expect("connector preparation flow lock");
        // A one-slot scan consumes the chunk while its output buffer still
        // reports backpressure. That real consumption is recovery progress;
        // only the long-pause expiry resets the recovery observation.
        if state.closed || !state.rearm_required {
            return;
        }
        let Some(started) = state.recovery_started else {
            return;
        };
        let bucket =
            now.duration_since(started).as_nanos() / self.config.progress_bucket.as_nanos();
        match state.last_progress_bucket {
            Some(last) if last == bucket => return,
            Some(last) if last.checked_add(1) == Some(bucket) => {
                state.consecutive_progress_buckets += 1;
            }
            _ => state.consecutive_progress_buckets = 1,
        }
        state.last_progress_bucket = Some(bucket);
        let required = self.config.rearm.as_nanos() / self.config.progress_bucket.as_nanos();
        if state.consecutive_progress_buckets >= required
            && now.duration_since(started) >= self.config.rearm
        {
            state.rearm_eligible = true;
        }
    }

    /// Stops every candidate, now and whatever registers later, without
    /// waiting: [`Self::drain`] observes their exit.
    pub(super) fn stop(&self) {
        let controls = {
            let mut state = self.state.lock().expect("connector preparation flow lock");
            state.closed = true;
            state.pause_epoch = state.pause_epoch.wrapping_add(1);
            state.control_epoch = state.control_epoch.wrapping_add(1);
            state.controls.values().cloned().collect::<Vec<_>>()
        };
        for control in &controls {
            self.sync_control(control);
        }
        self.changed.notify_waiters();
    }

    /// Wait until the flow stopped and every candidate drained, and return
    /// every exit error, those of already retired candidates first. A
    /// candidate may still register while this waits, so every epoch change
    /// rebuilds cancellation-safe waits.
    pub(super) fn drain(
        self: &Arc<Self>,
    ) -> impl std::future::Future<Output = Vec<ConnectorError>> + Send + 'static {
        let original = self.clone();
        async move {
            loop {
                let changed = original.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let (closed, epoch, controls) = {
                    let state = original
                        .state
                        .lock()
                        .expect("connector preparation flow lock");
                    (
                        state.closed,
                        state.control_epoch,
                        state.controls.values().cloned().collect::<Vec<_>>(),
                    )
                };
                if !closed {
                    changed.await;
                    continue;
                }
                let joined = futures::future::join_all(
                    controls.iter().map(|control| control.wait_drained()),
                );
                tokio::pin!(joined);
                tokio::select! {
                    outcomes = &mut joined => {
                        let mut state = original.state.lock().expect("connector preparation flow lock");
                        if state.control_epoch != epoch { continue; }
                        let mut errors = std::mem::take(&mut state.exit_errors);
                        errors.extend(state.control_failure.take());
                        errors.extend(outcomes.into_iter().filter_map(Result::err));
                        return errors;
                    }
                    _ = &mut changed => {},
                }
            }
        }
    }

    fn controls(&self) -> Vec<Arc<dyn ConnectorPreparationControl>> {
        self.state
            .lock()
            .expect("connector preparation flow lock")
            .controls
            .values()
            .cloned()
            .collect()
    }

    fn sync_control(&self, control: &Arc<dyn ConnectorPreparationControl>) {
        loop {
            let (epoch, closed, paused, reclaimed) = {
                let state = self.state.lock().expect("connector preparation flow lock");
                (
                    state.control_epoch,
                    state.closed,
                    state.paused_since.is_some(),
                    state.rearm_required,
                )
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if closed {
                    control.request_stop();
                } else if paused && reclaimed {
                    control.request_reclaim();
                } else if paused || reclaimed {
                    control.request_pause();
                } else {
                    control.request_resume();
                }
            }));
            if let Err(payload) = result {
                discard_panic(payload);
                Self::record_control_failure(
                    &mut self.state.lock().expect("connector preparation flow lock"),
                );
                if !closed {
                    self.stop();
                }
                self.wake_drivers();
                return;
            }
            if self
                .state
                .lock()
                .expect("connector preparation flow lock")
                .control_epoch
                == epoch
            {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests;
