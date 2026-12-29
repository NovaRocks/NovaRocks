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

//! Split ownership is decided under the group lock, then the Task lock,
//! then the queue lock. Notifications, provider calls, close and wake are
//! outside all three. There is no worker waiting for a reader to finish.

// Design: ADR-0442 (docs/adr/ADR-0442-install-scan-drivers-independently-of-computation.md)
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use futures::task::AtomicWaker;
use novarocks_execution::connector::{SplitPoll, SplitQueue};
use novarocks_execution::runtime::observable::{Observable, ObserverSubscription};
use novarocks_execution::runtime::profile::{
    CounterAggregateType, CounterStrategy, ProfileUnit, RuntimeProfile,
};
use novarocks_execution::runtime::task::ExecutionResult;

use super::{ClaimCandidate, ConnectorScanShared, PreparedClaim, ReceivedReadSplit};
use crate::connector_page_source::flush_task_scan_read_bytes;
use crate::connector_preparation_flow::StreamPreparationFlow;
use crate::connector_scan_source::ConnectorScanBindingFailure;

#[derive(Default)]
struct Activity {
    count: usize,
    peak: usize,
}

impl Activity {
    fn start(&mut self) {
        self.count += 1;
        self.peak = self.peak.max(self.count);
    }
}

/// Shared by the ordinary scans of a single Task. The configured maximum
/// does not determine the size of any allocation.
pub struct TaskScanCapacity {
    limit: usize,
    settings: Option<ScanSettings>,
    splits: Mutex<Activity>,
    available: Observable,
}

struct ScanSettings {
    threads: usize,
    compute: usize,
    worker_compute: Option<i32>,
    worker_limit: i32,
    bound: bool,
    requested: Option<i32>,
    requested_limit: Option<i32>,
}

impl TaskScanCapacity {
    pub(crate) fn for_task(
        config: &novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig,
        options: &novarocks_execution::runtime::query_options::QueryOptions,
        compute: usize,
        bound: bool,
    ) -> Arc<Self> {
        let limit = options
            .max_drivers_per_task
            .unwrap_or(i32::MAX)
            .min(config.max_drivers_per_task);
        Self::create(
            limit as usize,
            Some(ScanSettings {
                threads: config.driver_threads,
                compute,
                worker_compute: config.task_concurrency,
                worker_limit: config.max_drivers_per_task,
                bound,
                requested: options.task_concurrency,
                requested_limit: options.max_drivers_per_task,
            }),
        )
    }

    pub(crate) fn width(&self) -> usize {
        self.settings
            .as_ref()
            .map_or(self.limit, |s| s.threads.min(self.limit))
    }

    pub fn new(limit: usize) -> Arc<Self> {
        Self::create(limit, None)
    }

    fn create(limit: usize, settings: Option<ScanSettings>) -> Arc<Self> {
        assert!(limit > 0, "a Task must admit a scan split");
        Arc::new(Self {
            limit,
            settings,
            splits: Mutex::new(Activity::default()),
            available: Observable::new(),
        })
    }

    pub fn peak(&self) -> usize {
        self.splits.lock().expect("Task scan capacity").peak
    }
}

#[derive(Default)]
enum DriverState {
    #[default]
    Installed,
    Claimed,
    Closed,
}

#[derive(Default)]
struct Driver {
    state: DriverState,
    waiting: bool,
    /// Includes successors of a closing split until the close has drained.
    successors: usize,
}

struct GroupState {
    drivers: Vec<Driver>,
    remaining: usize,
    subscriptions: Option<[ObserverSubscription; 2]>,
    /// None while one driver advances the shared successor window outside
    /// the lock. Demand cannot bypass an earlier, temporarily borrowed claim.
    claims: Option<VecDeque<PreparedClaim>>,
    waiting_for_window: bool,
    /// Claims taken from the window, before promotion hands their old
    /// operations to the preparation flow.
    promoting: usize,
    splits: Activity,
    readers: Activity,
}

impl GroupState {
    fn demand_first(&self, task: &TaskScanCapacity) -> bool {
        self.drivers.iter().any(|driver| driver.waiting)
            && task.splits.lock().expect("Task scan capacity").count < task.limit
    }
}

pub(super) struct ScanGroup {
    pub(super) shared: Arc<ConnectorScanShared>,
    pub(super) flow: Arc<StreamPreparationFlow>,
    queue: Arc<SplitQueue<ReceivedReadSplit>>,
    task: Arc<TaskScanCapacity>,
    waiters: Arc<[AtomicWaker]>,
    state: Mutex<GroupState>,
    profiled_read_bytes: Mutex<u64>,
    /// The final slot may have stopped at its filter gate without ever
    /// claiming a stream. Keep a profile for bytes drained after the others.
    final_profile: OnceLock<RuntimeProfile>,
}

impl ScanGroup {
    pub(super) fn new(
        shared: Arc<ConnectorScanShared>,
        queue: Arc<SplitQueue<ReceivedReadSplit>>,
        flow: Arc<StreamPreparationFlow>,
        width: usize,
        task: Arc<TaskScanCapacity>,
    ) -> Arc<Self> {
        let waiters: Arc<[AtomicWaker]> = (0..width).map(|_| AtomicWaker::new()).collect();
        let weak = Arc::downgrade(&waiters);
        let notify = Arc::new(move || {
            if let Some(waiters) = weak.upgrade() {
                wake(&waiters);
            }
        });
        let subscriptions = [
            queue.observable().subscribe(notify.clone()),
            task.available.subscribe(notify),
        ];
        Arc::new(Self {
            shared,
            flow,
            queue,
            task,
            waiters,
            state: Mutex::new(GroupState {
                drivers: (0..width).map(|_| Driver::default()).collect(),
                remaining: width,
                subscriptions: Some(subscriptions),
                claims: Some(VecDeque::new()),
                waiting_for_window: false,
                promoting: 0,
                splits: Activity::default(),
                readers: Activity::default(),
            }),
            profiled_read_bytes: Mutex::new(0),
            final_profile: OnceLock::new(),
        })
    }

    pub(super) fn width(&self) -> usize {
        self.waiters.len()
    }

    pub(super) fn claim_driver(&self, slot: usize) -> ExecutionResult<()> {
        let mut state = self.state.lock().expect("scan group");
        let driver = state
            .drivers
            .get_mut(slot)
            .ok_or(ConnectorScanBindingFailure::ReclaimedStream)?;
        if !matches!(driver.state, DriverState::Installed) {
            return Err(ConnectorScanBindingFailure::ReclaimedStream.into());
        }
        driver.state = DriverState::Claimed;
        Ok(())
    }

    /// Register before checking eligibility. Queue and Task events can then
    /// race the check safely: either we see the event or the driver's
    /// readiness generation has already advanced when it tries to park.
    pub(super) fn admit(
        self: &Arc<Self>,
        slot: usize,
        cx: &Context<'_>,
    ) -> Poll<Option<(PreparedClaim, SplitPermit)>> {
        self.waiters[slot].register(cx.waker());
        // Declared before the guards so all returns unlock before notification.
        let _notification;
        let mut state = self.state.lock().expect("scan group");
        state.drivers[slot].waiting = true;
        if state.subscriptions.is_none() || self.queue.is_closed() {
            return Poll::Ready(None);
        }
        let Some(claims) = &mut state.claims else {
            state.waiting_for_window = true;
            return Poll::Pending;
        };
        let mut task = self.task.splits.lock().expect("Task scan capacity");
        if task.count == self.task.limit {
            return if claims.is_empty() && self.queue.is_exhausted() {
                Poll::Ready(None)
            } else {
                Poll::Pending
            };
        }
        let claim = if let Some(claim) = claims.pop_front() {
            claim
        } else {
            let result;
            (result, _notification) = self.queue.poll_deferred();
            match result {
                SplitPoll::Ready(split) => PreparedClaim {
                    split,
                    candidate: ClaimCandidate::Unprepared,
                    control_id: None,
                },
                SplitPoll::Blocked => return Poll::Pending,
                SplitPoll::Exhausted => return Poll::Ready(None),
            }
        };
        let promoting = claim.control_id.is_some();
        state.promoting += usize::from(promoting);
        state.drivers[slot].waiting = false;
        state.splits.start();
        task.start();
        drop(task);
        drop(state);
        drop(self.waiters[slot].take());
        Poll::Ready(Some((
            claim,
            SplitPermit {
                group: Arc::clone(self),
                slot,
                promoting,
                opened: false,
            },
        )))
    }

    /// Only one driver spends the speculative budget at a time. Other
    /// readers can continue polling their own pages throughout.
    pub(super) fn begin_preparation(&self, slot: usize) -> Option<Window<'_>> {
        let mut state = self.state.lock().expect("scan group");
        state.subscriptions.as_ref()?;
        if state.demand_first(&self.task)
            && (state
                .claims
                .as_ref()
                .is_some_and(|claims| !claims.is_empty())
                || !self.queue.queue_empty())
        {
            return None;
        }
        let claims = state.claims.take()?;
        let other = state
            .drivers
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != slot)
            .map(|(_, driver)| driver.successors)
            .sum::<usize>()
            + state.promoting;
        Some(Window {
            group: self,
            slot,
            other,
            successors: state.drivers[slot].successors,
            claims,
        })
    }

    pub(super) fn stop(&self, no_demand: bool) {
        let claims = {
            let mut state = self.state.lock().expect("scan group");
            if state.subscriptions.take().is_none() {
                return;
            }
            state.claims.take()
        };
        if no_demand {
            self.queue.finish_demand();
        } else {
            self.queue.close();
        }
        self.shared.scan_stop.request_stop();
        self.flow.stop();
        drop(claims);
        wake(&self.waiters);
        self.flow.wake_drivers();
    }

    /// Every installed slot retires once, including a slot stopped before
    /// its first stream claim. Only the last slot inherits the group drain.
    pub(super) fn retire_driver(&self, slot: usize) -> bool {
        let last = {
            let mut state = self.state.lock().expect("scan group");
            let driver = &mut state.drivers[slot];
            driver.state = DriverState::Closed;
            driver.waiting = false;
            state.remaining -= 1;
            state.remaining == 0
        };
        drop(self.waiters[slot].take());
        self.flow.forget_driver(slot);
        if last {
            self.stop(false);
        } else {
            self.flow.on_backpressure(slot, false);
        }
        last
    }

    pub(super) fn flush_bytes(&self, profile: Option<&RuntimeProfile>) {
        let Some(profile) = profile.or_else(|| self.final_profile.get()) else {
            return;
        };
        // The physical counter belongs to the scan, not to each open file.
        flush_task_scan_read_bytes(
            Some(profile),
            self.shared.request.physical_read_bytes(),
            &mut self.profiled_read_bytes.lock().expect("scan profile"),
        );
    }

    pub(super) fn report_activity(&self, profile: Option<&RuntimeProfile>) {
        let Some(profile) = profile else { return };
        self.final_profile.get_or_init(|| {
            if let Some(settings) = &self.task.settings {
                for (name, value) in [
                    ("ConnectorDriverThreads", Some(settings.threads)),
                    ("ConnectorTaskLimit", Some(self.task.limit)),
                    (
                        "ConnectorWorkerScanLimit",
                        Some(settings.worker_limit as usize),
                    ),
                    (
                        "ConnectorWorkerConcurrency",
                        settings.worker_compute.map(|v| v as usize),
                    ),
                    (
                        "ConnectorPositionSenderWidth",
                        settings.bound.then_some(settings.compute),
                    ),
                    ("ConnectorComputeWidth", Some(settings.compute)),
                    (
                        "ConnectorSessionConcurrency",
                        settings.requested.map(|v| v as usize),
                    ),
                    (
                        "ConnectorSessionScanLimit",
                        settings.requested_limit.map(|v| v as usize),
                    ),
                ] {
                    if let Some(value) = value {
                        profile
                            .add_counter_with_strategy(
                                name,
                                ProfileUnit::Unit,
                                CounterStrategy::new(CounterAggregateType::Max),
                            )
                            .set(value as i64);
                    }
                }
            }
            profile.clone()
        });
        let (readers, splits) = {
            let state = self.state.lock().expect("scan group");
            (state.readers.peak, state.splits.peak)
        };
        for (name, value) in [
            ("ConnectorScanWidth", self.width()),
            ("ConnectorPeakActiveReaders", readers),
            ("ConnectorPeakActiveSplits", splits),
            ("ConnectorTaskPeakActiveSplits", self.task.peak()),
        ] {
            profile
                .add_counter_with_strategy(
                    name,
                    ProfileUnit::Unit,
                    CounterStrategy::new(CounterAggregateType::Max),
                )
                .set(value as i64);
        }
    }
}

fn wake(waiters: &[AtomicWaker]) {
    for waiter in waiters {
        waiter.wake();
    }
}

/// Follows one split through open, page delivery and actual close. There is
/// no permit held by an empty queue or a speculative candidate.
pub(super) struct SplitPermit {
    group: Arc<ScanGroup>,
    slot: usize,
    promoting: bool,
    opened: bool,
}

impl SplitPermit {
    pub(super) fn opened(&mut self) {
        let mut state = self.group.state.lock().expect("scan group");
        state.promoting -= usize::from(std::mem::take(&mut self.promoting));
        state.readers.start();
        self.opened = true;
    }
}

impl Drop for SplitPermit {
    fn drop(&mut self) {
        let mut state = self.group.state.lock().expect("scan group");
        state.promoting -= usize::from(self.promoting);
        state.readers.count -= usize::from(self.opened);
        state.drivers[self.slot].successors = 0;
        state.splits.count -= 1;
        self.group
            .task
            .splits
            .lock()
            .expect("Task scan capacity")
            .count -= 1;
        drop(state);
        self.group.task.available.notify_observers();
    }
}

/// The one driver advancing speculative work temporarily owns the pending
/// inputs. It uses a fresh budget after adding in-file successors.
pub(super) struct Window<'a> {
    group: &'a ScanGroup,
    slot: usize,
    other: usize,
    pub(super) successors: usize,
    pub(super) claims: VecDeque<PreparedClaim>,
}

impl Window<'_> {
    pub(super) fn remaining(&self) -> usize {
        let used =
            self.other + self.successors + self.claims.len() + self.group.flow.retired_count();
        self.group
            .shared
            .stream_host
            .preparation()
            .max_candidates
            .saturating_sub(used)
    }

    pub(super) fn next_candidate(&self) -> Option<ReceivedReadSplit> {
        if !self.group.flow.may_prepare() || self.remaining() == 0 {
            return None;
        }
        let state = self.group.state.lock().expect("scan group");
        state.subscriptions.as_ref()?;
        if state.demand_first(&self.group.task) {
            return None;
        }
        let (next, notification) = self.group.queue.poll_deferred();
        drop(state);
        drop(notification);
        match next {
            SplitPoll::Ready(next) => Some(next),
            SplitPoll::Blocked | SplitPoll::Exhausted => None,
        }
    }
}

impl Drop for Window<'_> {
    fn drop(&mut self) {
        let mut state = self.group.state.lock().expect("scan group");
        if state.subscriptions.is_some() {
            state.claims = Some(std::mem::take(&mut self.claims));
            state.drivers[self.slot].successors = self.successors;
        }
        let waiting = std::mem::take(&mut state.waiting_for_window);
        drop(state);
        if waiting {
            wake(&self.group.waiters);
        }
    }
}
