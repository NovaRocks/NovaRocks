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

//! Test-only wire fixtures hold the original inputs through actual exit.
//! The method selects a codec maximum. No control capacity is reserved.
//! Production control delivery is exercised through the actor host.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_rpc_codec::TransportBudget;

/// Refusal to install one attempt's process transport readiness registration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcTransportRegistrationError {
    IdentityExhausted,
}

impl novarocks_execution_types::failure::FailureProjection for RpcTransportRegistrationError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(105).unwrap()),
        )
    }
}

impl RpcTransportRegistrationError {
    pub(crate) fn safe_detail(&self) -> novarocks_execution_types::SafeDetail {
        novarocks_execution_types::SafeDetail::truncating(
            "task transport waiter identity space is exhausted",
        )
    }
}
impl fmt::Display for RpcTransportRegistrationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.safe_detail().as_str())
    }
}
impl std::error::Error for RpcTransportRegistrationError {}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct RpcTransportSupervisorBudget {
    // Cumulative process windows, including queued and accepted sends.
    max_items: usize,
    max_encoded_bytes: usize,
    // One target across all attempts, including accepted sends. Ordinary work
    max_target_items: usize,
    max_target_retained_bytes: usize,
    ordinary_queued_max_bytes: usize,
}

impl RpcTransportSupervisorBudget {
    pub(crate) fn from_transport(transport: TransportBudget) -> Result<Self, String> {
        let windows = crate::task_execution::intent::RequestWindows::for_transport(transport)?;
        let budget = Self {
            max_items: transport.max_backend_queued_operations(),
            max_encoded_bytes: transport.max_backend_queued_bytes(),
            max_target_items: transport.max_query_backend_queued_operations(),
            max_target_retained_bytes: transport.max_query_backend_queued_bytes(),
            ordinary_queued_max_bytes: windows.ordinary_queued_max_bytes,
        };
        budget.validate()?;
        Ok(budget)
    }

    fn validate(self) -> Result<(), String> {
        let ordinary = self.ordinary_queued_max_bytes;
        if ordinary > self.max_encoded_bytes || ordinary > self.max_target_retained_bytes {
            return Err(
                "task transport process bounds must fit one maximum ordinary batch".to_owned(),
            );
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn new(
        max_items: usize,
        max_encoded_bytes: usize,
        batch_items: usize,
        request_window: usize,
    ) -> Option<Self> {
        let budget = Self {
            max_items,
            max_encoded_bytes,
            max_target_items: max_items,
            max_target_retained_bytes: max_encoded_bytes,
            ordinary_queued_max_bytes: request_window,
        };
        if max_items == 0
            || max_encoded_bytes == 0
            || batch_items == 0
            || batch_items > max_items
            || request_window == 0
            || budget.validate().is_err()
        {
            return None;
        }
        Some(budget)
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum RpcTransportLane {
    Ordinary,
    Control,
}

/// A process-level capacity change wake, implemented by an attempt's intake.
pub(crate) trait RpcTransportReadyWake: fmt::Debug + Send + Sync {
    fn wake(&self);
}

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
#[cfg(test)]
pub(crate) struct RpcTransportSnapshot {
    pub(crate) retained_items: usize,
    pub(crate) retained_input_bytes: usize,
    pub(crate) ordinary_items: usize,
    pub(crate) ordinary_input_bytes: usize,
    pub(crate) waiting_attempts: usize,
}

#[derive(Debug, Default)]
struct SupervisorState {
    retained_items: usize,
    retained_input_bytes: usize,
    ordinary_items: usize,
    ordinary_input_bytes: usize,
    ordinary_queue_bytes: usize,
    control_queue_bytes: usize,
    by_target: BTreeMap<WorkerProcessId, TargetRetained>,
    next_waiter_id: u64,
    waiters: BTreeMap<u64, Weak<dyn RpcTransportReadyWake>>,
    waiting: BTreeSet<u64>,
}

#[derive(Debug, Default)]
struct TargetRetained {
    items: usize,
    bytes: usize,
    ordinary_items: usize,
    ordinary_bytes: usize,
    ordinary_queue_bytes: usize,
}

impl TargetRetained {
    fn empty(&self) -> bool {
        self.items == 0 && self.bytes == 0
    }
}

#[derive(Debug)]
struct SupervisorInner {
    budget: RpcTransportSupervisorBudget,
    #[cfg(test)]
    source_transport: Option<TransportBudget>,
    state: Mutex<SupervisorState>,
}

#[derive(Clone, Debug)]
pub(crate) struct RpcTransportSupervisor {
    inner: Arc<SupervisorInner>,
}

impl RpcTransportSupervisor {
    #[cfg(test)]
    pub(crate) fn from_transport(transport: TransportBudget) -> Result<Self, String> {
        Ok(Self {
            inner: Arc::new(SupervisorInner {
                budget: RpcTransportSupervisorBudget::from_transport(transport)?,
                source_transport: Some(transport),
                state: Mutex::new(SupervisorState::default()),
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(budget: RpcTransportSupervisorBudget) -> Self {
        Self {
            inner: Arc::new(SupervisorInner {
                budget,
                source_transport: None,
                state: Mutex::new(SupervisorState::default()),
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn accepts_transport_budget(&self, transport: TransportBudget) -> bool {
        self.inner
            .source_transport
            .is_none_or(|source| source == transport)
    }

    pub(crate) fn register_waiter(
        &self,
        wake: Arc<dyn RpcTransportReadyWake>,
    ) -> Result<RpcTransportWaiter, RpcTransportRegistrationError> {
        let mut state = self.inner.state.lock().expect("RPC transport supervisor");
        let id = state
            .next_waiter_id
            .checked_add(1)
            .ok_or(RpcTransportRegistrationError::IdentityExhausted)?;
        state.next_waiter_id = id;
        state.waiters.insert(id, Arc::downgrade(&wake));
        Ok(RpcTransportWaiter {
            id,
            inner: Arc::downgrade(&self.inner),
            _wake: wake,
        })
    }

    pub(crate) fn try_reserve_queue(
        &self,
        waiter: &RpcTransportWaiter,
        target: WorkerProcessId,
        lane: RpcTransportLane,
        items: usize,
        queued_bytes: usize,
    ) -> Result<RpcTransportQueuePermit, RpcTransportBackpressure> {
        let mut state = self.inner.state.lock().expect("RPC transport supervisor");
        let total_fits = items > 0
            && queued_bytes > 0
            && state.retained_items.saturating_add(items) <= self.inner.budget.max_items
            && state.retained_input_bytes.saturating_add(queued_bytes)
                <= self.inner.budget.max_encoded_bytes;
        let target_state = state.by_target.get(&target);
        let target_items = target_state.map_or(0, |entry| entry.items);
        let target_bytes = target_state.map_or(0, |entry| entry.bytes);
        let target_fits = target_items.saturating_add(items) <= self.inner.budget.max_target_items
            && target_bytes.saturating_add(queued_bytes)
                <= self.inner.budget.max_target_retained_bytes
            && target_state
                .map_or(0, |entry| entry.ordinary_queue_bytes)
                .saturating_add(queued_bytes)
                <= self.inner.budget.max_target_retained_bytes;
        let queue_fits = state
            .ordinary_queue_bytes
            .saturating_add(state.control_queue_bytes)
            .saturating_add(queued_bytes)
            <= self.inner.budget.max_encoded_bytes;
        // A process-wide shortfall wins over a target one: when both bounds
        // refuse, no other target could be admitted either.
        let refused = if !total_fits || !queue_fits {
            Some(RpcTransportBackpressure::Process)
        } else if !target_fits {
            Some(RpcTransportBackpressure::Target)
        } else {
            None
        };
        if let Some(refused) = refused {
            if state.waiters.contains_key(&waiter.id) {
                state.waiting.insert(waiter.id);
            }
            return Err(refused);
        }
        // A success deliberately leaves this waiter's subscription in place.
        // The same attempt may still hold a refused candidate for another
        // target, and only a capacity release -- which takes the subscription
        // -- may wake it; clearing it here would let that release pass with
        // nobody to wake.
        state.retained_items += items;
        state.retained_input_bytes += queued_bytes;
        if lane == RpcTransportLane::Ordinary {
            state.ordinary_items += items;
            state.ordinary_input_bytes += queued_bytes;
            state.ordinary_queue_bytes += queued_bytes;
        } else {
            state.control_queue_bytes += queued_bytes;
        }
        let target_state = state.by_target.entry(target).or_default();
        target_state.items += items;
        target_state.bytes += queued_bytes;
        if lane == RpcTransportLane::Ordinary {
            target_state.ordinary_items += items;
            target_state.ordinary_bytes += queued_bytes;
            target_state.ordinary_queue_bytes += queued_bytes;
        }
        Ok(RpcTransportQueuePermit {
            inner: Arc::clone(&self.inner),
            target,
            lane,
            items,
            queued_bytes,
            in_flight: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> RpcTransportSnapshot {
        let state = self.inner.state.lock().expect("RPC transport supervisor");
        RpcTransportSnapshot {
            retained_items: state.retained_items,
            retained_input_bytes: state.retained_input_bytes,
            ordinary_items: state.ordinary_items,
            ordinary_input_bytes: state.ordinary_input_bytes,
            waiting_attempts: state.waiting.len(),
        }
    }
}

/// Why process transport refused a reservation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum RpcTransportBackpressure {
    /// This target's own window is full. Another target may still be
    /// admitted.
    Target,
    /// A process-wide window -- the total, or the lane's global window -- is
    /// full. No target can be admitted until capacity is released.
    Process,
}

#[derive(Debug)]
pub(crate) struct RpcTransportWaiter {
    id: u64,
    inner: Weak<SupervisorInner>,
    /// Keeps the weak registry entry live for exactly this sink lifetime.
    _wake: Arc<dyn RpcTransportReadyWake>,
}

impl Drop for RpcTransportWaiter {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut state = inner.state.lock().expect("RPC transport supervisor");
        state.waiters.remove(&self.id);
        state.waiting.remove(&self.id);
    }
}

#[derive(Debug)]
pub(crate) struct RpcTransportQueuePermit {
    inner: Arc<SupervisorInner>,
    target: WorkerProcessId,
    lane: RpcTransportLane,
    items: usize,
    queued_bytes: usize,
    in_flight: bool,
}

impl RpcTransportQueuePermit {
    pub(crate) fn mark_in_flight(&mut self) {
        if self.in_flight {
            return;
        }
        let wakes = {
            let mut state = self.inner.state.lock().expect("RPC transport supervisor");
            let queue_bytes = match self.lane {
                RpcTransportLane::Ordinary => &mut state.ordinary_queue_bytes,
                RpcTransportLane::Control => &mut state.control_queue_bytes,
            };
            *queue_bytes = queue_bytes
                .checked_sub(self.queued_bytes)
                .expect("RPC transport queue accounting is exact");
            if self.lane == RpcTransportLane::Ordinary {
                let target_state = state
                    .by_target
                    .get_mut(&self.target)
                    .expect("target queue permit exists");
                target_state.ordinary_queue_bytes = target_state
                    .ordinary_queue_bytes
                    .checked_sub(self.queued_bytes)
                    .expect("target queue accounting is exact");
            }
            self.in_flight = true;
            take_waiter_wakes(&mut state)
        };
        wake_all(wakes);
    }
}

impl crate::task_execution::intent::TaskOperationQueuePermit for RpcTransportQueuePermit {
    fn mark_in_flight(&mut self) {
        RpcTransportQueuePermit::mark_in_flight(self);
    }
}

impl Drop for RpcTransportQueuePermit {
    fn drop(&mut self) {
        let wakes = {
            let mut state = self.inner.state.lock().expect("RPC transport supervisor");
            state.retained_items = state
                .retained_items
                .checked_sub(self.items)
                .expect("RPC transport permit item accounting is exact");
            state.retained_input_bytes = state
                .retained_input_bytes
                .checked_sub(self.queued_bytes)
                .expect("RPC transport permit byte accounting is exact");
            if !self.in_flight {
                let queue_bytes = match self.lane {
                    RpcTransportLane::Ordinary => &mut state.ordinary_queue_bytes,
                    RpcTransportLane::Control => &mut state.control_queue_bytes,
                };
                *queue_bytes = queue_bytes
                    .checked_sub(self.queued_bytes)
                    .expect("RPC transport queue accounting is exact");
            }
            if self.lane == RpcTransportLane::Ordinary {
                state.ordinary_items = state
                    .ordinary_items
                    .checked_sub(self.items)
                    .expect("RPC ordinary transport item accounting is exact");
                state.ordinary_input_bytes = state
                    .ordinary_input_bytes
                    .checked_sub(self.queued_bytes)
                    .expect("RPC ordinary transport byte accounting is exact");
            }
            let target_state = state
                .by_target
                .get_mut(&self.target)
                .expect("target queue permit exists");
            target_state.items = target_state
                .items
                .checked_sub(self.items)
                .expect("target item accounting is exact");
            target_state.bytes = target_state
                .bytes
                .checked_sub(self.queued_bytes)
                .expect("target queue byte accounting is exact");
            if self.lane == RpcTransportLane::Ordinary {
                target_state.ordinary_items = target_state
                    .ordinary_items
                    .checked_sub(self.items)
                    .expect("target ordinary item accounting is exact");
                target_state.ordinary_bytes = target_state
                    .ordinary_bytes
                    .checked_sub(self.queued_bytes)
                    .expect("target ordinary queue byte accounting is exact");
                if !self.in_flight {
                    target_state.ordinary_queue_bytes = target_state
                        .ordinary_queue_bytes
                        .checked_sub(self.queued_bytes)
                        .expect("target queue accounting is exact");
                }
            }
            if target_state.empty() {
                state.by_target.remove(&self.target);
            }
            take_waiter_wakes(&mut state)
        };
        wake_all(wakes);
    }
}

fn take_waiter_wakes(state: &mut SupervisorState) -> Vec<Arc<dyn RpcTransportReadyWake>> {
    std::mem::take(&mut state.waiting)
        .into_iter()
        .filter_map(|id| state.waiters.get(&id).and_then(Weak::upgrade))
        .collect()
}

fn wake_all(wakes: Vec<Arc<dyn RpcTransportReadyWake>>) {
    for wake in wakes {
        wake.wake();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[derive(Debug, Default)]
    struct CountingWake(AtomicUsize);

    impl RpcTransportReadyWake for CountingWake {
        fn wake(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn supervisor() -> RpcTransportSupervisor {
        RpcTransportSupervisor::new(
            RpcTransportSupervisorBudget::new(4, 100, 1, 20).expect("valid test budget"),
        )
    }

    fn reserve_for_send(
        supervisor: &RpcTransportSupervisor,
        waiter: &RpcTransportWaiter,
        target: WorkerProcessId,
        lane: RpcTransportLane,
        items: usize,
        queued_bytes: usize,
    ) -> RpcTransportQueuePermit {
        let mut queued = supervisor
            .try_reserve_queue(waiter, target, lane, items, queued_bytes)
            .expect("queue capacity");
        queued.mark_in_flight();
        queued
    }

    #[test]
    fn backpressure_registers_one_wake_and_drop_releases_exact_capacity() {
        let supervisor = supervisor();
        let target = novarocks_cluster_types::testkit::worker_process_id();
        let wake = Arc::new(CountingWake::default());
        let waiter = supervisor
            .register_waiter(wake.clone())
            .expect("register waiter");
        let permit = supervisor
            .try_reserve_queue(&waiter, target, RpcTransportLane::Ordinary, 3, 100)
            .expect("ordinary capacity");
        assert!(
            supervisor
                .try_reserve_queue(&waiter, target, RpcTransportLane::Ordinary, 1, 1)
                .is_err()
        );
        assert!(
            supervisor
                .try_reserve_queue(&waiter, target, RpcTransportLane::Ordinary, 1, 1)
                .is_err()
        );
        assert_eq!(supervisor.snapshot().waiting_attempts, 1);
        drop(permit);
        assert_eq!(wake.0.load(Ordering::SeqCst), 1);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }

    /// A refusal names which window was full, and a process-wide shortfall
    /// wins when both refuse: no other target could have been admitted then.
    #[test]
    fn a_refusal_reports_whether_the_target_or_the_process_was_full() {
        let mut budget = RpcTransportSupervisorBudget::new(4, 100, 1, 20).expect("budget");
        budget.max_target_items = 1;
        let supervisor = RpcTransportSupervisor::new(budget);
        let slow = novarocks_cluster_types::testkit::worker_process_id();
        let healthy = novarocks_cluster_types::testkit::worker_process_id();
        let waiter = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("waiter");
        let held = supervisor
            .try_reserve_queue(&waiter, slow, RpcTransportLane::Ordinary, 1, 1)
            .expect("the first slow operation fits");
        assert_eq!(
            supervisor
                .try_reserve_queue(&waiter, slow, RpcTransportLane::Ordinary, 1, 1)
                .expect_err("the slow target's window is full"),
            RpcTransportBackpressure::Target
        );
        let ordinary = supervisor
            .try_reserve_queue(&waiter, healthy, RpcTransportLane::Ordinary, 1, 99)
            .expect("the healthy target is admitted beside it");
        assert_eq!(
            supervisor
                .try_reserve_queue(&waiter, slow, RpcTransportLane::Ordinary, 1, 1)
                .expect_err("both the target and the process window are full"),
            RpcTransportBackpressure::Process,
            "a process-wide shortfall is reported even when the target is also full"
        );
        drop(ordinary);
        drop(held);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }

    /// An attempt refused for one target and then admitted for another still
    /// holds that first refusal. A later success must not clear the
    /// subscription, or the release that frees the first target would find
    /// nobody to wake.
    #[test]
    fn a_later_success_keeps_an_earlier_refusal_subscribed() {
        let mut budget = RpcTransportSupervisorBudget::new(4, 100, 1, 20).expect("budget");
        budget.max_target_items = 1;
        let supervisor = RpcTransportSupervisor::new(budget);
        let slow = novarocks_cluster_types::testkit::worker_process_id();
        let healthy = novarocks_cluster_types::testkit::worker_process_id();
        let other_attempt = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("another attempt");
        let wake = Arc::new(CountingWake::default());
        let attempt = supervisor
            .register_waiter(wake.clone())
            .expect("this attempt");
        let held = supervisor
            .try_reserve_queue(&other_attempt, slow, RpcTransportLane::Ordinary, 1, 1)
            .expect("another attempt fills the slow target");
        assert_eq!(
            supervisor
                .try_reserve_queue(&attempt, slow, RpcTransportLane::Ordinary, 1, 1)
                .expect_err("the slow target is full"),
            RpcTransportBackpressure::Target
        );
        let admitted = supervisor
            .try_reserve_queue(&attempt, healthy, RpcTransportLane::Ordinary, 1, 1)
            .expect("the healthy target admits this attempt");
        assert_eq!(
            supervisor.snapshot().waiting_attempts,
            1,
            "admitting another target keeps the refusal subscribed"
        );
        assert_eq!(wake.0.load(Ordering::SeqCst), 0, "nothing was released yet");
        drop(held);
        assert_eq!(
            wake.0.load(Ordering::SeqCst),
            1,
            "freeing the slow target wakes the attempt it refused"
        );
        assert_eq!(supervisor.snapshot().waiting_attempts, 0);
        drop(admitted);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }

    #[test]
    fn waiter_registration_is_independent_of_the_process_queue_window() {
        let supervisor = RpcTransportSupervisor::new(
            RpcTransportSupervisorBudget::new(4, 100, 1, 20).expect("valid test budget"),
        );
        let first = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .unwrap();
        let second = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .unwrap();
        assert_eq!(supervisor.inner.state.lock().unwrap().waiters.len(), 2);
        drop((first, second));
        assert!(supervisor.inner.state.lock().unwrap().waiters.is_empty());
    }

    #[test]
    fn exhausted_waiter_identity_does_not_install_a_registration_or_claim_closed() {
        let supervisor = supervisor();
        supervisor.inner.state.lock().unwrap().next_waiter_id = u64::MAX;
        let error = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .unwrap_err();
        assert_eq!(error, RpcTransportRegistrationError::IdentityExhausted);
        use novarocks_execution_types::failure::{
            FailureClass, FailureEvidence, FailureProjection,
        };
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert_eq!(
            error.failure_fact().evidence(),
            FailureEvidence::Originating
        );
        assert_eq!(error.failure_fact().reason().code(), 105);
        assert!(supervisor.inner.state.lock().unwrap().waiters.is_empty());
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }

    #[test]
    fn process_budget_must_fit_the_ordinary_window() {
        assert!(RpcTransportSupervisorBudget::new(2, 19, 1, 20,).is_none());
        assert!(RpcTransportSupervisorBudget::new(1, 40, 2, 20,).is_none());
    }

    #[test]
    fn one_maximum_ordinary_batch_is_always_admissible() {
        let target = novarocks_cluster_types::testkit::worker_process_id();
        let transport = TransportBudget::new(
            2,
            10,
            novarocks_rpc_codec::TransportMessageLimits::DEFAULT,
            2,
            256 * 1024 * 1024,
            4,
            512 * 1024 * 1024,
            Duration::from_secs(1),
        )
        .expect("one ordinary batch fits");
        let supervisor = RpcTransportSupervisor::from_transport(transport)
            .expect("the transport budget proves both windows");
        let wake = Arc::new(CountingWake::default());
        let waiter = supervisor
            .register_waiter(wake)
            .expect("register one attempt");
        let windows =
            crate::task_execution::intent::RequestWindows::for_transport(transport).unwrap();
        let queued = windows.empty_queue_capacity();
        let permit = reserve_for_send(
            &supervisor,
            &waiter,
            target,
            RpcTransportLane::Ordinary,
            transport.max_batch_items(),
            queued,
        );
        assert_eq!(
            supervisor.snapshot(),
            RpcTransportSnapshot {
                retained_items: 2,
                retained_input_bytes: queued,
                ordinary_items: 2,
                ordinary_input_bytes: queued,
                waiting_attempts: 0,
            }
        );
        drop(permit);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }

    #[test]
    fn one_slow_target_across_attempts_cannot_exhaust_a_healthy_targets_window() {
        // Isolate shared-target backpressure from production quote arithmetic.
        let mut budget = RpcTransportSupervisorBudget::new(8, 100, 2, 20).unwrap();
        budget.max_target_items = 4;
        budget.max_target_retained_bytes = 40;
        let supervisor = RpcTransportSupervisor::new(budget);
        let slow = novarocks_cluster_types::testkit::worker_process_id();
        let healthy = novarocks_cluster_types::testkit::worker_process_id();
        let slow_first = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("first attempt");
        let slow_second = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("second attempt");
        let healthy_attempt = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("healthy attempt");

        let first = reserve_for_send(
            &supervisor,
            &slow_first,
            slow,
            RpcTransportLane::Ordinary,
            1,
            20,
        );
        let second = supervisor
            .try_reserve_queue(&slow_second, slow, RpcTransportLane::Ordinary, 1, 20)
            .expect("another attempt can use the remaining target window");
        assert!(
            supervisor
                .try_reserve_queue(&slow_second, slow, RpcTransportLane::Ordinary, 1, 1)
                .is_err(),
            "the same slow target cannot retain more work across attempts"
        );
        let normal = reserve_for_send(
            &supervisor,
            &healthy_attempt,
            healthy,
            RpcTransportLane::Ordinary,
            1,
            20,
        );
        assert_eq!(supervisor.snapshot().retained_input_bytes, 60);
        drop(normal);
        drop(second);
        drop(first);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
        assert!(
            supervisor
                .inner
                .state
                .lock()
                .expect("state")
                .by_target
                .is_empty()
        );
    }

    #[test]
    fn target_item_window_spans_attempts_without_consuming_healthy_capacity() {
        let mut budget = RpcTransportSupervisorBudget::new(4, 100, 1, 20).expect("budget");
        budget.max_target_items = 2;
        let supervisor = RpcTransportSupervisor::new(budget);
        let slow = novarocks_cluster_types::testkit::worker_process_id();
        let healthy = novarocks_cluster_types::testkit::worker_process_id();
        let first_attempt = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("first attempt");
        let second_attempt = supervisor
            .register_waiter(Arc::new(CountingWake::default()))
            .expect("second attempt");
        let first = supervisor
            .try_reserve_queue(&first_attempt, slow, RpcTransportLane::Ordinary, 1, 1)
            .expect("first slow operation");
        let second = supervisor
            .try_reserve_queue(&second_attempt, slow, RpcTransportLane::Ordinary, 1, 1)
            .expect("second slow operation");
        assert!(
            supervisor
                .try_reserve_queue(&second_attempt, slow, RpcTransportLane::Ordinary, 1, 1)
                .is_err(),
            "a third slow operation must respect the shared target count"
        );
        let normal = supervisor
            .try_reserve_queue(&second_attempt, healthy, RpcTransportLane::Ordinary, 1, 1)
            .expect("the other target retains a normal send slot");
        drop(normal);
        drop(second);
        drop(first);
        assert_eq!(supervisor.snapshot(), RpcTransportSnapshot::default());
    }
}
