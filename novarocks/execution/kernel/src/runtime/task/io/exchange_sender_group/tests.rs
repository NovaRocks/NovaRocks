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

//! Observe group publication, idleness and the wake-ups its drivers share.

use super::super::exchange::test_support::Fixture;
use super::super::exchange_unit::{
    ExchangeBacklog, ExchangeCallActivity, ExchangeDeliveryCallback, ExchangeDeliverySizing,
    ExchangeDemandCallOutcome, ExchangeDemandCallback, ExchangeDemandEntry, ExchangeGrantWake,
    ExchangeUnitFrame,
};
use super::super::{TaskIoError, TaskIoErrorKind, TaskIoOperation};
use super::*;
use crate::runtime::endpoint::RuntimeEndpoint;
use crate::task_execution::domain::ExchangeEdgeId;
use novarocks_cluster_types::UniqueId;
use novarocks_resource_api::stop::StopToken;
use std::sync::atomic::AtomicBool;

#[test]
fn busy_diagnostic_sampling_does_not_wait_or_report_an_empty_group() {
    let group = super::ExchangeSenderGroup::new();
    let guard = group.state.lock().unwrap();
    assert!(group.try_diagnostic_state().is_none());
    drop(guard);
    assert_eq!(group.try_diagnostic_state().as_deref(), Some("unbound"));
}

#[test]
fn gate_withdrawal_between_driver_snapshot_and_publication_is_not_a_failure() {
    let fixture = Fixture::new();
    let source = UniqueId::new(811, 1);
    let destination = UniqueId::new(812, 1);
    let stream = fixture.stream(source, destination, 7, 0);
    let destination_key = ExchangeDestinationKey::new(stream.destination(), 7);
    let edge = ExchangeEdgeId::new(1).unwrap();
    let gates = ExchangeEdgeGates::try_new([(edge, vec![destination_key])]).unwrap();
    gates.open(&[edge]).unwrap();
    let group = ExchangeSenderGroup::new();
    group
        .bind(
            fixture.state(source).error_state(),
            vec![ExchangeStreamSenderConfig {
                stream,
                destination: crate::runtime::endpoint::RuntimeEndpoint::new("127.0.0.1", 9090)
                    .unwrap(),
                sender_count: 1,
                delivery: ExchangeDeliveryRequirement::DemandDriven,
                retry_delay: std::time::Duration::from_millis(10),
            }],
            fixture.transport.clone(),
            fixture.runtime.exchange_unit_scheduler(),
            gates.clone(),
            None,
        )
        .unwrap();
    // The driver already observed Open. The real gate-owner operation can
    // run before either local publication boundary is entered.
    assert_eq!(
        gates.gate_for_destination(destination_key).unwrap().state(),
        EdgeSendState::Open
    );
    gates.close_destination_normally(destination_key).unwrap();
    assert_eq!(
        group.entry(stream).unwrap().sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert_eq!(
        group
            .publish(
                stream,
                &ExchangeRetainedPayload::new(b"never sent".to_vec()),
                2,
            )
            .unwrap(),
        GroupPublication::Withdrawn
    );
    assert_eq!(group.finish(stream).unwrap(), GroupPublication::Withdrawn);
    let snapshot = group.entry(stream).unwrap().sender.snapshot();
    assert_eq!(snapshot.retention.produced_through, 0);
    assert!(group.failure().is_none());
    assert!(fixture.state(source).error_state().error().is_none());
    assert!(group.is_idle());
}

/// Keeps every demand call in flight until the test ends it.
#[derive(Default)]
struct HoldingTransport {
    demands: Mutex<Vec<(ExchangeCallActivity, ExchangeDemandCallback)>>,
}
impl ExchangeFrameTransmitter for HoldingTransport {
    fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
        true
    }
    fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
        true
    }
    fn deliver_unit(
        &self,
        _: ExchangeUnitFrame,
        _: StopToken,
        _: ExchangeCallActivity,
        _: ExchangeDeliveryCallback,
    ) {
        panic!("a stream without credit attempted delivery")
    }
    fn register_unit_demands(
        &self,
        _: RuntimeEndpoint,
        _: Vec<ExchangeDemandEntry>,
        _: StopToken,
        activity: ExchangeCallActivity,
        done: ExchangeDemandCallback,
    ) {
        self.demands.lock().unwrap().push((activity, done));
    }
    fn watch_unit_facts(
        &self,
        _: RuntimeEndpoint,
        _: ExchangeStreamIdentity,
        _: ExchangeGrantWake,
    ) -> Result<crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration, FailureFact>
    {
        Ok(super::super::exchange_unit::ExchangeGrantRegistration::new(
            || {},
        ))
    }
    fn schedule_unit_retry(
        &self,
        _: std::time::Duration,
        _: ExchangeCallActivity,
        _: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
    ) {
        panic!("a stopped stream attempted a retry")
    }
}

#[test]
fn the_last_local_call_wakes_every_waiter_even_if_its_captures_panic() {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    struct Capture {
        panics: bool,
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            if self.panics {
                panic!("capture destruction failed");
            }
        }
    }

    for panics in [false, true] {
        let manager = LocalMemoryManager::for_worker(64 << 20, 0, 16 << 20).unwrap();
        let query = manager.open_query(ExternalRef::new(5, 7), None).unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let fixture = Fixture::new();
        let source = UniqueId::new(821, 1);
        let stream = fixture.stream(source, UniqueId::new(822, 1), 7, 0);
        let destination_key =
            ExchangeDestinationKey::new(stream.destination(), stream.destination_node().get());
        let edge = ExchangeEdgeId::new(1).unwrap();
        let gates = ExchangeEdgeGates::try_new([(edge, vec![destination_key])]).unwrap();
        gates.open(&[edge]).unwrap();
        let control = fixture.state(source).error_state();
        let transport = Arc::new(HoldingTransport::default());
        let group = ExchangeSenderGroup::new();
        group
            .bind_with_memory(
                control.clone(),
                vec![ExchangeStreamSenderConfig {
                    stream,
                    destination: RuntimeEndpoint::new("127.0.0.1", 9090).unwrap(),
                    sender_count: 1,
                    delivery: ExchangeDeliveryRequirement::DemandDriven,
                    retry_delay: std::time::Duration::from_millis(10),
                }],
                transport.clone(),
                fixture.runtime.exchange_unit_scheduler(),
                gates,
                None,
                Some(&scope),
                None,
            )
            .unwrap();
        // Each waiter looks at the group only when the group wakes it.
        let waiters = [(); 2].map(|()| {
            let saw_idle = Arc::new(AtomicBool::new(false));
            let seen = saw_idle.clone();
            let waited = Arc::downgrade(&group);
            group.observable().add_observer(Arc::new(move || {
                if waited.upgrade().is_some_and(|group| group.is_idle()) {
                    seen.store(true, Ordering::Release);
                }
            }));
            saw_idle
        });
        group
            .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
            .unwrap();
        group.cancel();
        let (activity, done) = {
            let mut demands = transport.demands.lock().unwrap();
            assert_eq!(demands.len(), 1);
            demands.pop().unwrap()
        };
        done(ExchangeDemandCallOutcome::Unknown(
            "cancelled locally".into(),
        ));
        assert!(!group.is_idle(), "the last call has not exited");
        assert!(waiters.iter().all(|idle| !idle.load(Ordering::Acquire)));

        // End the call as the RPC adapter does, whose own tests cover how it
        // isolates the panic: captures, cleanup report, then the activity.
        let capture = Capture { panics };
        let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(capture)));
        assert_eq!(dropped.is_err(), panics);
        if panics {
            activity.report_cleanup(TaskIoError::new(
                TaskIoOperation::ExchangeTransmit,
                TaskIoErrorKind::Internal,
                "capture destruction failed",
            ));
        }
        drop(activity);

        assert!(
            waiters.iter().all(|idle| idle.load(Ordering::Acquire)),
            "panics={panics}"
        );
        assert!(group.failure().is_none());
        assert!(
            control.error().is_none(),
            "a cleanup error does not fail the Task"
        );
    }
}

#[test]
fn a_panicking_completion_reports_once_without_reentering_the_callback() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let failed = failures.clone();
    let done = super::super::exchange_unit::supervised(
        move |()| {
            observed.fetch_add(1, Ordering::Relaxed);
            panic!("control callback failed");
        },
        move || {
            failed.fetch_add(1, Ordering::Relaxed);
        },
    );
    done(());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(failures.load(Ordering::Relaxed), 1);
}
