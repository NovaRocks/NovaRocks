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
use super::super::{
    ExchangeReceiverKey, ExchangeReceiverRegistration, TaskIoError, TaskIoErrorKind,
    TaskIoOperation,
};
use super::*;
use crate::runtime::endpoint::RuntimeEndpoint;
use crate::task_execution::domain::ExchangeEdgeId;
use novarocks_cluster_types::UniqueId;
use std::sync::atomic::AtomicBool;
use tokio_util::sync::CancellationToken;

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
    let key = ExchangeReceiverKey {
        task: fixture.task(destination),
        node_id: 7,
    };
    let factory = fixture.creation(destination);
    let declaration = crate::exec::chunk::typed_fixture::layout(
        Arc::new(arrow::datatypes::Schema::empty()),
        &[],
        &[],
    );
    fixture
        .port
        .register({
            let expected_chunk_schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
            ExchangeReceiverRegistration {
                key,
                expected_senders: 1,
                wire_chunk_schema: expected_chunk_schema.clone(),
                expected_chunk_schema,
                column_binding: crate::runtime::exchange::ExchangeColumnBinding::Positional,
                creation_factory: factory,
            }
        })
        .unwrap();
    fixture.bind(key, &[source]);
    let stream = fixture.stream(source, destination, key.node_id, 0);
    let destination_key = ExchangeDestinationKey::new(stream.destination(), key.node_id);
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
    fixture.port.cancel(key);
    fixture.port.remove(key);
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
        _: CancellationToken,
        _: ExchangeCallActivity,
        _: ExchangeDeliveryCallback,
    ) {
        panic!("a stream without credit attempted delivery")
    }
    fn register_unit_demands(
        &self,
        _: RuntimeEndpoint,
        _: Vec<ExchangeDemandEntry>,
        _: CancellationToken,
        activity: ExchangeCallActivity,
        done: ExchangeDemandCallback,
    ) {
        self.demands.lock().unwrap().push((activity, done));
    }
    fn notify_sender_stopped(&self, _: &RuntimeEndpoint, _: ExchangeStreamIdentity) {}
    fn watch_unit_facts(
        &self,
        _: RuntimeEndpoint,
        _: ExchangeStreamIdentity,
        _: ExchangeGrantWake,
    ) -> Result<(), FailureFact> {
        Ok(())
    }
    fn forget_unit_facts(&self, _: ExchangeStreamIdentity) {}
    fn schedule_unit_retry(
        &self,
        _: std::time::Duration,
        _: ExchangeCallActivity,
        _: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), FailureFact> {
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
            .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()))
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
