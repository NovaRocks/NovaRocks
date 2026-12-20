// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Real host instances own the private installation and one-time RF snapshot.
use super::*;

#[test]
fn a_release_seals_the_runtime_filter_observation_and_reports_it() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    let instance = fixture.instances.lock().unwrap()[&node_execution].clone();
    let evidence = instance.seal_runtime_filter_evidence();
    // A read can complete while the catalog and query context remain installed.
    assert!(fixture.query_leases() > 0);
    let snapshot = evidence.runtime_filter().unwrap().bytes();
    let repeat = instance.seal_runtime_filter_evidence();
    assert_eq!(snapshot, repeat.runtime_filter().unwrap().bytes());
    let released = fixture.release(node_execution);
    assert_eq!(snapshot, released.runtime_filter().unwrap().bytes());
    assert_eq!(fixture.query_leases(), 0);
    let telemetry = final_runtime_filter_telemetry(&evidence)
        .expect("the sealed content has a Backend projection")
        .expect("a release that held a participant reports its observation");
    assert!(
        telemetry.available().is_some(),
        "a sealed participant reports an available contribution, not an \
         unavailable reason: {telemetry:?}"
    );
}

/// A backend that installed no participant reports no contribution, which
/// is a different fact from an empty one.
#[test]
fn a_release_without_a_participant_reports_no_contribution() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    let instance = fixture.instances.lock().unwrap()[&node_execution].clone();
    assert!(
        instance
            .seal_runtime_filter_evidence()
            .runtime_filter()
            .is_none()
    );
    assert!(
        fixture.release(node_execution).runtime_filter().is_none(),
        "a query with no runtime filter on this backend must not report an \
         empty contribution"
    );
}

#[cfg(novarocks_dev_controls)]
mod replay {
    use super::*;
    use crate::runtime_filter_envelope::{
        WorkerRuntimeFilterEnvelope, WorkerRuntimeFilterEnvelopeIngress,
    };
    use crate::runtime_filter_ingress::rpc_runtime_filter_envelope_ingress;
    use crate::runtime_filter_participant::tests::{inbound_contribution_install, retry};
    use crate::test_controls::testkit::{Controlled, controlled};
    use novarocks_cluster_types::UniqueId;
    use novarocks_dev_controls::{QueryLifecycleFaultKind, target_binding::ReplayExit};
    use novarocks_worker::runtime_filter::domain::{
        BackendAcceptStatus, BackendParticipantIdentity,
    };

    struct Receiver {
        fixture: Fixture,
        node: NodeExecutionRef,
        control: Controlled,
        ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
        envelope: WorkerRuntimeFilterEnvelope,
    }

    impl Receiver {
        fn accepted() -> Self {
            let fixture = Fixture::new();
            let node = node_execution(1);
            let execution = node.query_execution_id();
            let identity = BackendParticipantIdentity::new(
                UniqueId::new(execution.query_id().high(), execution.query_id().low()),
                execution.attempt_id().get(),
            );
            let (install, envelope) = inbound_contribution_install(identity);
            *fixture.filter_factory.inbound.lock().unwrap() = Some(install);
            fixture
                .establish(
                    node,
                    vec![catalog_properties()],
                    participant_contribution(1),
                    &credential(1, ANNOUNCED_SCOPE, live_until()),
                )
                .unwrap();
            let control = controlled(
                QueryLifecycleFaultKind::RuntimeFilterContributionAckDropRendezvous.as_str(),
            );
            let ingress = rpc_runtime_filter_envelope_ingress(fixture.host.clone());
            assert_eq!(
                ingress.accept(envelope.clone()).status(),
                BackendAcceptStatus::Accepted
            );
            Self {
                fixture,
                node,
                control,
                ingress,
                envelope,
            }
        }

        fn arm(&self) -> Result<(), String> {
            self.ingress.arm_accepted_contribution_retry_rendezvous(
                self.envelope.participant(),
                self.envelope.channel_id(),
                self.envelope.route_identity().as_contribution().unwrap(),
                retry::accepted_claim(&self.control, self.node.query_execution_id()),
            )
        }

        fn instance(&self) -> Arc<dyn NodeExecutionHostInstance> {
            self.fixture.instances.lock().unwrap()[&self.node].clone()
        }
    }

    #[test]
    fn normal_instance_waits_for_the_original_duplicate_before_its_first_snapshot() {
        let receiver = Receiver::accepted();
        receiver.arm().unwrap();
        let instance = receiver.instance();
        let participant = receiver
            .fixture
            .host
            .claim_runtime_filter_participant(receiver.envelope.participant())
            .unwrap();
        let evidence = std::thread::scope(|scope| {
            let sealing = scope.spawn(move || instance.seal_runtime_filter_evidence());
            retry::wait_for_seal(&participant);
            assert!(!sealing.is_finished());
            assert_eq!(
                receiver.ingress.accept(receiver.envelope.clone()).status(),
                BackendAcceptStatus::Duplicate
            );
            sealing.join().unwrap()
        });
        retry::assert_exit(&receiver.control, ReplayExit::Matched);
        let snapshot = participant.capture_runtime_filter_observation();
        let streams = snapshot.producer_streams();
        assert_eq!(streams.len(), 1);
        assert_eq!((streams[0].accepted(), streams[0].duplicate()), (1, 1));
        let released = receiver.fixture.release(receiver.node);
        assert_eq!(
            evidence.runtime_filter().unwrap().bytes(),
            released.runtime_filter().unwrap().bytes()
        );
        assert_eq!(receiver.fixture.query_leases(), 0);
        retry::assert_exit(&receiver.control, ReplayExit::Matched);
    }

    #[test]
    fn seal_before_installation_rejects_the_hold_without_reopening_the_snapshot() {
        let receiver = Receiver::accepted();
        let instance = receiver.instance();
        let evidence = instance.seal_runtime_filter_evidence();
        assert!(receiver.arm().is_err());
        let repeat = instance.seal_runtime_filter_evidence();
        let released = receiver.fixture.release(receiver.node);
        let frozen = evidence.runtime_filter().unwrap().bytes();
        assert_eq!(frozen, repeat.runtime_filter().unwrap().bytes());
        assert_eq!(frozen, released.runtime_filter().unwrap().bytes());
        assert_eq!(receiver.fixture.query_leases(), 0);
    }

    #[test]
    fn instance_release_without_normal_seal_closes_an_armed_receiver() {
        let receiver = Receiver::accepted();
        receiver.arm().unwrap();
        let released = receiver.fixture.release(receiver.node);
        assert!(released.runtime_filter().is_some());
        assert_eq!(receiver.fixture.query_leases(), 0);
        retry::assert_exit(&receiver.control, ReplayExit::Closed);
        assert_eq!(
            receiver.ingress.accept(receiver.envelope.clone()).status(),
            BackendAcceptStatus::Rejected
        );
        retry::assert_exit(&receiver.control, ReplayExit::Closed);
    }
}
