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

//! The actual process-funded callback is admitted once before host capture.
//! Its unused withdrawal retires the original input position, never a host body.

use super::*;

#[test]
fn original_process_callback_is_unique_and_withdraws_without_inventing_execution_exit() {
    let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let materialize = fixture.materialize();
    let binding = fixture.binding(node_execution_actor(), &materialize);
    fixture
        .service
        .adopt_node_execution(&materialize, binding)
        .unwrap();
    fixture.complete_materialize_handoff(materialize);
    let address = fixture.service.node_execution(fixture.identity).unwrap();
    let mut host = address.lock().unwrap();
    let child = host.scope().clone();
    let baseline = child.snapshot().unwrap();
    let before = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    let root_before = fixture.runtime.snapshot(control_actor()).unwrap();
    host.admit_lifecycle().unwrap();
    let admitted = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    assert_eq!(admitted.standing_inputs, before.standing_inputs + 1);
    assert_eq!(admitted.inputs, before.inputs);
    assert_eq!(
        fixture.runtime.snapshot(control_actor()).unwrap(),
        root_before
    );
    assert_eq!(child.snapshot().unwrap(), baseline);
    assert!(matches!(
        host.admit_lifecycle(),
        Err(NodeExecutionHostError::Io(
            NodeExecutionIoError::AlreadyAdmitted
        ))
    ));
    assert_eq!(
        fixture.runtime.snapshot(node_execution_actor()).unwrap(),
        admitted
    );
    let callback = host.resources.lifecycle.as_mut().unwrap();
    callback.withdraw_unused().unwrap();
    callback.withdraw_unused().unwrap();
    let withdrawn = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    assert_eq!(withdrawn.standing_inputs, before.standing_inputs);
    assert_eq!(withdrawn.inputs, before.inputs);
    assert_eq!(child.snapshot().unwrap(), baseline);
    assert!(
        child.gates().is_ok(),
        "withdrawing an unused callback is not Scope removal"
    );
    assert!(host.resources.lifecycle.is_some());
    drop(host);
    let (host, retirement) = fixture.actual_model_refusal_retirement();
    fixture.finish_retired_node_execution(host, retirement);
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_header_and_abort_share_one_directory_and_only_the_elected_host_can_receive_a_close() {
    use loom::sync::{Arc as Shared, Mutex};
    use novarocks_execution_types::{AbortCause, OperationOutcome};
    use novarocks_worker_decisions::{
        control::{ControlConfig, ControlCore, ControlEffect, ControlInput, ControlReplyBody},
        creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, RequestReplyTag},
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    #[derive(Default)]
    struct Reservations(usize);
    impl AdmissionPort for Reservations {
        fn try_reserve(&mut self, _need: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            self.0 += 1;
            assert_eq!(self.0, 1);
            Ok(NonZeroU64::MIN)
        }
    }
    loom::model(|| {
        use crate::control_runtime::actors::tests::{initial_establishment, node_execution};
        let participant = node_execution();
        let now = MonotonicInstant::ORIGIN;
        let root = ControlCore::new(
            participant.worker_process_id(),
            ControlConfig {
                info_max_age: std::time::Duration::from_secs(60),
            },
            now,
        )
        .unwrap();
        // Directory order is the actual control actor's exclusion boundary.
        let owner = Shared::new(Mutex::new((root, Reservations::default())));
        let enter = owner.clone();
        let header = initial_establishment();
        let deadline = now.saturating_add(std::time::Duration::from_secs(10));
        let create = loom::thread::spawn(move || {
            let mut guard = enter.lock().unwrap();
            let (root, capacity) = &mut *guard;
            let request = RequestReplyTag {
                token: NonZeroU64::MIN,
                operation: header.operation,
                deadline,
            };
            root.handle_request(
                now,
                request,
                ControlInput::CreationHeader {
                    request: request.operation,
                    node_execution: participant,
                    payload: header.payload,
                    semantics: header.semantics,
                    generation: NonZeroU64::MIN,
                },
                capacity,
            )
            .unwrap()
        });

        let leave = owner.clone();
        let abort = loom::thread::spawn(move || {
            let mut guard = leave.lock().unwrap();
            let (root, capacity) = &mut *guard;
            let request = RequestReplyTag {
                token: NonZeroU64::new(2).unwrap(),
                operation: operation(2),
                deadline,
            };
            root.handle_request(
                now,
                request,
                ControlInput::Abort {
                    node_execution: participant,
                    cause: AbortCause::QueryFailed,
                },
                capacity,
            )
            .unwrap()
        });
        let opened = create.join().unwrap();
        let closed = abort.join().unwrap();
        let (root, capacity) = &*owner.lock().unwrap();
        assert_eq!(root.retention_inventory().directory_records, 1);
        if capacity.0 == 0 {
            assert!(
                matches!(&opened.requests[0].body,ControlReplyBody::NodeExecution(ack)
            if ack.outcome==OperationOutcome::NodeExecutionTerminalReceipt&&ack.receipt.termination_cause()==Some(AbortCause::QueryFailed))
            );
            assert!(
                matches!(&closed.requests[0].body,ControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted)
            );
            assert!(opened.effects.is_empty() && closed.effects.is_empty());
        } else {
            assert!(opened.requests.is_empty() && closed.requests.is_empty());
            assert!(
                matches!(opened.effects.as_slice(),[ControlEffect::Materialize{node_execution,..}] if *node_execution==participant)
            );
            assert!(
                matches!(closed.effects.as_slice(),[ControlEffect::RouteClose{node_execution,..}] if *node_execution==participant)
            );
        }
    });
}
