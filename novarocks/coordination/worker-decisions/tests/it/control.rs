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

use super::fixtures::*;
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, OperationOutcome, QueryExecutionId, QueryId,
};
use novarocks_worker_decisions::{
    control::ControlInput, creation::RequestReplyTag, node_execution::RequestResult,
};
use std::num::NonZeroU64;

fn request(ordinal: u64, operation_number: u8, deadline: u64) -> RequestReplyTag {
    let token = NonZeroU64::new(ordinal).unwrap();
    RequestReplyTag {
        token,
        operation: operation(operation_number),
        deadline: at(deadline),
    }
}

#[test]
fn existing_routes_keep_independent_tokens_before_and_after_materialization() {
    for materialized in [false, true] {
        let mut root = control();
        let mut port = Port::default();

        let original = request(1, 2, 100);
        let first = root
            .handle_request(at(0), original, active_header_input(1), &mut port)
            .unwrap();
        assert!(first.requests.is_empty());
        let (node_execution, decision) = active_decision_from_original_materialization(&first);
        let finish = || ControlInput::HeaderDecided {
            node_execution,
            decision: decision.clone(),
        };
        let mut routes = Vec::new();
        if materialized {
            let reply = root.handle(at(0), finish(), &mut port).unwrap();
            assert_eq!(reply.requests.len(), 1);
            assert_eq!(reply.requests[0].request, original);
            assert_eq!(
                reply.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Accepted)
            );
            routes.push(3);
        }
        routes.push(4);
        let mut pending = Vec::new();
        for ordinal in routes {
            let tag = request(ordinal, 2, 100);
            let step = root
                .handle_request(at(0), tag, active_header_input(ordinal), &mut port)
                .unwrap();
            assert_eq!(routed_header_request(&step).1.request, tag);
            pending.push((tag, step));
        }
        for (tag, step) in pending.into_iter().rev() {
            let reply = finish_routed_header(
                &mut root,
                &mut port,
                &step,
                0,
                0,
                Ok(OperationOutcome::Idempotent),
            );
            assert_eq!(reply.requests.len(), 1);
            assert_eq!(reply.requests[0].request, tag);
            assert_eq!(
                reply.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Idempotent)
            );
        }
        if !materialized {
            let reply = root.handle(at(0), finish(), &mut port).unwrap();
            assert_eq!(reply.requests.len(), 1);
            assert_eq!(reply.requests[0].request, original);
        }
        assert_eq!(port.calls.len(), 1);
    }
}

#[test]
fn routed_waiters_do_not_block_another_acquire_or_establish() {
    for acquire in [false, true] {
        let mut root = control();
        let mut port = Port::default();

        let original = request(2, 2, 100);
        let first = root
            .handle_request(at(0), original, active_header_input(1), &mut port)
            .unwrap();
        assert!(first.requests.is_empty());
        let second = request(3, 2, 20);
        let routed = root
            .handle_request(at(2), second, active_header_input(1), &mut port)
            .unwrap();
        assert_eq!(routed_header_request(&routed).1.request, second);

        let next = request(4, if acquire { 8 } else { 2 }, 20);

        let input = if acquire {
            let another = NodeExecutionRef::new(
                QueryExecutionId::new(QueryId::new(7002, 8002), AttemptId::new(1).unwrap())
                    .unwrap(),
                node_execution().coordinator_process_id(),
                node_execution().worker_process_id(),
            );
            ControlInput::CreationHeader {
                request: next.operation,
                node_execution: another,
                payload: novarocks_worker_decisions::creation::PayloadId(8),
                semantics: semantics(),
                generation: NonZeroU64::MIN,
            }
        } else {
            active_header_input(1)
        };
        let step = root.handle_request(at(3), next, input, &mut port).unwrap();
        if acquire {
            assert!(matches!(
                step.effects.as_slice(),
                [novarocks_worker_decisions::control::ControlEffect::Materialize { .. }]
            ));
        } else {
            assert_eq!(routed_header_request(&step).1.request, next);
            let reply = finish_routed_header(
                &mut root,
                &mut port,
                &step,
                3,
                3,
                Ok(OperationOutcome::Idempotent),
            );
            assert_eq!(reply.requests[0].request, next);
        }
        let reply = finish_routed_header(
            &mut root,
            &mut port,
            &routed,
            4,
            2,
            Ok(OperationOutcome::Idempotent),
        );
        assert_eq!(reply.requests[0].request, second);
        assert_eq!(port.calls.len(), 1 + usize::from(acquire));
    }
}

#[test]
fn local_work_failure_requests_one_abort_even_before_a_task_exists() {
    use novarocks_execution_types::{AbortCause, NodeExecutionState};
    use novarocks_worker_decisions::node_execution::{NodeExecutionEffect, NodeExecutionInput};
    for active in [false, true] {
        let mut owner = core();
        let mut port = Port::default();
        if active {
            activate(&mut owner, &mut port);
        }
        let first = owner
            .handle(at(0), NodeExecutionInput::HostWorkFailed, &mut port)
            .unwrap();
        assert_eq!(owner.state(), NodeExecutionState::Aborting);
        assert!(first.effects.iter().any(|effect| matches!(effect,
            NodeExecutionEffect::CloseExternalAdmission { close, .. }
                if close.abort_cause() == Some(AbortCause::QueryFailed))));
        let again = owner
            .handle(at(0), NodeExecutionInput::HostWorkFailed, &mut port)
            .unwrap();
        assert!(
            !again
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::CloseExternalAdmission { .. }))
        );
    }
}

mod header_routes {
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_execution_types::{
        ContentFingerprint, CredentialDomainId, CredentialEpoch, NodeExecutionRef,
        NodeExecutionState, OperationOutcome, TaskOperationId,
    };
    use novarocks_worker_decisions::{
        control::{
            ControlConfig, ControlCore, ControlEffect, ControlInput, ControlReplyBody, ControlStep,
            HeaderFacts,
        },
        creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
        node_execution::{
            DomainRefusal, HeaderClaim, HeaderDecision, HeaderReplayRequest, RequestResult,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    use std::time::Duration;

    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn bytes(value: u8) -> [u8; 16] {
        let mut bytes = [value; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        bytes
    }
    fn operation(value: u8) -> TaskOperationId {
        TaskOperationId::try_from_bytes(bytes(value)).unwrap()
    }
    fn node_execution(value: u64) -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(
                QueryId::new(
                    i64::try_from(7000 + value).unwrap(),
                    i64::try_from(8000 + value).unwrap(),
                ),
                AttemptId::new(1).unwrap(),
            )
            .unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
            WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
        )
    }
    fn request(token: u64, operation: TaskOperationId, deadline: u64) -> RequestReplyTag {
        RequestReplyTag {
            token: NonZeroU64::new(token).unwrap(),
            operation,
            deadline: at(deadline),
        }
    }
    fn semantics() -> HeaderFacts {
        HeaderFacts {
            catalog: ContentFingerprint::from_bytes([1; 16]),
            shared_filter: ContentFingerprint::from_bytes([2; 16]),
            identity: novarocks_execution_types::operation_identity_fingerprint(
                &novarocks_execution_types::OperationIdentity::Background,
            ),
            query_options: ContentFingerprint::from_bytes([3; 16]),
            credential_domain_id: CredentialDomainId::new(1),
            credential_epoch: CredentialEpoch::new(1).unwrap(),
        }
    }
    #[derive(Default)]
    struct AdmissionStub {
        calls: Vec<AdmissionNeed>,
        next: u64,
    }
    impl AdmissionPort for AdmissionStub {
        fn try_reserve(&mut self, need: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            self.calls.push(need);
            self.next += 1;
            Ok(NonZeroU64::new(self.next).unwrap())
        }
    }
    struct Fixture {
        root: ControlCore,
        capacity: AdmissionStub,
        original: RequestReplyTag,
    }
    impl Fixture {
        fn new(original_deadline: u64) -> Self {
            let root = ControlCore::new(
                node_execution(1).worker_process_id(),
                ControlConfig {
                    info_max_age: Duration::from_secs(120),
                },
                at(0),
            )
            .unwrap();
            let mut f = Self {
                root,
                capacity: AdmissionStub::default(),
                original: request(2, operation(2), original_deadline),
            };
            let input = f.establish(f.original, PayloadId(1), semantics());
            let fresh = f
                .root
                .handle_request(at(1), f.original, input, &mut f.capacity)
                .unwrap();
            assert_eq!(
                fresh.effects,
                [ControlEffect::Materialize {
                    node_execution: node_execution(1),
                    header: HeaderClaim {
                        operation: f.original.operation,
                        payload: PayloadId(1),
                        semantics: semantics(),
                        elected_at: at(1),
                    },
                    reservation: NonZeroU64::new(1).unwrap(),
                    generation: NonZeroU64::new(1).unwrap(),
                }]
            );
            assert!(fresh.requests.is_empty());
            assert_eq!(
                f.root.route(node_execution(1)),
                NodeExecutionState::Establishing
            );
            f.assert_original_admissions();
            f
        }
        fn establish(
            &self,
            request: RequestReplyTag,
            payload: PayloadId,
            semantics: HeaderFacts,
        ) -> ControlInput {
            ControlInput::CreationHeader {
                request: request.operation,
                node_execution: node_execution(1),

                payload,
                semantics,
                generation: NonZeroU64::new(1).unwrap(),
            }
        }
        fn event(&mut self, now: u64, input: ControlInput) -> ControlStep {
            self.root
                .handle(at(now), input, &mut self.capacity)
                .unwrap()
        }
        fn route(
            &mut self,
            now: u64,
            request: RequestReplyTag,
            payload: PayloadId,
            semantics: HeaderFacts,
        ) -> ControlStep {
            let input = self.establish(request, payload, semantics);
            let step = self
                .root
                .handle_request(at(now), request, input, &mut self.capacity)
                .unwrap();
            assert_eq!(
                step.effects,
                [ControlEffect::RouteHeader {
                    node_execution: node_execution(1),
                    request: HeaderReplayRequest {
                        request,

                        payload,
                        semantics
                    }
                }]
            );
            assert!(step.requests.is_empty());

            self.assert_original_admissions();
            step
        }
        fn decide_original(
            &mut self,
            now: u64,
            state: NodeExecutionState,
            outcome: OperationOutcome,
        ) -> ControlStep {
            self.event(
            now,
            ControlInput::HeaderDecided {
                node_execution: node_execution(1),
                decision: HeaderDecision {
                    state,
                    outcome: Ok(outcome),
                    acknowledgement: Some(novarocks_worker_decisions::node_execution::NodeExecutionAcknowledgement {
                        outcome,
                        receipt: std::sync::Arc::new(novarocks_execution_types::NodeExecutionReceipt::new(
                            node_execution(1), state,
)),

                    }),
                    decided_at: at(now),
                },
            },
        )
        }
        fn complete_route(
            &mut self,
            now: u64,
            request: RequestReplyTag,
            decided_at: u64,
            result: Result<OperationOutcome, DomainRefusal>,
        ) -> ControlStep {
            self.event(
                now,
                ControlInput::RoutedHeaderFinished {
                    node_execution: node_execution(1),
                    request,
                    result,
                    acknowledgement: None,
                    decided_at: at(decided_at),
                },
            )
        }
        fn assert_original_admissions(&self) {
            assert_eq!(
                self.capacity.calls,
                [AdmissionNeed::NodeExecution {
                    node_execution: node_execution(1),
                    generation: NonZeroU64::new(1).unwrap()
                }]
            );
        }
    }
    fn assert_verdict(step: &ControlStep, expected: RequestReplyTag, outcome: RequestResult) {
        assert_eq!(step.requests.len(), 1);
        assert_eq!(step.requests[0].request, expected);
        assert_eq!(step.requests[0].result, outcome);
        assert_eq!(step.requests[0].body, ControlReplyBody::Verdict(outcome));
    }

    fn assert_header_acknowledgement(
        step: &ControlStep,
        expected: RequestReplyTag,
        outcome: OperationOutcome,
        state: NodeExecutionState,
    ) {
        assert_eq!(step.requests.len(), 1);
        assert_eq!(step.requests[0].request, expected);
        assert_eq!(step.requests[0].result, RequestResult::Outcome(outcome));
        let ControlReplyBody::NodeExecution(ack) = &step.requests[0].body else {
            panic!("the original entity decision keeps its complete NodeExecution acknowledgement");
        };
        assert_eq!(ack.outcome, outcome);
        assert_eq!(ack.receipt.node_execution(), node_execution(1));
        assert_eq!(ack.receipt.state(), state);
        assert!(
            ack.receipt.domains().is_empty(),
            "this fixture's original M authors no domain journal"
        );
        assert_eq!(ack.receipt.termination_cause(), None);
    }

    #[test]
    fn same_operation_routes_each_existing_node_execution_request_without_joining_the_original_materialization()
     {
        let mut f = Fixture::new(8);
        let second = request(3, f.original.operation, 6);
        let changed = HeaderFacts {
            catalog: ContentFingerprint::from_bytes([9; 16]),
            ..semantics()
        };
        // Even incompatible candidate facts go to the actual NodeExecution, not the
        // Root's original operation body or a second node execution admission.
        f.route(2, second, PayloadId(9), changed);
        let first = f.decide_original(4, NodeExecutionState::Active, OperationOutcome::Accepted);
        assert_header_acknowledgement(
            &first,
            f.original,
            OperationOutcome::Accepted,
            NodeExecutionState::Active,
        );
        // The read was decided before its own deadline; delivery after that
        // deadline must not substitute the Root's current time or first body.
        let replay = f.complete_route(9, second, 5, Ok(OperationOutcome::NodeExecutionConflict));
        assert_verdict(
            &replay,
            second,
            RequestResult::Outcome(OperationOutcome::NodeExecutionConflict),
        );
        let third = request(4, f.original.operation, 20);
        f.route(10, third, PayloadId(1), semantics());
        let old = f.complete_route(10, second, 5, Ok(OperationOutcome::NodeExecutionConflict));
        assert!(old.requests.is_empty() && old.effects.is_empty());
        let current = f.complete_route(11, third, 10, Ok(OperationOutcome::Idempotent));
        assert_verdict(
            &current,
            third,
            RequestResult::Outcome(OperationOutcome::Idempotent),
        );
        assert_eq!(f.root.route(node_execution(1)), NodeExecutionState::Active);
        f.assert_original_admissions();
    }

    #[test]
    fn wrong_route_correlation_or_decision_time_cannot_consume_the_original_pending_token() {
        for wrong in 0..7 {
            let mut f = Fixture::new(100);
            let second = request(3, f.original.operation, 20);
            f.route(2, second, PayloadId(1), semantics());
            let mut candidate = second;
            let mut target = node_execution(1);
            let mut decided_at = at(3);
            let mut result = Ok(OperationOutcome::NodeExecutionConflict);
            match wrong {
                0 => target = node_execution(2),
                1 => candidate.operation = operation(9),
                2 => candidate.deadline = at(21),
                3 => candidate = f.original, // M's original R was not routed.
                4 => decided_at = at(6),     // Future relative to delivery at 5.
                5 => decided_at = at(1),     // Before this exact route's issue at 2.
                _ => result = Ok(OperationOutcome::Accepted),
            }
            let refused = f
                .root
                .handle(
                    at(5),
                    ControlInput::RoutedHeaderFinished {
                        node_execution: target,
                        request: candidate,
                        result,
                        acknowledgement: None,
                        decided_at,
                    },
                    &mut f.capacity,
                )
                .is_err();
            assert!(refused, "malformed route fact {wrong}");
            f.assert_original_admissions();
            assert_eq!(
                f.root.route(node_execution(1)),
                NodeExecutionState::Establishing
            );
            let valid = f.complete_route(6, second, 3, Ok(OperationOutcome::NodeExecutionConflict));
            assert_verdict(
                &valid,
                second,
                RequestResult::Outcome(OperationOutcome::NodeExecutionConflict),
            );
            let original =
                f.decide_original(7, NodeExecutionState::Active, OperationOutcome::Accepted);
            assert_header_acknowledgement(
                &original,
                f.original,
                OperationOutcome::Accepted,
                NodeExecutionState::Active,
            );
        }
    }

    #[test]
    fn exact_deadline_cancels_only_the_original_route_and_late_returns_do_not_settle_a_new_rpc() {
        let mut f = Fixture::new(100);
        let second = request(3, f.original.operation, 5);
        f.route(2, second, PayloadId(1), semantics());
        let expired = f.event(5, ControlInput::Tick);
        assert_verdict(&expired, second, RequestResult::TimeoutWhileAccepted);
        assert!(expired.effects.contains(&ControlEffect::CancelHeaderRoute {
            node_execution: node_execution(1),
            request: second
        }));
        assert_eq!(
            f.root.route(node_execution(1)),
            NodeExecutionState::Establishing
        );
        let third = request(4, f.original.operation, 10);
        f.route(6, third, PayloadId(1), semantics());
        let late = f.complete_route(6, second, 4, Ok(OperationOutcome::NodeExecutionConflict));
        assert!(late.requests.is_empty() && late.effects.is_empty());
        let current = f.complete_route(7, third, 7, Ok(OperationOutcome::NodeExecutionConflict));
        assert_verdict(
            &current,
            third,
            RequestResult::Outcome(OperationOutcome::NodeExecutionConflict),
        );
        let original = f.decide_original(8, NodeExecutionState::Active, OperationOutcome::Accepted);
        assert_header_acknowledgement(
            &original,
            f.original,
            OperationOutcome::Accepted,
            NodeExecutionState::Active,
        );
        f.assert_original_admissions();
    }

    #[test]
    fn a_node_execution_decision_at_the_exact_rpc_deadline_is_timeout_even_if_delivered_later() {
        let mut f = Fixture::new(100);
        let second = request(3, f.original.operation, 5);
        f.route(2, second, PayloadId(1), semantics());
        let result = f.complete_route(6, second, 5, Ok(OperationOutcome::NodeExecutionConflict));
        assert_verdict(&result, second, RequestResult::TimeoutWhileAccepted);
        assert!(!result.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Materialize { .. } | ControlEffect::RouteHeader { .. }
        )));
        f.assert_original_admissions();
    }

    #[test]
    fn existing_closing_and_retained_node_executions_still_choose_their_own_replay_verdict() {
        for state in [
            NodeExecutionState::Aborting,
            NodeExecutionState::Releasing,
            NodeExecutionState::TerminalRetained,
        ] {
            let mut f = Fixture::new(100);
            let original =
                f.decide_original(2, state, OperationOutcome::NodeExecutionTerminalReceipt);
            assert_header_acknowledgement(
                &original,
                f.original,
                OperationOutcome::NodeExecutionTerminalReceipt,
                state,
            );
            let second = request(3, f.original.operation, 10);
            f.route(3, second, PayloadId(1), semantics());
            assert_eq!(f.root.route(node_execution(1)), state);
            let result = f.complete_route(
                4,
                second,
                3,
                Ok(OperationOutcome::NodeExecutionTerminalReceipt),
            );
            assert_verdict(
                &result,
                second,
                RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt),
            );
            assert_eq!(f.root.route(node_execution(1)), state);
            f.assert_original_admissions();
        }
    }

    #[test]
    fn permanent_fence_and_original_node_execution_expiry_win_until_actual_route_removal() {
        let mut f = Fixture::new(100);
        f.event(
            2,
            ControlInput::FenceCoordinator {
                coordinator: node_execution(1).coordinator_process_id(),
            },
        );
        let probe = request(3, f.original.operation, 2);
        let input = f.establish(probe, PayloadId(1), semantics());
        let fenced = f
            .root
            .handle_request(at(2), probe, input, &mut f.capacity)
            .unwrap();
        assert_verdict(
            &fenced,
            probe,
            RequestResult::Outcome(OperationOutcome::Gone),
        );
        assert!(fenced.effects.is_empty());
        f.assert_original_admissions();

        let mut f = Fixture::new(100);
        f.decide_original(
            2,
            NodeExecutionState::TerminalRetained,
            OperationOutcome::NodeExecutionTerminalReceipt,
        );
        // Terminal M cannot prove execution exit. These explicit original facts
        // model P06 retirement and NodeExecutionCore's H, not an actual Backend exit.
        f.event(
            2,
            ControlInput::ExecutionRetired {
                decision: None,
                node_execution: node_execution(1),
                retirement: NonZeroU64::new(3).unwrap(),
            },
        );
        let removing = f.event(
            122,
            ControlInput::NodeExecutionExpired {
                decision: None,
                node_execution: node_execution(1),
                retirement: NonZeroU64::new(3).unwrap(),
            },
        );
        assert!(removing.effects.contains(&ControlEffect::RemoveHost {
            node_execution: node_execution(1)
        }));
        // The original expired NodeExecution still owns Gone until its actual route is
        // removed. Its fact takes priority even at this new request's deadline.
        let probe = request(3, f.original.operation, 122);
        let input = f.establish(probe, PayloadId(1), semantics());
        let gone = f
            .root
            .handle_request(at(122), probe, input, &mut f.capacity)
            .unwrap();
        assert_verdict(&gone, probe, RequestResult::Outcome(OperationOutcome::Gone));
        assert!(gone.effects.is_empty());
        // These are pure protocol inputs, not claims of an actual Backend removal.
        f.event(
            123,
            ControlInput::HostRemoved {
                node_execution: node_execution(1),
            },
        );
        assert_eq!(f.root.route(node_execution(1)), NodeExecutionState::Absent);
        // No second Root-owned Gone timer survives the original request horizon.
        // An expired new request sees its own deadline without issuing admission.
        let probe = request(4, f.original.operation, 124);
        let input = f.establish(probe, PayloadId(1), semantics());
        let absent = f
            .root
            .handle_request(at(124), probe, input, &mut f.capacity)
            .unwrap();
        assert_verdict(
            &absent,
            probe,
            RequestResult::Outcome(OperationOutcome::OperationTimedOut),
        );
        assert!(absent.effects.is_empty());
        f.assert_original_admissions();
    }

    #[test]
    fn a_routed_domain_failure_keeps_its_exact_token_body_and_original_decision_time() {
        use novarocks_execution_types::{
            OperationDomainFailure, SafeDetail,
            failure::{FailureClass, FailureFact, FailureReason, domain},
            operation::DomainFailureOutcome,
        };
        let mut f = Fixture::new(100);
        let second = request(3, f.original.operation, 5);
        f.route(2, second, PayloadId(1), semantics());
        let refusal = DomainRefusal {
            outcome: DomainFailureOutcome::InvalidStateOrRequest,
            failure: OperationDomainFailure::new(
                FailureFact::new(
                    FailureClass::Data,
                    FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(91).unwrap()),
                ),
                SafeDetail::truncating("the original NodeExecution decided this exact probe"),
            ),
        };
        let result = f.complete_route(6, second, 4, Err(refusal.clone()));
        assert_eq!(result.requests.len(), 1);
        assert_eq!(result.requests[0].request, second);
        assert_eq!(
            result.requests[0].result,
            RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
        );
        assert_eq!(result.requests[0].body, ControlReplyBody::Domain(refusal));
        let original = f.decide_original(7, NodeExecutionState::Active, OperationOutcome::Accepted);
        assert_header_acknowledgement(
            &original,
            f.original,
            OperationOutcome::Accepted,
            NodeExecutionState::Active,
        );
        f.assert_original_admissions();
    }
}

mod header_replay {
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{
        AbortCause, ContentFingerprint, CredentialDomainId, CredentialEpoch, DomainProgression,
        DomainVersion, NodeExecutionRef, NodeExecutionState, OperationOutcome, TaskOperationId,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
        domain::{
            CredentialInput, CredentialState, NodeExecutionDomainInput, NodeExecutionDomains,
        },
        node_execution::{
            CoreError, HeaderClaim, HeaderCredentialComparison, HeaderReplayRequest,
            HeaderReplayResult, NodeExecutionCommand, NodeExecutionConfig, NodeExecutionCore,
            NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized, NodeExecutionStep,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    use std::time::Duration;

    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn operation(value: u8) -> TaskOperationId {
        let mut bytes = [value; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        TaskOperationId::try_from_bytes(bytes).unwrap()
    }
    fn node_execution(query: i64) -> NodeExecutionRef {
        let mut bytes = [1; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(query, query + 1), AttemptId::new(1).unwrap())
                .unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes).unwrap(),
            WorkerProcessId::try_from_bytes(bytes).unwrap(),
        )
    }
    fn original() -> HeaderClaim {
        HeaderClaim {
            operation: operation(10),
            payload: PayloadId(30),
            semantics: HeaderFacts {
                catalog: ContentFingerprint::from_bytes([40; 16]),
                shared_filter: ContentFingerprint::from_bytes([41; 16]),
                identity: novarocks_execution_types::operation_identity_fingerprint(
                    &novarocks_execution_types::OperationIdentity::Background,
                ),
                query_options: ContentFingerprint::from_bytes([42; 16]),
                credential_domain_id: CredentialDomainId::new(43),
                credential_epoch: CredentialEpoch::FIRST,
            },
            elected_at: at(0),
        }
    }
    fn core() -> NodeExecutionCore {
        NodeExecutionCore::new(
            node_execution(100),
            NonZeroU64::new(1).unwrap(),
            original(),
            NodeExecutionConfig {
                client_timeout: Duration::from_secs(30),
                metric_publish_interval: Duration::from_millis(100),
                info_max_age: Duration::from_secs(120),
            },
        )
        .unwrap()
    }

    fn command_step(
        core: &mut NodeExecutionCore,
        now: u64,
        token: u64,
        operation: TaskOperationId,
        command: NodeExecutionCommand,
    ) -> NodeExecutionStep {
        core.handle_request(
            at(now),
            RequestReplyTag {
                token: NonZeroU64::new(token).unwrap(),
                operation,
                deadline: at(10_000),
            },
            command,
            &mut NoAdmission,
        )
        .unwrap()
    }

    struct NoAdmission;
    impl AdmissionPort for NoAdmission {
        fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            panic!("a pure Establish probe must not acquire capacity");
        }
    }
    fn step(
        core: &mut NodeExecutionCore,
        now: u64,
        input: NodeExecutionInput,
    ) -> NodeExecutionStep {
        core.handle(at(now), input, &mut NoAdmission).unwrap()
    }
    fn request() -> HeaderReplayRequest {
        HeaderReplayRequest {
            request: RequestReplyTag {
                token: NonZeroU64::new(101).unwrap(),
                operation: original().operation,
                // The Root owns this deadline. A probe never settles this RPC.
                deadline: at(0),
            },
            payload: PayloadId(900),
            semantics: original().semantics,
        }
    }
    fn probe(
        core: &mut NodeExecutionCore,
        now: u64,
        request: HeaderReplayRequest,
        comparison: Option<HeaderCredentialComparison>,
    ) -> HeaderReplayResult {
        let node_execution = core.identity();
        let result = step(
            core,
            now,
            NodeExecutionInput::ProbeHeader {
                node_execution,
                request,
                comparison,
            },
        );

        assert!(result.requests.is_empty());
        assert_eq!(result.effects.len(), 1);
        match result.effects.into_iter().next().unwrap() {
            NodeExecutionEffect::HeaderProbed {
                node_execution: actual,
                request: correlated,
                result,
                decided_at,
            } => {
                assert_eq!(actual, node_execution);
                assert_eq!(correlated, request.request);
                assert_eq!(decided_at, at(now));
                result
            }
            _ => panic!("one original neutral probe result"),
        }
    }
    fn materialize(core: &mut NodeExecutionCore, resource: u64, now: u64) {
        step(
            core,
            now,
            NodeExecutionInput::MaterializationFinished {
                result: Ok(NodeExecutionMaterialized {
                    initial_credential_resource: resource,
                }),
            },
        );
    }
    fn active(resource: u64) -> NodeExecutionCore {
        let mut core = core();
        materialize(&mut core, resource, 0);
        assert_eq!(core.state(), NodeExecutionState::Active);
        core
    }
    fn expected(resource: u64, epoch: CredentialEpoch) -> CredentialState {
        CredentialState {
            credential_domain_id: original().semantics.credential_domain_id,
            epoch,
            resource,
        }
    }
    fn comparison(
        current: CredentialState,
        same_material: bool,
    ) -> Option<HeaderCredentialComparison> {
        Some(HeaderCredentialComparison {
            current,
            same_material,
        })
    }
    fn update(
        core: &mut NodeExecutionCore,
        input: NodeExecutionDomainInput,
        now: u64,
        token: u64,
    ) -> DomainProgression {
        let initiated = command_step(
            core,
            now,
            token,
            operation(50),
            NodeExecutionCommand::UpdateNodeExecution {
                payload: PayloadId(901),
                update: input,
            },
        );
        let progression = initiated.effects.iter().find_map(|effect| match effect {
            NodeExecutionEffect::ApplyNodeExecutionDomain { progression, .. } => Some(*progression),
            _ => None,
        });
        let progression = progression.expect("the symbolic domain change was admitted");
        step(
            core,
            now,
            NodeExecutionInput::NodeExecutionUpdateApplied {
                request: NonZeroU64::new(token).unwrap(),
                result: Ok(()),
            },
        );
        progression
    }

    #[test]
    fn materialization_installs_the_initial_domains_only_after_real_success() {
        assert_eq!(NodeExecutionDomains::default().credential(), None);
        let mut core = core();
        assert_eq!(
            probe(&mut core, 0, request(), None),
            HeaderReplayResult::AwaitMaterialization
        );
        materialize(&mut core, 700, 1);
        let initial = expected(700, CredentialEpoch::FIRST);
        assert_eq!(
            probe(&mut core, 1, request(), None),
            HeaderReplayResult::CompareCredential { expected: initial }
        );
        let facts = original().semantics;
        for (token, input) in [
            NodeExecutionDomainInput::Catalog {
                version: DomainVersion::FIRST,
                fingerprint: facts.catalog,
            },
            NodeExecutionDomainInput::Filter {
                version: DomainVersion::FIRST,
                fingerprint: facts.shared_filter,
            },
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                update(&mut core, input, 1, 20_000 + token as u64),
                DomainProgression::Idempotent
            );
        }
        // This explicit symbolic fact says the canonical owner compared the
        // candidate material against precisely resource 700 at epoch FIRST.
        assert!(
            matches!(probe(&mut core, 1, request(), comparison(initial, true)), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::Idempotent)
        );
        assert_eq!(core.header(), original());
    }

    #[test]
    fn every_immutable_establish_field_conflicts_but_a_new_carrier_is_valid() {
        let mut core = active(700);
        let current = expected(700, CredentialEpoch::FIRST);
        for changed in [0, 2, 3, 4, 5, 6, 9] {
            let mut candidate = request();
            match changed {
                0 => candidate.request.operation = operation(11),
                2 => candidate.semantics.catalog = ContentFingerprint::from_bytes([99; 16]),
                3 => candidate.semantics.shared_filter = ContentFingerprint::from_bytes([99; 16]),
                4 => candidate.semantics.query_options = ContentFingerprint::from_bytes([99; 16]),
                5 => candidate.semantics.credential_domain_id = CredentialDomainId::new(44),
                6 => candidate.semantics.credential_epoch = CredentialEpoch::new(2).unwrap(),
                9 => candidate.semantics.identity = ContentFingerprint::from_bytes([99; 16]),
                _ => unreachable!(),
            }
            assert!(
                matches!(probe(&mut core, 1, candidate, comparison(current, true)), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionConflict)
            );
        }
        for payload in [PayloadId(900), PayloadId(901), original().payload] {
            let mut candidate = request();
            candidate.payload = payload;
            assert!(
                matches!(probe(&mut core, 1, candidate, comparison(current, true)), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::Idempotent)
            );
        }
        assert!(
            matches!(probe(&mut core, 1, request(), comparison(current, false)), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionConflict)
        );
    }

    #[test]
    fn an_initial_probe_waits_without_accepting_uninstalled_comparison_facts() {
        let mut core = core();
        assert_eq!(
            probe(
                &mut core,
                1,
                request(),
                comparison(expected(999, CredentialEpoch::FIRST), true)
            ),
            HeaderReplayResult::AwaitMaterialization
        );
        let mut changed = request();
        changed.semantics.catalog = ContentFingerprint::from_bytes([21; 16]);
        assert!(
            matches!(probe(&mut core, 1, changed, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionConflict)
        );
        assert_eq!(core.state(), NodeExecutionState::Establishing);
    }

    #[test]
    fn credential_rotation_requires_a_current_comparison_and_repeated_materialization_cannot_reset_it()
     {
        let mut core = active(700);
        let old = expected(700, CredentialEpoch::FIRST);
        let epoch = CredentialEpoch::FIRST.next().unwrap();
        assert_eq!(
            update(
                &mut core,
                NodeExecutionDomainInput::Credential(CredentialInput {
                    credential_domain_id: old.credential_domain_id,
                    epoch,
                    current_resource: old.resource,
                    replacement_resource: 701,
                    same_material: false,
                }),
                1,
                30_000,
            ),
            DomainProgression::Apply
        );
        materialize(&mut core, 999, 1);
        let current = expected(701, epoch);
        for stale_material in [false, true] {
            assert_eq!(
                probe(&mut core, 1, request(), comparison(old, stale_material)),
                HeaderReplayResult::CompareCredential { expected: current }
            );
        }
        assert_eq!(
            probe(&mut core, 1, request(), None),
            HeaderReplayResult::CompareCredential { expected: current }
        );
        // Even equal material cannot make the old initial epoch current again.
        assert!(
            matches!(probe(&mut core, 1, request(), comparison(current, true)), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionConflict)
        );
        assert_eq!(core.header(), original());
    }

    #[test]
    fn matching_epoch_or_material_does_not_authorize_a_different_resource_or_lease() {
        let mut core = active(700);
        let current = expected(700, CredentialEpoch::FIRST);
        for wrong in [
            CredentialState {
                resource: 701,
                ..current
            },
            CredentialState {
                epoch: CredentialEpoch::new(2).unwrap(),
                ..current
            },
            CredentialState {
                credential_domain_id: CredentialDomainId::new(44),
                ..current
            },
        ] {
            for same_material in [false, true] {
                assert_eq!(
                    probe(&mut core, 1, request(), comparison(wrong, same_material)),
                    HeaderReplayResult::CompareCredential { expected: current }
                );
            }
        }
    }

    #[test]
    fn closed_state_priority_does_not_reinterpret_payload_conflicts_or_lease_expiry() {
        let mut mismatched = request();
        mismatched.semantics.catalog = ContentFingerprint::from_bytes([99; 16]);
        for started in [false, true] {
            let mut core = if started { active(700) } else { core() };
            command_step(
                &mut core,
                1,
                10002,
                operation(60),
                NodeExecutionCommand::Release,
            );
            materialize(&mut core, 999, 1);
            assert_eq!(core.state(), NodeExecutionState::Releasing);
            assert!(
                matches!(probe(&mut core, 1, mismatched, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionTerminalReceipt)
            );
        }
        let mut unmaterialized = core();
        command_step(
            &mut unmaterialized,
            1,
            10003,
            operation(62),
            NodeExecutionCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
        );
        materialize(&mut unmaterialized, 999, 1);
        assert!(
            matches!(probe(&mut unmaterialized, 1, mismatched, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionTerminalReceipt)
        );
        let mut core = active(700);
        step(&mut core, 30, NodeExecutionInput::Tick);
        assert_eq!(core.state(), NodeExecutionState::Aborting);
        assert!(
            matches!(probe(&mut core, 30, mismatched, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionTerminalReceipt)
        );
        let mut core = active(700);
        command_step(
            &mut core,
            1,
            10005,
            operation(61),
            NodeExecutionCommand::Release,
        );
        assert_eq!(core.state(), NodeExecutionState::Releasing);
        assert!(
            matches!(probe(&mut core, 1, mismatched, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionTerminalReceipt)
        );
        step(
            &mut core,
            1,
            NodeExecutionInput::RuntimeFiltersSealed {
                node_execution: node_execution(100),
            },
        );
        step(&mut core, 1, NodeExecutionInput::HostReleased);
        assert_eq!(core.state(), NodeExecutionState::TerminalRetained);
        let mut different_subject = request();
        different_subject.semantics.identity = ContentFingerprint::from_bytes([99; 16]);
        assert!(
            matches!(probe(&mut core, 1, different_subject, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionConflict)
        );
        materialize(&mut core, 999, 1);
        assert!(
            matches!(probe(&mut core, 1, mismatched, None), HeaderReplayResult::Decided(ack) if ack.outcome == OperationOutcome::NodeExecutionTerminalReceipt)
        );
    }

    #[test]
    fn probe_identity_and_time_are_checked_without_creating_root_rpc_state() {
        let mut core = active(700);
        let error = core
            .handle(
                at(31),
                NodeExecutionInput::ProbeHeader {
                    node_execution: node_execution(200),
                    request: request(),
                    comparison: None,
                },
                &mut NoAdmission,
            )
            .unwrap_err();
        assert_eq!(error, CoreError::WrongIdentity);
        assert_eq!(core.state(), NodeExecutionState::Active);
        assert_eq!(
            probe(&mut core, 1, request(), None),
            HeaderReplayResult::CompareCredential {
                expected: expected(700, CredentialEpoch::FIRST)
            }
        );
        let error = core
            .handle(
                at(0),
                NodeExecutionInput::ProbeHeader {
                    node_execution: core.identity(),
                    request: request(),
                    comparison: None,
                },
                &mut NoAdmission,
            )
            .unwrap_err();
        assert_eq!(error, CoreError::TimeRegressed);
        // Repeating the same original Root token is a new observation, not a
        // NodeExecution handle_request join or a duplicate-token failure.
        assert_eq!(
            probe(&mut core, 1, request(), None),
            HeaderReplayResult::CompareCredential {
                expected: expected(700, CredentialEpoch::FIRST)
            }
        );
    }
}

mod request_correlation {
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        CancelReason, ContentFingerprint, CredentialDomainId, CredentialEpoch, DomainVersion,
        NodeExecutionRef, OperationOutcome, TaskIdentity, TaskOperationId, TaskState,
    };
    use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{
            AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId,
            RequestReplyTag,
        },
        domain::NodeExecutionDomainInput,
        node_execution::{
            HeaderClaim, NodeExecutionCommand, NodeExecutionConfig, NodeExecutionCore,
            NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized,
            NodeExecutionReplyBody, NodeExecutionRequestSettlement, NodeExecutionStep,
            RequestResult,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    use std::{sync::Arc, time::Duration};

    fn bytes(n: u8) -> [u8; 16] {
        let mut bytes = [n; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        bytes
    }
    fn operation(n: u8) -> TaskOperationId {
        TaskOperationId::try_from_bytes(bytes(n)).unwrap()
    }

    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(7511, 7512), AttemptId::new(1).unwrap()).unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
            WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
        )
    }
    fn task(n: u32) -> TaskIdentity {
        let c = node_execution();
        TaskIdentity::new(
            c.query_execution_id(),
            StageId::new(1).unwrap(),
            TaskId::new(n).unwrap(),
            c.worker_process_id(),
        )
    }
    fn request(token: u64, operation: TaskOperationId, deadline: u64) -> RequestReplyTag {
        RequestReplyTag {
            token: NonZeroU64::new(token).unwrap(),
            operation,
            deadline: at(deadline),
        }
    }
    #[derive(Default)]
    struct Port {
        calls: Vec<AdmissionNeed>,
        next: u64,
    }
    impl AdmissionPort for Port {
        fn try_reserve(&mut self, need: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            self.calls.push(need);
            self.next += 1;
            Ok(NonZeroU64::new(self.next).unwrap())
        }
    }
    struct Model {
        core: NodeExecutionCore,
        port: Port,
        now: MonotonicInstant,
    }
    impl Model {
        fn new() -> Self {
            let core = NodeExecutionCore::new(
                node_execution(),
                NonZeroU64::new(1).unwrap(),
                HeaderClaim {
                    operation: operation(2),
                    payload: PayloadId(1),
                    elected_at: at(0),
                    semantics: HeaderFacts {
                        catalog: ContentFingerprint::from_bytes([1; 16]),
                        shared_filter: ContentFingerprint::from_bytes([2; 16]),
                        identity: novarocks_execution_types::operation_identity_fingerprint(
                            &novarocks_execution_types::OperationIdentity::Background,
                        ),
                        query_options: ContentFingerprint::from_bytes([3; 16]),
                        credential_domain_id: CredentialDomainId::new(1),
                        credential_epoch: CredentialEpoch::FIRST,
                    },
                },
                NodeExecutionConfig {
                    client_timeout: Duration::from_secs(30),
                    metric_publish_interval: Duration::from_millis(100),
                    info_max_age: Duration::from_secs(120),
                },
            )
            .unwrap();
            let mut m = Self {
                core,
                port: Port::default(),
                now: at(0),
            };
            m.apply(NodeExecutionInput::MaterializationFinished {
                result: Ok(NodeExecutionMaterialized {
                    initial_credential_resource: 101,
                }),
            });
            m
        }
        fn apply(&mut self, input: NodeExecutionInput) -> NodeExecutionStep {
            self.core.handle(self.now, input, &mut self.port).unwrap()
        }
        fn command(
            &mut self,
            request: RequestReplyTag,
            command: NodeExecutionCommand,
        ) -> NodeExecutionStep {
            self.core
                .handle_request(self.now, request, command, &mut self.port)
                .unwrap()
        }
        fn settle(&mut self, first: NodeExecutionStep) -> Vec<NodeExecutionRequestSettlement> {
            first.requests
        }
        fn loaded_step(&mut self, task: TaskIdentity) -> NodeExecutionStep {
            self.apply(NodeExecutionInput::Loaded {
                task,
                result: Ok(CreationCost {
                    input_retained_bytes: 1,
                    ingress_retained_bytes: 1,
                    structural_bytes: 1,
                }),
            })
        }
        fn loaded(&mut self, task: TaskIdentity) -> Vec<NodeExecutionRequestSettlement> {
            let step = self.loaded_step(task);
            self.settle(step)
        }
    }
    fn assert_reply(
        reply: &NodeExecutionRequestSettlement,
        original: RequestReplyTag,
        task: Option<TaskIdentity>,
        result: RequestResult,
    ) {
        assert_eq!(reply.request, original);
        assert_eq!(reply.task, task);
        assert_eq!(reply.result, result);
        assert!(reply.body.matches(result));
    }
    fn loader_count(step: &NodeExecutionStep, task: TaskIdentity) -> usize {
        step.effects.iter().filter(|effect| matches!(effect, NodeExecutionEffect::LoadInput { task: original, .. } if *original == task)).count()
    }

    #[test]
    fn equal_wire_operations_for_different_tasks_start_two_original_loaders() {
        let mut m = Model::new();
        let shared = operation(41);
        let first = request(1, shared, 20);
        let second = request(2, shared, 20);
        let a = m.command(
            first,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(11),
            },
        );
        let b = m.command(
            second,
            NodeExecutionCommand::Create {
                task: task(2),
                payload: PayloadId(22),
            },
        );
        assert_eq!(loader_count(&a, task(1)), 1);
        assert_eq!(loader_count(&b, task(2)), 1);
        assert!(a.requests.is_empty() && b.requests.is_empty());
        assert!(m.port.calls.is_empty());
        let a = m.loaded(task(1));
        let b = m.loaded(task(2));
        assert_eq!(
            m.port.calls.len(),
            2,
            "each distinct Task reserves preparation"
        );
        assert_eq!(a.len(), 1);
        assert_eq!(b.len(), 1);
        assert_reply(
            &a[0],
            first,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert_reply(
            &b[0],
            second,
            Some(task(2)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
    }

    #[test]
    fn equal_wire_operations_for_the_same_task_keep_one_loader_and_two_original_reply_tokens() {
        let mut m = Model::new();
        let shared = operation(42);
        let first = request(3, shared, 20);
        let second = request(4, shared, 20);
        let a = m.command(
            first,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(31),
            },
        );
        // PayloadId addresses another captured carrier, not Task entity equality.
        let b = m.command(
            second,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(999),
            },
        );
        assert_eq!(loader_count(&a, task(1)), 1);
        assert_eq!(loader_count(&b, task(1)), 0);
        assert!(m.port.calls.is_empty());
        assert!(a.requests.is_empty() && b.requests.is_empty());
        let replies = m.loaded(task(1));
        assert_eq!(m.port.calls.len(), 1);
        assert_eq!(
            replies.len(),
            2,
            "the entity has two independently admitted reply roles"
        );
        for original in [first, second] {
            let matching = replies
                .iter()
                .filter(|reply| reply.request.token == original.token)
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1);
            assert_reply(
                matching[0],
                original,
                Some(task(1)),
                RequestResult::Outcome(OperationOutcome::Accepted),
            );
        }
        let replay = request(5, shared, 20);
        let step = m.command(
            replay,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(1001),
            },
        );
        assert_eq!(loader_count(&step, task(1)), 0);
        let replies = m.settle(step);
        assert_eq!(replies.len(), 1);
        assert_reply(
            &replies[0],
            replay,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Idempotent),
        );
    }

    #[test]
    fn equal_wire_operations_for_different_observations_keep_each_complete_typed_body() {
        let mut m = Model::new();
        let create = m.command(
            request(10, operation(50), 20),
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(10),
            },
        );
        assert_eq!(loader_count(&create, task(1)), 1);
        assert_eq!(m.loaded(task(1)).len(), 1);
        let version = DomainVersion::new(5).unwrap();
        let payload = PayloadId(55);
        m.apply(NodeExecutionInput::DynamicFilterPublished {
            task: task(1),
            version,
            payload,
            domain_count: 1,
        });
        let cancel = m.command(
            request(11, operation(51), 20),
            NodeExecutionCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        );
        assert_eq!(m.settle(cancel).len(), 1);
        m.apply(NodeExecutionInput::Finish { task: task(1) });
        assert_eq!(m.core.task(task(1)).unwrap().state, TaskState::Canceled);

        let stopped = m.apply(NodeExecutionInput::CompletionExited {
            task: task(1),
            counters: novarocks_execution_types::TaskExecutionCounters::no_work(),
            operators: Some(
                novarocks_worker_decisions::node_execution::TerminalStatistics {
                    statistics: Vec::new(),
                    truncated: false,
                },
            ),
        });
        let stop_version = stopped
            .effects
            .iter()
            .find_map(|effect| match effect {
                NodeExecutionEffect::LocalTaskProgress {
                    version,
                    first_actual_stop: true,
                    ..
                } => novarocks_execution_types::TaskStopVersion::new(*version).ok(),
                _ => None,
            })
            .expect("the first actual-stop receipt");

        let shared = operation(52);
        let filters = request(20, shared, 20);
        let final_info = request(21, shared, 20);
        let filters_step = m.command(
            filters,
            NodeExecutionCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: None,
            },
        );
        let final_step = m.command(
            final_info,
            NodeExecutionCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        );
        assert!(filters_step.effects.iter().any(|effect| matches!(effect,
        NodeExecutionEffect::PrepareReadPayload { request, task: original_task, version: original_version, payload: original_payload }
            if *request == filters.token && *original_task == task(1) && *original_version == version && *original_payload == payload)));
        let filter_replies = m.settle(filters_step);
        let final_replies = m.settle(final_step);
        assert_eq!(filter_replies.len(), 1);
        assert_eq!(final_replies.len(), 1);
        assert_reply(
            &filter_replies[0],
            filters,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert!(
            matches!(filter_replies[0].body.as_ref(), NodeExecutionReplyBody::ReadPayload { version: original_version, payload: original_payload, outcome: OperationOutcome::Accepted } if *original_version == version && *original_payload == payload)
        );
        assert_reply(
            &final_replies[0],
            final_info,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        let NodeExecutionReplyBody::FinalInfo(info) = final_replies[0].body.as_ref() else {
            panic!("an equal wire operation cannot substitute the filter body")
        };
        let original_info = info.clone();
        assert_eq!(
            info.key(),
            novarocks_execution_types::FinalTaskInfoKey::new(task(1), stop_version)
        );

        let replay = request(22, shared, 20);
        let repeated = m.command(
            replay,
            NodeExecutionCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: Some(version),
            },
        );
        let repeated = m.settle(repeated);
        assert_eq!(repeated.len(), 1);
        assert_reply(
            &repeated[0],
            replay,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Idempotent),
        );
        assert!(
            matches!(repeated[0].body.as_ref(), NodeExecutionReplyBody::ReadPayload { version: original_version, payload: original_payload, outcome: OperationOutcome::Idempotent } if *original_version == version && *original_payload == payload)
        );
        assert!(
            filter_replies[0]
                .body
                .matches(RequestResult::Outcome(OperationOutcome::Accepted)),
            "the earlier decided body is immutable"
        );
        let replay_info = request(23, shared, 20);
        let final_step = m.command(
            replay_info,
            NodeExecutionCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        );
        let repeated_info = m.settle(final_step);
        assert_eq!(repeated_info.len(), 1);
        assert_reply(
            &repeated_info[0],
            replay_info,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        let NodeExecutionReplyBody::FinalInfo(info) = repeated_info[0].body.as_ref() else {
            panic!("replay preserves the original final-info body")
        };
        assert!(Arc::ptr_eq(info, &original_info));
    }

    #[test]
    fn an_expired_node_execution_host_token_cannot_complete_a_new_create_with_the_same_wire_operation()
     {
        let mut m = Model::new();
        let shared = operation(61);
        let old = request(30, shared, 1);
        let pending = m.command(
            old,
            NodeExecutionCommand::UpdateNodeExecution {
                payload: PayloadId(91),
                update: NodeExecutionDomainInput::Catalog {
                    version: DomainVersion::new(2).unwrap(),
                    fingerprint: ContentFingerprint::from_bytes([9; 16]),
                },
            },
        );
        assert!(pending.requests.is_empty());
        assert!(pending.effects.iter().any(|effect| matches!(effect, NodeExecutionEffect::ApplyNodeExecutionDomain { request, .. } if *request == old.token)));
        m.now = at(2);
        let expired = m.apply(NodeExecutionInput::Tick);
        let expired = m.settle(expired);
        assert_eq!(expired.len(), 1);
        assert_reply(&expired[0], old, None, RequestResult::TimeoutWhileAccepted);

        let new = request(31, shared, 20);
        let created = m.command(
            new,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(92),
            },
        );
        assert_eq!(loader_count(&created, task(1)), 1);
        assert!(created.requests.is_empty());
        let host_returned = m.apply(NodeExecutionInput::NodeExecutionUpdateApplied {
            request: old.token,
            result: Ok(()),
        });
        assert!(
            m.settle(host_returned).is_empty(),
            "the old actual host return cannot answer a new original reply token"
        );
        let replies = m.loaded(task(1));
        assert_eq!(replies.len(), 1);
        assert_reply(
            &replies[0],
            new,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert!(matches!(
            replies[0].body.as_ref(),
            NodeExecutionReplyBody::Create { outcome: OperationOutcome::Accepted, receipt } if receipt.identity() == task(1)
        ));
    }

    #[test]
    fn an_already_expired_new_token_does_not_join_an_old_pending_host_operation() {
        let mut m = Model::new();
        let shared = operation(71);
        let old = request(40, shared, 20);
        let pending = m.command(
            old,
            NodeExecutionCommand::UpdateNodeExecution {
                payload: PayloadId(101),
                update: NodeExecutionDomainInput::Catalog {
                    version: DomainVersion::new(2).unwrap(),
                    fingerprint: ContentFingerprint::from_bytes([10; 16]),
                },
            },
        );
        assert!(pending.requests.is_empty());
        assert!(pending.effects.iter().any(|effect| matches!(effect,
        NodeExecutionEffect::ApplyNodeExecutionDomain { request, .. } if *request == old.token)));
        m.now = at(2);
        let expired = request(41, shared, 1);
        let refused = m.command(
            expired,
            NodeExecutionCommand::UpdateNodeExecution {
                payload: PayloadId(102),
                update: NodeExecutionDomainInput::Catalog {
                    version: DomainVersion::new(3).unwrap(),
                    fingerprint: ContentFingerprint::from_bytes([11; 16]),
                },
            },
        );
        assert!(!refused.effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::ApplyNodeExecutionDomain { .. }
                | NodeExecutionEffect::WaitNodeExecutionDomain { .. }
        )));
        let replies = m.settle(refused);
        assert_eq!(replies.len(), 1);
        assert_reply(
            &replies[0],
            expired,
            None,
            RequestResult::Outcome(OperationOutcome::OperationTimedOut),
        );
        let original_returned = m.apply(NodeExecutionInput::NodeExecutionUpdateApplied {
            request: old.token,
            result: Ok(()),
        });
        let replies = m.settle(original_returned);
        assert_eq!(replies.len(), 1);
        assert_reply(
            &replies[0],
            old,
            None,
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert!(matches!(
            replies[0].body.as_ref(),
            NodeExecutionReplyBody::NodeExecutionDomain { .. }
        ));
    }

    #[test]
    fn the_lifecycle_entry_cannot_execute_a_request_body_without_its_actual_request_context() {
        use novarocks_worker_decisions::node_execution::CoreError;
        let mut m = Model::new();
        let refused = m.core.handle(
            m.now,
            NodeExecutionInput::Request(NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(111),
            }),
            &mut m.port,
        );
        assert_eq!(refused.unwrap_err(), CoreError::WrongIdentity);
        assert!(m.port.calls.is_empty());
        assert!(m.core.task(task(1)).is_none());
        let original = request(42, operation(72), 20);
        let admitted = m.command(
            original,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(111),
            },
        );
        assert_eq!(loader_count(&admitted, task(1)), 1);
        assert!(m.port.calls.is_empty());
        let replies = m.loaded(task(1));
        assert_eq!(m.port.calls.len(), 1);
        assert_eq!(replies.len(), 1);
        assert_reply(
            &replies[0],
            original,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
    }

    #[test]
    fn equal_wire_operations_for_two_filter_cuts_keep_both_original_body_versions() {
        let mut m = Model::new();
        let create = m.command(
            request(50, operation(80), 20),
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(121),
            },
        );
        assert_eq!(loader_count(&create, task(1)), 1);
        assert_eq!(m.loaded(task(1)).len(), 1);
        let shared = operation(81);
        let v1 = DomainVersion::FIRST;
        let p1 = PayloadId(122);
        m.apply(NodeExecutionInput::DynamicFilterPublished {
            task: task(1),
            version: v1,
            payload: p1,
            domain_count: 1,
        });
        let first = request(51, shared, 20);
        let step = m.command(
            first,
            NodeExecutionCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: None,
            },
        );
        assert!(step.effects.iter().any(|effect| matches!(effect,
        NodeExecutionEffect::PrepareReadPayload { request, task: original_task, version, payload }
            if *request == first.token && *original_task == task(1) && *version == v1 && *payload == p1)));
        let first_replies = m.settle(step);
        assert_eq!(first_replies.len(), 1);
        let original_body = first_replies[0].body.clone();
        let v2 = DomainVersion::new(2).unwrap();
        let p2 = PayloadId(123);
        m.apply(NodeExecutionInput::DynamicFilterPublished {
            task: task(1),
            version: v2,
            payload: p2,
            domain_count: 2,
        });
        let second = request(52, shared, 20);
        let step = m.command(
            second,
            NodeExecutionCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: None,
            },
        );
        assert!(step.effects.iter().any(|effect| matches!(effect,
        NodeExecutionEffect::PrepareReadPayload { request, task: original_task, version, payload }
            if *request == second.token && *original_task == task(1) && *version == v2 && *payload == p2)));
        let second_replies = m.settle(step);
        assert_eq!(second_replies.len(), 1);
        assert_reply(
            &first_replies[0],
            first,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert_reply(
            &second_replies[0],
            second,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        assert!(Arc::ptr_eq(&original_body, &first_replies[0].body));
        assert!(!Arc::ptr_eq(&original_body, &second_replies[0].body));
        assert!(
            matches!(original_body.as_ref(), NodeExecutionReplyBody::ReadPayload {
        version, payload, outcome: OperationOutcome::Accepted
    } if *version == v1 && *payload == p1)
        );
        assert!(
            matches!(second_replies[0].body.as_ref(), NodeExecutionReplyBody::ReadPayload {
        version, payload, outcome: OperationOutcome::Accepted
    } if *version == v2 && *payload == p2)
        );
    }

    #[test]
    fn a_create_decision_before_the_deadline_survives_tick_before_its_second_fanout_slice() {
        let mut m = Model::new();
        let first = request(60, operation(91), 1);
        let second = request(61, operation(91), 1);
        m.command(
            first,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(131),
            },
        );
        m.command(
            second,
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(132),
            },
        );
        let decided = m.loaded_step(task(1));
        assert_eq!(decided.requests.len(), 2);
        assert_reply(
            &decided.requests[0],
            first,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
        m.now = at(2);
        let tick = m.apply(NodeExecutionInput::Tick);
        assert!(tick.requests.is_empty());
        let replies = &decided.requests[1..];
        assert_reply(
            &replies[0],
            second,
            Some(task(1)),
            RequestResult::Outcome(OperationOutcome::Accepted),
        );
    }

    #[test]
    fn entity_decision_at_the_exact_deadline_does_not_backdate_create_or_quiesce_replies() {
        {
            let mut m = Model::new();
            let first = request(64, operation(93), 1);
            let second = request(65, operation(93), 1);
            let decided = {
                m.command(
                    first,
                    NodeExecutionCommand::Create {
                        task: task(1),
                        payload: PayloadId(133),
                    },
                );
                m.command(
                    second,
                    NodeExecutionCommand::Create {
                        task: task(1),
                        payload: PayloadId(134),
                    },
                );
                m.now = at(1);
                m.loaded_step(task(1))
            };
            let task = Some(task(1));
            assert_eq!(decided.requests.len(), 2);
            assert_reply(
                &decided.requests[0],
                first,
                task,
                RequestResult::TimeoutWhileAccepted,
            );
            let tick = m.apply(NodeExecutionInput::Tick);
            assert!(tick.requests.is_empty());
            let replies = &decided.requests[1..];
            assert_reply(
                &replies[0],
                second,
                task,
                RequestResult::TimeoutWhileAccepted,
            );
        }
    }
}

mod owner_fence {
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{
        AbortCause, CancelReason, ContentFingerprint, CredentialDomainId, CredentialEpoch,
        NodeExecutionRef, NodeExecutionState, TaskIdentity, TaskOperationId, TaskState,
        TerminationDetail,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{
            AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId,
            RequestReplyTag,
        },
        node_execution::{
            HeaderClaim, NodeExecutionAbortOrigin, NodeExecutionClose, NodeExecutionCommand,
            NodeExecutionConfig, NodeExecutionCore, NodeExecutionEffect, NodeExecutionInput,
            NodeExecutionMaterialized, NodeExecutionStep,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    use std::{collections::VecDeque, time::Duration};

    fn bytes(n: u8) -> [u8; 16] {
        let mut bytes = [n; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        bytes
    }

    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn operation(n: u8) -> TaskOperationId {
        TaskOperationId::try_from_bytes(bytes(n)).unwrap()
    }
    fn node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(8211, 8212), AttemptId::new(1).unwrap()).unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
            WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
        )
    }
    fn task() -> TaskIdentity {
        TaskIdentity::new(
            node_execution().query_execution_id(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            node_execution().worker_process_id(),
        )
    }
    #[derive(Default)]
    struct Port {
        admitted: u64,
    }
    impl AdmissionPort for Port {
        fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            self.admitted += 1;
            Ok(NonZeroU64::new(self.admitted).unwrap())
        }
    }
    struct Model {
        core: NodeExecutionCore,
        port: Port,
        next_token: u64,
    }
    impl Model {
        fn new() -> Self {
            Self {
                core: NodeExecutionCore::new(
                    node_execution(),
                    NonZeroU64::new(1).unwrap(),
                    HeaderClaim {
                        operation: operation(1),
                        payload: PayloadId(1),
                        elected_at: at(0),
                        semantics: HeaderFacts {
                            catalog: ContentFingerprint::from_bytes([1; 16]),
                            shared_filter: ContentFingerprint::from_bytes([2; 16]),
                            identity: novarocks_execution_types::operation_identity_fingerprint(
                                &novarocks_execution_types::OperationIdentity::Background,
                            ),
                            query_options: ContentFingerprint::from_bytes([3; 16]),
                            credential_domain_id: CredentialDomainId::new(1),
                            credential_epoch: CredentialEpoch::FIRST,
                        },
                    },
                    NodeExecutionConfig {
                        client_timeout: Duration::from_secs(30),
                        metric_publish_interval: Duration::from_millis(100),
                        info_max_age: Duration::from_secs(120),
                    },
                )
                .unwrap(),
                port: Port::default(),
                next_token: 1,
            }
        }
        fn active() -> Self {
            let mut model = Self::new();
            model.fact(
                0,
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
            );
            assert_eq!(model.core.state(), NodeExecutionState::Active);
            model
        }
        fn fact(&mut self, now: u64, input: NodeExecutionInput) -> NodeExecutionStep {
            self.core.handle(at(now), input, &mut self.port).unwrap()
        }
        fn fence(&mut self, now: u64) -> NodeExecutionStep {
            let admitted = self.port.admitted;
            let step = self.fact(now, NodeExecutionInput::OwnerFenced);
            assert!(
                step.requests.is_empty(),
                "an owner fence creates no RPC reply role"
            );
            assert_eq!(self.port.admitted, admitted);
            step
        }
        fn command(&mut self, now: u64, command: NodeExecutionCommand) -> NodeExecutionStep {
            let token = self.next_token;
            self.next_token += 1;
            self.core
                .handle_request(
                    at(now),
                    RequestReplyTag {
                        token: NonZeroU64::new(token).unwrap(),
                        operation: operation(u8::try_from(token + 10).unwrap()),
                        deadline: at(100),
                    },
                    command,
                    &mut self.port,
                )
                .unwrap()
        }
        fn accept_task(&mut self) {
            self.command(
                1,
                NodeExecutionCommand::Create {
                    task: task(),
                    payload: PayloadId(2),
                },
            );
            let loaded = self.fact(
                1,
                NodeExecutionInput::Loaded {
                    task: task(),
                    result: Ok(CreationCost {
                        input_retained_bytes: 1,
                        ingress_retained_bytes: 1,
                        structural_bytes: 1,
                    }),
                },
            );
            assert_eq!(loaded.requests.len(), 1);
            assert!(self.core.status(task()).is_some());
        }
        fn follow_close(
            &mut self,
            now: u64,
            effects: Vec<NodeExecutionEffect>,
        ) -> Vec<NodeExecutionEffect> {
            let mut pending = VecDeque::from(effects);
            let mut observed = Vec::new();
            for _ in 0..16 {
                let Some(effect) = pending.pop_front() else {
                    return observed;
                };
                let input = match &effect {
                    NodeExecutionEffect::SealRuntimeFilters { node_execution } => {
                        Some(NodeExecutionInput::RuntimeFiltersSealed {
                            node_execution: *node_execution,
                        })
                    }
                    NodeExecutionEffect::ApplyTaskClose {
                        task,
                        generation,
                        intent,
                    } => Some(NodeExecutionInput::ApplyTaskClose {
                        task: *task,
                        generation: *generation,
                        intent: *intent,
                    }),
                    _ => None,
                };
                observed.push(effect);
                if let Some(input) = input {
                    let next = self.fact(now, input);
                    assert!(next.requests.is_empty());
                    pending.extend(next.effects);
                }
            }
            panic!("the one-task close exceeded its finite effect bound");
        }
    }
    fn closes_started(effects: &[NodeExecutionEffect]) -> usize {
        effects
            .iter()
            .filter(|effect| matches!(effect, NodeExecutionEffect::CloseExternalAdmission { .. }))
            .count()
    }

    #[test]
    fn establishing_and_active_fences_close_once_without_rpc_and_do_not_reopen_terminal_node_executions()
     {
        for active in [false, true] {
            let mut model = if active {
                Model::active()
            } else {
                Model::new()
            };
            let original = model.core.generation();
            let mut first = model.fence(1);
            if !active {
                first.effects.extend(
                    model
                        .fact(1, NodeExecutionInput::MaterializationWithdrawn)
                        .effects,
                );
            }
            assert_eq!(model.core.state(), NodeExecutionState::Aborting);
            assert_eq!(model.core.generation(), original.checked_add(1).unwrap());
            assert_eq!(closes_started(&first.effects), 1);
            let close_epoch = model.core.generation();
            let repeated = model.fence(1);
            assert!(repeated.effects.is_empty());
            assert_eq!(model.core.generation(), close_epoch);
            let applied = model.follow_close(1, first.effects);
            assert_eq!(
                applied
                    .iter()
                    .filter(|effect| matches!(effect, NodeExecutionEffect::ReleaseHost { .. }))
                    .count(),
                1
            );
            assert!(model.fence(2).effects.is_empty());
            // This explicit pure environment fact is not a Backend or Work exit
            // receipt. It exercises the existing TerminalRetained protocol state.
            model.fact(2, NodeExecutionInput::HostReleased);
            assert_eq!(model.core.state(), NodeExecutionState::TerminalRetained);
            let late = model.fence(31);
            assert!(late.effects.is_empty());
            assert_eq!(model.core.state(), NodeExecutionState::TerminalRetained);
            assert_eq!(model.core.generation(), close_epoch);
        }
    }

    #[test]
    fn a_late_owner_fence_preserves_original_release() {
        let mut model = Model::active();
        let release = model.command(1, NodeExecutionCommand::Release);
        assert_eq!(release.requests.len(), 1);
        assert_eq!(model.core.state(), NodeExecutionState::Releasing);
        assert!(model.fence(2).effects.is_empty());
        assert_eq!(model.core.state(), NodeExecutionState::Releasing);
    }
    #[test]
    fn lease_deadline_and_an_existing_close_keep_the_original_cause_before_owner_fence() {
        for (now, prior_expiry, expected) in [
            (
                2,
                false,
                NodeExecutionAbortOrigin::RequestOrPolicy {
                    cause: AbortCause::QueryFailed,
                },
            ),
            (31, false, NodeExecutionAbortOrigin::LocalAbandonment),
            (32, true, NodeExecutionAbortOrigin::LocalAbandonment),
        ] {
            let mut model = Model::active();
            model.accept_task();
            let original = model.core.generation();
            let mut effects = Vec::new();
            if prior_expiry {
                let expiry = model.fact(31, NodeExecutionInput::Tick);
                assert!(expiry.requests.is_empty());
                effects.extend(expiry.effects);
            }
            let fenced = model.fence(now);
            effects.extend(fenced.effects);
            assert_eq!(model.core.generation(), original.checked_add(1).unwrap());
            assert_eq!(closes_started(&effects), 1);
            assert!(
                effects.contains(&NodeExecutionEffect::CloseExternalAdmission {
                    node_execution: node_execution(),
                    generation: model.core.generation(),
                    close: NodeExecutionClose::Abort(expected),
                })
            );
            model.follow_close(now, effects);
            assert_eq!(
                model.core.status(task()).unwrap().termination(),
                Some(&TerminationDetail::Aborted(expected.cause()))
            );
            let generation = model.core.generation();
            assert!(model.fence(now).effects.is_empty());
            assert_eq!(model.core.generation(), generation);
        }
    }

    #[test]
    fn owner_fencing_does_not_replace_an_already_stable_task_cancellation() {
        let mut model = Model::active();
        model.accept_task();
        model.command(
            1,
            NodeExecutionCommand::Cancel {
                task: task(),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        );
        model.fact(
            1,
            NodeExecutionInput::FinishWithOutput {
                task: task(),
                output: None,
            },
        );
        assert_eq!(
            model.core.status(task()).unwrap().state(),
            TaskState::Canceled
        );
        let fenced = model.fence(2);
        model.follow_close(2, fenced.effects);
        assert_eq!(
            model.core.status(task()).unwrap().state(),
            TaskState::Canceled
        );
        assert_eq!(
            model.core.status(task()).unwrap().termination(),
            Some(&TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded
            ))
        );
        assert!(model.core.task(task()).unwrap().conclusion.sealed);
    }
}

mod sequences {
    use crate::fixtures::*;
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{
        AbortCause, AttemptId, CancelReason, NodeExecutionRef, NodeExecutionState,
        OperationOutcome, QueryExecutionId, QueryId, TaskConclusion, TaskIdentity,
        TerminationDetail,
    };
    use novarocks_worker_decisions::{
        creation::{AdmissionRefusal, PayloadId, RequestReplyTag},
        node_execution::{
            HeaderClaim, HeaderDecision, NodeExecutionCommand, NodeExecutionCore,
            NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized, NodeExecutionStep,
            PhysicalFact, RequestResult,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;

    #[test]
    fn administrative_control_inputs_keep_the_same_process_fence() {
        use novarocks_worker_decisions::{control::ControlInput, node_execution::CoreError};
        let mut f = ActiveControlFixture::new(100);
        let p = node_execution();
        let foreign = NodeExecutionRef::new(
            p.query_execution_id(),
            p.coordinator_process_id(),
            WorkerProcessId::try_from_bytes(bytes(3)).unwrap(),
        );
        for input in [
            ControlInput::HeaderDecided {
                node_execution: foreign,
                decision: active_header_decision(),
            },
            ControlInput::ExecutionRetired {
                decision: None,
                node_execution: foreign,
                retirement: NonZeroU64::MIN,
            },
        ] {
            assert_eq!(
                f.control.handle(at(0), input, &mut f.port).unwrap_err(),
                CoreError::WrongIdentity
            );
        }
        f.finish_original();
    }
    #[test]
    fn actual_execution_retirement_releases_bootstrap_work_and_keeps_ticket_metadata_neutral() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(100);
        f.finish_original();
        let retirement = NonZeroU64::new(2).unwrap();
        let report = || ControlInput::ExecutionRetired {
            decision: None,
            node_execution: node_execution(),
            retirement,
        };
        let first = f.control.handle(at(0), report(), &mut f.port).unwrap();
        assert!(
            matches!(first.effects.as_slice(), [ControlEffect::Route {node_execution:original,state:novarocks_execution_types::NodeExecutionState::TerminalRetained,..},ControlEffect::RetireReservation(reservation)] if *original==node_execution() && *reservation==NonZeroU64::MIN)
        );
        assert!(
            f.control
                .handle(at(0), report(), &mut f.port)
                .unwrap()
                .effects
                .is_empty()
        );
        let routed = f.request(2, 10, active_header_input(2));
        let terminal = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &routed,
            1,
            1,
            Ok(OperationOutcome::NodeExecutionTerminalReceipt),
        );
        assert_eq!(
            terminal.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert_eq!(f.port.calls.len(), 1);
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::TerminalRetained
        );
    }
    #[test]
    fn expired_repeated_abort_reply_roles_do_not_leave_ghost_waiters_behind_a_slow_task_cut() {
        let mut c = core();
        let mut port = Port::default();
        activate(&mut c, &mut port);
        create(&mut c, &mut port, 1);
        for n in 1..=8 {
            let tag = RequestReplyTag {
                operation: operation(if n < 3 { 4 } else { 5 }),
                token: NonZeroU64::new(n).unwrap(),
                deadline: at(1),
            };
            let step = c
                .handle_request(
                    at(0),
                    tag,
                    NodeExecutionCommand::Abort {
                        cause: if n < 3 {
                            AbortCause::QueryFailed
                        } else {
                            AbortCause::PeerTaskFailed
                        },
                    },
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                c.close().unwrap().abort_cause(),
                Some(AbortCause::QueryFailed)
            );
            assert_eq!(step.requests[0].request, tag);
            assert_eq!(
                step.requests[0].result,
                RequestResult::Outcome(if n == 1 {
                    OperationOutcome::Accepted
                } else {
                    OperationOutcome::NodeExecutionTerminalReceipt
                })
            );
            assert_eq!(
                step.effects
                    .iter()
                    .filter(|e| matches!(e, NodeExecutionEffect::ApplyTaskClose { .. }))
                    .count(),
                usize::from(n == 1)
            );
        }
        assert!(
            c.handle(at(1), NodeExecutionInput::Tick, &mut port)
                .unwrap()
                .requests
                .is_empty()
        );
        assert_eq!(c.next_deadline(), Some(at(120)));
    }
    #[test]
    fn next_internal_serializes_two_coordinator_fences_without_restarting_duplicates() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut root = control();
        let mut port = Port::default();
        for n in 1..=4u8 {
            let p = selector_node_execution(u64::from(n) + 500, n % 2 + 1);
            let tag = RequestReplyTag {
                token: NonZeroU64::new(n.into()).unwrap(),
                operation: operation(n),
                deadline: at(40),
            };
            let first = root
                .handle_request(
                    at(0),
                    tag,
                    ControlInput::CreationHeader {
                        request: tag.operation,
                        node_execution: p,
                        payload: PayloadId(n.into()),
                        semantics: semantics(),
                        generation: NonZeroU64::MIN,
                    },
                    &mut port,
                )
                .unwrap();
            assert!(matches!(
                first.effects.as_slice(),
                [ControlEffect::Materialize { .. }]
            ));
        }
        for (n, count) in [(1, 2), (2, 2), (1, 0), (2, 0), (3, 0)] {
            let coordinator = CoordinatorProcessId::try_from_bytes(bytes(n)).unwrap();
            let step = root
                .handle(
                    at(1),
                    ControlInput::FenceCoordinator { coordinator },
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                step.effects
                    .iter()
                    .filter(|e| matches!(
                        e,
                        ControlEffect::AbortNodeExecution { node_execution, .. }
                            if node_execution.coordinator_process_id() == coordinator
                    ))
                    .count(),
                count
            );
            assert_eq!(step.effects.len(), 2 * count);
        }
        assert_eq!(root.retention_inventory().coordinator_fences, 3);
    }
    #[test]
    fn quiesce_during_materialization_fences_late_establishment_and_settles_each_actual_token() {
        let mut c = core();
        let mut port = Port::default();
        for n in [1, 2] {
            let tag = RequestReplyTag {
                token: NonZeroU64::new(n).unwrap(),
                operation: operation(5),
                deadline: at(2),
            };
            let reply = c
                .handle_request(at(1), tag, NodeExecutionCommand::Release, &mut port)
                .unwrap();
            assert_eq!(reply.requests.len(), 1);
            assert_eq!(reply.requests[0].request, tag);
            assert_eq!(
                reply.requests[0].result,
                RequestResult::Outcome(if n == 1 {
                    OperationOutcome::Accepted
                } else {
                    OperationOutcome::NodeExecutionTerminalReceipt
                })
            );
        }
        let late = c
            .handle(
                at(2),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 777,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            header_decision(&late).1.outcome,
            Ok(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert_eq!(c.state(), NodeExecutionState::Releasing);
        assert_eq!(c.current_credential(), None);
        assert_eq!(c.retention_origin().unwrap().closed_at(), at(1));
    }

    #[test]
    fn root_fence_blocks_late_active_without_erasing_typed_failure_or_lease_expiry() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
        for branch in 0..3 {
            let mut f = ActiveControlFixture::new(100);
            f.control
                .handle(
                    at(0),
                    ControlInput::FenceCoordinator {
                        coordinator: node_execution().coordinator_process_id(),
                    },
                    &mut f.port,
                )
                .unwrap();
            let mut node_execution_core = core();
            let now = if branch == 2 { 30 } else { 0 };
            let finished = node_execution_core
                .handle(
                    at(now),
                    NodeExecutionInput::MaterializationFinished {
                        result: if branch == 1 {
                            Err(materialization_refusal())
                        } else {
                            Ok(NodeExecutionMaterialized {
                                initial_credential_resource: 101,
                            })
                        },
                    },
                    &mut f.port,
                )
                .unwrap();
            let result = f
                .control
                .handle(
                    at(now),
                    ControlInput::HeaderDecided {
                        node_execution: node_execution(),
                        decision: header_decision(&finished).1,
                    },
                    &mut f.port,
                )
                .unwrap();
            assert_eq!(
                f.control.route(node_execution()),
                NodeExecutionState::Aborting
            );
            assert_eq!(result.requests.len(), 1);
            assert_eq!(
                result.requests[0].result,
                RequestResult::Outcome(match branch {
                    0 => OperationOutcome::NodeExecutionTerminalReceipt,
                    1 => OperationOutcome::InvalidStateOrRequest,
                    _ => OperationOutcome::NodeExecutionTerminalReceipt,
                })
            );
            assert_eq!(
                matches!(result.requests[0].body, ControlReplyBody::Domain(_)),
                branch == 1
            );
            assert!(!result.effects.iter().any(|effect| matches!(
                effect,
                ControlEffect::Route {
                    state: NodeExecutionState::Active,
                    ..
                }
            )));
        }
    }

    #[test]
    fn independent_establish_reply_tokens_accept_numeric_reordering_and_reject_live_duplicates() {
        let mut f = ActiveControlFixture::new(100);
        let high = f.request(44, 80, active_header_input(300));
        let low = f.request(2, 90, active_header_input(301));
        let tag = routed_header_request(&low).1.request;
        assert_eq!(
            f.control
                .handle_request(at(0), tag, active_header_input(2), &mut f.port)
                .unwrap_err(),
            novarocks_worker_decisions::node_execution::CoreError::WrongIdentity
        );
        let low_reply = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &low,
            0,
            0,
            Ok(OperationOutcome::NodeExecutionConflict),
        );
        assert_eq!(low_reply.requests[0].request, tag);
        let high_reply = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &high,
            0,
            0,
            Ok(OperationOutcome::Idempotent),
        );
        assert_eq!(
            high_reply.requests[0].request,
            routed_header_request(&high).1.request
        );
        f.finish_original();
    }
    #[test]
    fn expired_establish_routes_do_not_fill_the_request_bound_or_revoke_materialization() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(100);
        for n in 2..=70 {
            f.request(n, 1, active_header_input(n));
        }
        let expired = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(expired.requests.len(), 69);
        assert!(
            expired
                .requests
                .iter()
                .all(|r| r.result == RequestResult::TimeoutWhileAccepted)
        );
        assert_eq!(
            expired
                .effects
                .iter()
                .filter(|e| matches!(e, ControlEffect::CancelHeaderRoute { .. }))
                .count(),
            69
        );
        assert_eq!(f.control.next_deadline(), Some(at(100)));
        let reply = f
            .control
            .handle(
                at(2),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: active_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            reply.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert_eq!(f.port.calls.len(), 1);
    }
    #[test]
    fn every_control_reply_carries_its_original_body_when_a_later_decision_reuses_the_operation() {
        use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
        let mut f = ActiveControlFixture::new(100);
        let first = f.materialized();
        let routed = f.request(3, 100, active_header_input(9));
        let failed = f
            .control
            .handle(
                at(1),
                ControlInput::RoutedHeaderOwnerFailed {
                    node_execution: node_execution(),
                    request: routed_header_request(&routed).1.request,
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            failed.requests[0].result,
            RequestResult::Outcome(OperationOutcome::OwnerFailed)
        );
        assert!(matches!(
            &first.requests[0].body,
            ControlReplyBody::NodeExecution(ack)
                if ack.outcome == OperationOutcome::Accepted
        ));
        assert_eq!(
            first.requests[0].request.operation,
            failed.requests[0].request.operation
        );
        assert_ne!(
            first.requests[0].request.token,
            failed.requests[0].request.token
        );
    }
    #[test]
    fn a_same_time_coordinator_fence_defeats_either_node_execution_establishment_delivery_order() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        for decision_first in [false, true] {
            let mut f = ActiveControlFixture::new(100);
            if decision_first {
                f.finish_original();
            }
            let fence = || ControlInput::FenceCoordinator {
                coordinator: node_execution().coordinator_process_id(),
            };
            let step = f.control.handle(at(0), fence(), &mut f.port).unwrap();
            assert_eq!(
                step.effects
                    .iter()
                    .filter(|e| matches!(e, ControlEffect::AbortNodeExecution { .. }))
                    .count(),
                1
            );
            if !decision_first {
                assert_eq!(
                    f.materialized().requests[0].result,
                    RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
                );
            }
            assert_eq!(
                f.control.route(node_execution()),
                NodeExecutionState::Aborting
            );
            assert!(
                f.control
                    .handle(at(0), fence(), &mut f.port)
                    .unwrap()
                    .effects
                    .is_empty()
            );
            f.reject(2, 20, active_header_input(3), OperationOutcome::Gone);
        }
    }
    #[test]
    fn original_node_execution_expiry_and_execution_retirement_keep_one_horizon_in_either_root_order()
     {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        for retire_first in [false, true] {
            let mut f = ActiveControlFixture::new(100);
            f.finish_original();
            let retirement = NonZeroU64::new(2).unwrap();
            let mut exits = 0;
            for retire in [retire_first, !retire_first] {
                let input = if retire {
                    ControlInput::ExecutionRetired {
                        decision: None,
                        node_execution: node_execution(),
                        retirement,
                    }
                } else {
                    ControlInput::NodeExecutionExpired {
                        decision: None,
                        node_execution: node_execution(),
                        retirement,
                    }
                };
                let step = f.control.handle(at(120), input, &mut f.port).unwrap();
                exits += 1;
                assert_eq!(
                    step.effects
                        .iter()
                        .filter(|e| matches!(e, ControlEffect::RetireReservation(_)))
                        .count(),
                    usize::from(retire)
                );
                assert_eq!(
                    step.effects
                        .iter()
                        .filter(|e| matches!(e, ControlEffect::RemoveHost { .. }))
                        .count(),
                    usize::from(exits == 2)
                );
                assert_eq!(
                    f.control.route(node_execution()),
                    if retire && exits == 1 {
                        NodeExecutionState::TerminalRetained
                    } else {
                        NodeExecutionState::Gone
                    }
                );
            }
            let duplicate = f
                .control
                .handle(
                    at(121),
                    ControlInput::ExecutionRetired {
                        decision: None,
                        node_execution: node_execution(),
                        retirement,
                    },
                    &mut f.port,
                )
                .unwrap();
            assert!(duplicate.effects.is_empty());
            f.control
                .handle(
                    at(121),
                    ControlInput::HostRemoved {
                        node_execution: node_execution(),
                    },
                    &mut f.port,
                )
                .unwrap();
            assert_eq!(
                f.control.route(node_execution()),
                NodeExecutionState::Absent
            );
        }
    }

    #[test]
    fn task_update_inspection_reads_only_the_original_refusal_before_and_after_task_custody_exit() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        let mut ordinal = 9_100_000;
        let mut inspect = |core: &mut NodeExecutionCore,
                           port: &mut Port,
                           identity: TaskIdentity,
                           deadline: MonotonicInstant,
                           expected: OperationOutcome| {
            ordinal += 1;
            let token = NonZeroU64::new(ordinal).unwrap();
            let request = RequestReplyTag {
                token,
                operation: operation(190),
                deadline,
            };
            let admissions = port.calls.len();
            let step = core
                .handle_request(
                    at(0),
                    request,
                    NodeExecutionCommand::InspectTaskUpdate { task: identity },
                    port,
                )
                .unwrap();
            assert_eq!(step.requests.len(), 1);
            assert_eq!(step.requests[0].request, request);
            assert_eq!(step.requests[0].task, Some(identity));
            assert_eq!(step.requests[0].result, RequestResult::Outcome(expected));
            assert!(step.effects.is_empty(), "inspection owns no domain effect");
            assert_eq!(port.calls.len(), admissions, "no Task admission or grant");
        };
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(1),
            OperationOutcome::InvalidStateOrRequest,
        );
        let foreign = TaskIdentity::new(
            task(1).query_execution_id(),
            task(1).stage_id(),
            task(1).task_id(),
            WorkerProcessId::try_from_bytes(bytes(9)).unwrap(),
        );
        inspect(
            &mut core,
            &mut port,
            foreign,
            at(1),
            OperationOutcome::IdentityMismatch,
        );
        create(&mut core, &mut port, 1);
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(1),
            OperationOutcome::InvalidStateOrRequest,
        );
        loaded(&mut core, &mut port, 1);
        let live_status = core.status(task(1)).unwrap().clone();
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(1),
            OperationOutcome::InvalidStateOrRequest,
        );
        assert_eq!(core.status(task(1)).unwrap(), &live_status);
        core.handle(
            at(0),
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Canceled(
                    CancelReason::UpstreamNoLongerNeeded,
                ))),
            },
            &mut port,
        )
        .unwrap();
        core.handle(
            at(0),
            NodeExecutionInput::Adjudicate { task: task(1) },
            &mut port,
        )
        .unwrap();
        for fact in [
            PhysicalFact::LoaderExited,
            PhysicalFact::PreparationExited,
            PhysicalFact::ActualStopped,
            PhysicalFact::OutputReleased,
            PhysicalFact::RootIdle,
        ] {
            core.handle(
                at(0),
                NodeExecutionInput::Physical {
                    task: task(1),
                    fact,
                },
                &mut port,
            )
            .unwrap();
        }
        core.handle(
            at(0),
            NodeExecutionInput::Finish { task: task(1) },
            &mut port,
        )
        .unwrap();
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(1),
            OperationOutcome::TerminalRejected,
        );
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(0),
            OperationOutcome::OperationTimedOut,
        );
        core.handle(
            at(0),
            NodeExecutionInput::Physical {
                task: task(1),
                fact: PhysicalFact::ResourcesConverged,
            },
            &mut port,
        )
        .unwrap();
        let record = core.task(task(1)).unwrap();
        let custody = NodeExecutionInput::TaskExecutionCustodyRetired {
            task: task(1),
            payload: record.payload,
            close_epoch: record.applied_close_generation,
        };
        core.handle(at(0), custody, &mut port).unwrap();
        assert_eq!(core.state(), NodeExecutionState::Active);
        assert!(core.task(task(1)).is_none() && core.decided_task(task(1)).is_some());
        inspect(
            &mut core,
            &mut port,
            task(1),
            at(1),
            OperationOutcome::TerminalRejected,
        );
    }
    #[test]
    fn expired_create_replay_checks_the_entity_before_claiming_nothing_was_created() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        let request = |token, operation_id| RequestReplyTag {
            token: NonZeroU64::new(token).unwrap(),
            operation: operation(operation_id),
            deadline: at(1),
        };
        let command = || NodeExecutionCommand::Create {
            task: task(1),
            payload: PayloadId(99),
        };
        let creating = core
            .handle_request(at(1), request(1, 2), command(), &mut port)
            .unwrap();
        assert_eq!(
            creating.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        core.handle(
            at(1),
            NodeExecutionInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
        let accepted = core
            .handle_request(at(1), request(2, 3), command(), &mut port)
            .unwrap();
        assert_eq!(
            accepted.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Idempotent)
        );
        assert_eq!(port.calls.len(), 1);
    }
    #[test]
    fn the_same_wire_operation_does_not_join_distinct_tasks_or_replace_a_settled_body() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        let requests = [
            RequestReplyTag {
                token: NonZeroU64::new(81).unwrap(),
                operation: operation(9),
                deadline: at(100),
            },
            RequestReplyTag {
                token: NonZeroU64::new(82).unwrap(),
                operation: operation(9),
                deadline: at(100),
            },
        ];
        for (index, request) in requests.into_iter().enumerate() {
            let n = index as u32 + 1;
            core.handle_request(
                at(0),
                request,
                NodeExecutionCommand::Create {
                    task: task(n),
                    payload: PayloadId(u64::from(n)),
                },
                &mut port,
            )
            .unwrap();
        }
        assert!(port.calls.is_empty());
        assert!(core.task(task(1)).is_some());
        assert!(core.task(task(2)).is_some());
        let first = core
            .handle(
                at(0),
                NodeExecutionInput::Loaded {
                    task: task(1),
                    result: Ok(cost()),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(first.requests.len(), 1);
        assert_eq!(first.requests[0].request, requests[0]);
        assert_eq!(first.requests[0].task, Some(task(1)));
        let original_body = first.requests[0].body.clone();
        let second = core
            .handle(
                at(0),
                NodeExecutionInput::Loaded {
                    task: task(2),
                    result: Err(OperationOutcome::ResourceExhausted.into()),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(second.requests.len(), 1);
        assert_eq!(second.requests[0].request, requests[1]);
        assert_eq!(second.requests[0].task, Some(task(2)));
        assert_eq!(
            first.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert_eq!(
            second.requests[0].result,
            RequestResult::Outcome(OperationOutcome::ResourceExhausted)
        );
        assert!(std::sync::Arc::ptr_eq(
            &original_body,
            &first.requests[0].body
        ));
        assert!(!std::sync::Arc::ptr_eq(
            &original_body,
            &second.requests[0].body
        ));
        for reply in [&first.requests[0], &second.requests[0]] {
            assert!(reply.body.matches(reply.result));
        }
    }
    fn selector_node_execution(query: u64, coordinator: u8) -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(
                QueryId::new(
                    i64::try_from(query).unwrap(),
                    i64::try_from(query + 1).unwrap(),
                ),
                AttemptId::new(1).unwrap(),
            )
            .unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes(coordinator)).unwrap(),
            node_execution().worker_process_id(),
        )
    }

    fn another_control_node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(7301, 7302), AttemptId::new(1).unwrap()).unwrap(),
            node_execution().coordinator_process_id(),
            node_execution().worker_process_id(),
        )
    }
    struct ActiveControlFixture {
        control: novarocks_worker_decisions::control::ControlCore,
        port: Port,
    }
    impl ActiveControlFixture {
        fn new(deadline: u64) -> Self {
            let mut control = control();
            let mut port = Port::default();
            let first = control
                .handle_request(
                    at(0),
                    RequestReplyTag {
                        token: NonZeroU64::new(1).unwrap(),
                        operation: operation(2),
                        deadline: at(deadline),
                    },
                    active_header_input(1),
                    &mut port,
                )
                .unwrap();

            assert!(first.requests.is_empty());
            assert_eq!(port.calls.len(), 1);
            Self { control, port }
        }
        fn request(
            &mut self,
            token: u64,
            deadline: u64,
            input: novarocks_worker_decisions::control::ControlInput,
        ) -> novarocks_worker_decisions::control::ControlStep {
            self.control
                .handle_request(
                    at(0),
                    RequestReplyTag {
                        token: NonZeroU64::new(token).unwrap(),
                        operation: operation(2),
                        deadline: at(deadline),
                    },
                    input,
                    &mut self.port,
                )
                .unwrap()
        }
        fn reject(
            &mut self,
            token: u64,
            deadline: u64,
            input: novarocks_worker_decisions::control::ControlInput,
            outcome: OperationOutcome,
        ) {
            let calls = self.port.calls.len();
            let refused = self.request(token, deadline, input);
            assert!(
                refused.effects.is_empty(),
                "a conflict cannot act on the original operation"
            );
            assert_eq!(refused.requests.len(), 1);
            assert_eq!(
                refused.requests[0].request.token,
                NonZeroU64::new(token).unwrap()
            );
            assert_eq!(refused.requests[0].result, RequestResult::Outcome(outcome));
            assert_eq!(self.port.calls.len(), calls);
        }
        fn materialized(&mut self) -> novarocks_worker_decisions::control::ControlStep {
            self.control
                .handle(
                    at(0),
                    novarocks_worker_decisions::control::ControlInput::HeaderDecided {
                        node_execution: node_execution(),
                        decision: active_header_decision(),
                    },
                    &mut self.port,
                )
                .unwrap()
        }
        fn finish_original(&mut self) {
            let completed = self.materialized();
            assert_eq!(completed.requests.len(), 1);
            assert_eq!(
                completed.requests[0].request.token,
                NonZeroU64::new(1).unwrap()
            );
            assert_eq!(
                completed.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Accepted)
            );

            assert_eq!(self.port.calls.len(), 1);
        }
    }
    fn header_decision(step: &NodeExecutionStep) -> (NonZeroU64, HeaderDecision) {
        let decisions: Vec<_> = step
            .effects
            .iter()
            .filter_map(|effect| match effect {
                NodeExecutionEffect::HeaderDecided {
                    node_execution: identity,
                    close_epoch,
                    decision,
                } => {
                    assert_eq!(*identity, node_execution());
                    Some((*close_epoch, decision.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(decisions.len(), 1, "one decision for the actual input");
        decisions[0].clone()
    }

    trait EstablishmentContract {
        type Shape: std::fmt::Debug + PartialEq;
        fn contract(self) -> Self::Shape;
    }
    impl EstablishmentContract for HeaderDecision {
        type Shape = (
            NodeExecutionState,
            Result<OperationOutcome, novarocks_worker_decisions::node_execution::DomainRefusal>,
        );
        fn contract(self) -> Self::Shape {
            (self.state, self.outcome)
        }
    }
    impl EstablishmentContract for (NonZeroU64, HeaderDecision) {
        type Shape = (NonZeroU64, <HeaderDecision as EstablishmentContract>::Shape);
        fn contract(self) -> Self::Shape {
            (self.0, self.1.contract())
        }
    }
    fn assert_header_contract<T: EstablishmentContract>(actual: T, expected: T) {
        assert_eq!(actual.contract(), expected.contract());
    }

    fn active_header_decision() -> HeaderDecision {
        let mut original = core();
        let step = original
            .handle(
                at(0),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut Port::default(),
            )
            .unwrap();
        header_decision(&step).1
    }
    fn closed_header_decision(
        state: NodeExecutionState,
        outcome: OperationOutcome,
    ) -> HeaderDecision {
        HeaderDecision {
            state,
            outcome: Ok(outcome),
            acknowledgement: None,
            decided_at: at(0),
        }
    }
    fn materialization_refusal() -> AdmissionRefusal {
        use novarocks_execution_types::{
            OperationDomainFailure, SafeDetail,
            failure::{FailureClass, FailureFact, FailureReason, domain},
            operation::DomainFailureOutcome,
        };
        AdmissionRefusal::Domain(
            DomainFailureOutcome::InvalidStateOrRequest,
            OperationDomainFailure::new(
                FailureFact::new(
                    FailureClass::Data,
                    FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(91).unwrap()),
                ),
                SafeDetail::truncating("node execution shared facts materialization rejected"),
            ),
        )
    }

    fn release_while_materialization_is_outstanding(core: &mut NodeExecutionCore, port: &mut Port) {
        let releasing = core
            .apply_fixture(
                at(0),
                rpc(operation(71), NodeExecutionCommand::Release),
                port,
            )
            .unwrap();
        assert_eq!(core.state(), NodeExecutionState::Releasing);

        assert_eq!(releasing.requests.len(), 1);
        assert!(
            !releasing
                .effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
        );
    }
    fn creation_and_routed_request_with_deadlines(first: u64, second: u64) -> ActiveControlFixture {
        use novarocks_worker_decisions::control::ControlInput;
        let mut f = ActiveControlFixture::new(first);
        let mut input = active_header_input(2);
        let ControlInput::CreationHeader { request, .. } = &mut input else {
            unreachable!()
        };
        *request = operation(3);
        let route = f
            .control
            .handle_request(
                at(0),
                RequestReplyTag {
                    token: NonZeroU64::new(2).unwrap(),
                    operation: operation(3),
                    deadline: at(second),
                },
                input,
                &mut f.port,
            )
            .unwrap();
        routed_header_request(&route);
        f
    }

    fn terminal_typed_header_decision() -> HeaderDecision {
        use novarocks_worker_decisions::node_execution::DomainRefusal;
        let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
            unreachable!()
        };
        HeaderDecision {
            state: NodeExecutionState::TerminalRetained,
            outcome: Err(DomainRefusal { outcome, failure }),
            acknowledgement: None,
            decided_at: at(0),
        }
    }

    #[test]
    fn root_routes_existing_establish_fields_without_interpreting_entity_equality() {
        use novarocks_worker_decisions::control::ControlInput;
        for changed in 1..8 {
            let mut f = ActiveControlFixture::new(100);
            let mut candidate = active_header_input(2);
            let ControlInput::CreationHeader { semantics, .. } = &mut candidate else {
                unreachable!()
            };
            match changed {
                1 => {
                    semantics.catalog =
                        novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
                }
                2 => {
                    semantics.shared_filter =
                        novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
                }
                3 => {
                    semantics.query_options =
                        novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
                }
                4 => {
                    semantics.credential_domain_id =
                        novarocks_execution_types::CredentialDomainId::new(2)
                }
                5 => {
                    semantics.credential_epoch =
                        novarocks_execution_types::CredentialEpoch::new(2).unwrap()
                }
                6 => {
                    semantics.identity =
                        novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
                }
                7 => {}
                _ => unreachable!(),
            }
            let ControlInput::CreationHeader {
                semantics: expected_semantics,
                ..
            } = &candidate
            else {
                unreachable!()
            };
            let expected_semantics = *expected_semantics;
            let routed = f.request(2, 100, candidate);
            let (target, actual) = routed_header_request(&routed);
            assert_eq!(actual.semantics, expected_semantics);
            assert_eq!(target, node_execution());
            assert_eq!(actual.payload, PayloadId(2));
            let completed = finish_routed_header(
                &mut f.control,
                &mut f.port,
                &routed,
                0,
                0,
                Ok(if changed == 7 {
                    OperationOutcome::Idempotent
                } else {
                    OperationOutcome::NodeExecutionConflict
                }),
            );
            assert_eq!(
                completed.requests[0].request.token,
                NonZeroU64::new(2).unwrap()
            );
            assert_eq!(
                completed.requests[0].result,
                RequestResult::Outcome(if changed == 7 {
                    OperationOutcome::Idempotent
                } else {
                    OperationOutcome::NodeExecutionConflict
                })
            );
            f.finish_original();
        }
    }
    #[test]
    fn distinct_executions_with_the_same_operation_have_independent_claims() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(100);
        let other = another_control_node_execution();
        let request = ControlInput::CreationHeader {
            node_execution: other,
            request: operation(2),
            payload: PayloadId(2),
            semantics: semantics(),
            generation: NonZeroU64::MIN,
        };
        let taken = f.request(2, 100, request);
        assert!(
            matches!(taken.effects.as_slice(),[ControlEffect::Materialize{node_execution,..}] if *node_execution==other)
        );
        assert_eq!(f.control.route(other), NodeExecutionState::Establishing);
        assert_eq!(
            f.materialized().requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert_eq!(f.control.route(other), NodeExecutionState::Establishing);
        assert_eq!(f.port.calls.len(), 2);
    }
    #[test]
    fn same_operation_routed_requests_have_independent_results_and_settle_once() {
        let mut f = ActiveControlFixture::new(100);
        let second = f.request(2, 80, active_header_input(20));
        let third = f.request(3, 90, active_header_input(30));
        assert_eq!(routed_header_request(&second).1.payload, PayloadId(20));
        assert_eq!(routed_header_request(&third).1.payload, PayloadId(30));
        let first = f.materialized();
        assert_eq!(first.requests.len(), 1);
        assert_eq!(first.requests[0].request.token, NonZeroU64::new(1).unwrap());
        assert_eq!(
            first.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        for (route, token, outcome) in [
            (third, 3, OperationOutcome::NodeExecutionConflict),
            (second, 2, OperationOutcome::Idempotent),
        ] {
            let completed =
                finish_routed_header(&mut f.control, &mut f.port, &route, 0, 0, Ok(outcome));
            assert_eq!(completed.requests.len(), 1);
            assert_eq!(
                completed.requests[0].request.token,
                NonZeroU64::new(token).unwrap()
            );
            assert_eq!(
                completed.requests[0].result,
                RequestResult::Outcome(outcome)
            );
            assert!(
                finish_routed_header(&mut f.control, &mut f.port, &route, 0, 0, Ok(outcome))
                    .requests
                    .is_empty()
            );
        }
        assert_eq!(f.port.calls.len(), 1);
    }
    #[test]
    fn a_different_operation_routes_its_own_payload_instead_of_joining_the_directory_body() {
        use novarocks_worker_decisions::control::ControlInput;
        let mut f = ActiveControlFixture::new(100);
        let mut candidate = active_header_input(30);
        let ControlInput::CreationHeader { request, .. } = &mut candidate else {
            unreachable!()
        };
        *request = operation(3);
        let routed = f
            .control
            .handle_request(
                at(0),
                RequestReplyTag {
                    token: NonZeroU64::new(2).unwrap(),
                    operation: operation(3),
                    deadline: at(100),
                },
                candidate,
                &mut f.port,
            )
            .unwrap();
        assert_eq!(routed_header_request(&routed).1.payload, PayloadId(30));
        let completed = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &routed,
            0,
            0,
            Ok(OperationOutcome::NodeExecutionConflict),
        );
        assert_eq!(completed.requests[0].request.operation, operation(3));
        assert_eq!(
            completed.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionConflict)
        );
        f.finish_original();
    }
    #[test]
    fn an_expired_existing_request_neither_routes_nor_replays_another_requests_body() {
        let mut f = ActiveControlFixture::new(100);
        let timed_out = f.request(2, 0, active_header_input(2));
        assert_eq!(timed_out.requests.len(), 1);
        assert_eq!(
            timed_out.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            timed_out.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert!(timed_out.effects.is_empty());
        f.finish_original();
    }
    #[test]
    fn a_routed_conflict_does_not_take_or_replace_the_original_creation_success() {
        let mut f = ActiveControlFixture::new(100);
        let route = f.request(2, 100, active_header_input(2));
        let first = f.materialized();
        assert_eq!(first.requests.len(), 1);
        assert_eq!(first.requests[0].request.token, NonZeroU64::new(1).unwrap());
        assert_eq!(
            first.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        let conflict = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            0,
            0,
            Ok(OperationOutcome::NodeExecutionConflict),
        );
        assert_eq!(conflict.requests.len(), 1);
        assert_eq!(
            conflict.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            conflict.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionConflict)
        );
        assert_eq!(
            first.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
    }
    #[test]
    fn active_control_shape_dies_with_the_last_waiter_without_revoking_materialization() {
        use novarocks_worker_decisions::control::ControlInput;
        let mut f = ActiveControlFixture::new(1);
        let expired = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(expired.requests.len(), 1);
        assert_eq!(
            expired.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Establishing
        );
        let completed = f
            .control
            .handle(
                at(1),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: active_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(
            completed.requests.is_empty(),
            "the expired original waiter stays retired"
        );
    }
    #[test]
    fn materialize_preserves_the_complete_original_establishment_for_the_node_execution_core() {
        use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut control = control();
        let mut port = Port::default();
        let original = HeaderClaim {
            operation: operation(72),

            payload: PayloadId(901),
            semantics: novarocks_worker_decisions::control::HeaderFacts {
                catalog: ContentFingerprint::from_bytes([41; 16]),
                shared_filter: ContentFingerprint::from_bytes([42; 16]),
                identity: novarocks_execution_types::operation_identity_fingerprint(
                    &novarocks_execution_types::OperationIdentity::Background,
                ),
                query_options: ContentFingerprint::from_bytes([43; 16]),
                credential_domain_id: CredentialDomainId::new(44),
                credential_epoch: CredentialEpoch::new(45).unwrap(),
            },
            elected_at: at(2),
        };
        let elected = control
            .handle_request(
                at(2),
                RequestReplyTag {
                    token: NonZeroU64::MIN,
                    operation: original.operation,
                    deadline: at(50),
                },
                ControlInput::CreationHeader {
                    request: original.operation,
                    node_execution: node_execution(),
                    payload: original.payload,
                    semantics: original.semantics,
                    generation: NonZeroU64::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();

        let materializations: Vec<_> = elected
            .effects
            .iter()
            .filter_map(|effect| match effect {
                ControlEffect::Materialize {
                    node_execution,
                    header,
                    generation,
                    ..
                } => Some((*node_execution, *header, *generation)),
                _ => None,
            })
            .collect();
        assert_eq!(
            materializations,
            vec![(node_execution(), original, NonZeroU64::new(1).unwrap())]
        );
        let (identity, header, generation) = materializations[0];
        let mut node_execution_core = core_with_header(header);
        assert_eq!(node_execution_core.identity(), identity);
        assert_eq!(node_execution_core.generation(), generation);
        assert_eq!(node_execution_core.header(), original);
        assert_eq!(node_execution_core.next_deadline(), Some(at(32)));
        assert_eq!(
            node_execution_core
                .handle(at(1), NodeExecutionInput::Tick, &mut port)
                .unwrap_err(),
            novarocks_worker_decisions::node_execution::CoreError::TimeRegressed
        );
        let _finished = node_execution_core
            .handle(
                at(4),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();

        assert_eq!(node_execution_core.state(), NodeExecutionState::Active);
        assert_eq!(node_execution_core.header(), original);
    }
    #[test]
    fn matching_node_execution_and_generation_do_not_replace_the_original_establish_header() {
        use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
        let original = HeaderClaim {
            operation: operation(2),
            payload: PayloadId(1),
            semantics: semantics(),
            elected_at: at(0),
        };
        let original_core = core_with_header(original);
        // Each original header field remains independently meaningful, even when
        // the routing identity and protocol generation happen to be identical.
        for changed in [0, 2, 3, 4, 5, 6, 7, 8, 9] {
            let mut candidate = original;
            match changed {
                0 => candidate.operation = operation(3),
                2 => candidate.payload = PayloadId(2),
                3 => candidate.semantics.catalog = ContentFingerprint::from_bytes([9; 16]),
                4 => candidate.semantics.shared_filter = ContentFingerprint::from_bytes([9; 16]),
                5 => candidate.semantics.query_options = ContentFingerprint::from_bytes([9; 16]),
                6 => candidate.semantics.credential_domain_id = CredentialDomainId::new(2),
                7 => candidate.semantics.credential_epoch = CredentialEpoch::new(2).unwrap(),
                8 => candidate.semantics.identity = ContentFingerprint::from_bytes([8; 16]),
                9 => candidate.elected_at = at(1),
                _ => unreachable!(),
            }
            assert_ne!(candidate, original);
            let candidate_core = core_with_header(candidate);
            assert_eq!(candidate_core.identity(), original_core.identity());
            assert_eq!(candidate_core.generation(), original_core.generation());
            assert_eq!(candidate_core.header(), candidate);
            assert_ne!(candidate_core.header(), original_core.header());
            assert_eq!(original_core.header(), original);
        }
    }
    #[test]
    fn materialize_carries_the_winning_step_time_without_resetting_the_initial_lease() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut control = control();
        let mut port = Port::default();
        let elected = control
            .handle_request(
                at(2),
                RequestReplyTag {
                    token: NonZeroU64::MIN,
                    operation: operation(2),
                    deadline: at(50),
                },
                ControlInput::CreationHeader {
                    request: operation(2),
                    node_execution: node_execution(),

                    payload: PayloadId(1),
                    semantics: semantics(),
                    generation: NonZeroU64::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();

        let header = elected
            .effects
            .iter()
            .find_map(|effect| match effect {
                ControlEffect::Materialize { header, .. } => Some(*header),
                _ => None,
            })
            .expect("the actual elected Materialize effect");
        assert_eq!(header.elected_at, at(2));
        // The first observed driver input can be delayed; construction has no
        // independent clock or lease argument that could move the origin.
        let mut node_execution_core = core_with_header(header);
        let _delayed = node_execution_core
            .handle(at(19), NodeExecutionInput::Tick, &mut port)
            .unwrap();

        assert_eq!(node_execution_core.next_deadline(), Some(at(32)));
        let established = node_execution_core
            .handle(
                at(31),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_header_contract(
            header_decision(&established),
            (NonZeroU64::new(1).unwrap(), active_header_decision()),
        );
        assert_eq!(node_execution_core.next_deadline(), Some(at(32)));
        let duplicate = node_execution_core
            .handle(
                at(31),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(header_decision(&duplicate), header_decision(&established));
        assert_eq!(node_execution_core.next_deadline(), Some(at(32)));
        let expired = node_execution_core
            .handle(
                at(32),
                NodeExecutionInput::MaterializationFinished {
                    result: Ok(NodeExecutionMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_header_contract(
            header_decision(&expired),
            (
                NonZeroU64::new(2).unwrap(),
                closed_header_decision(
                    NodeExecutionState::Aborting,
                    OperationOutcome::NodeExecutionTerminalReceipt,
                ),
            ),
        );
        assert_eq!(node_execution_core.state(), NodeExecutionState::Aborting);
        assert!(
            expired
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::CloseExternalAdmission { .. }))
        );
        assert!(!expired.effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::HeaderDecided {
                decision: HeaderDecision {
                    state: NodeExecutionState::Active,
                    ..
                },
                ..
            }
        )));
    }
    #[test]
    fn a_late_first_establishment_reports_expiry_and_cannot_reopen_on_repetition() {
        let mut node_execution_core = core_at(at(2));
        let mut port = Port::default();
        for now in [at(32), at(33)] {
            let closed = node_execution_core
                .handle(
                    now,
                    NodeExecutionInput::MaterializationFinished {
                        result: Ok(NodeExecutionMaterialized {
                            initial_credential_resource: 101,
                        }),
                    },
                    &mut port,
                )
                .unwrap();
            assert_header_contract(
                header_decision(&closed),
                (
                    NonZeroU64::new(2).unwrap(),
                    closed_header_decision(
                        NodeExecutionState::Aborting,
                        OperationOutcome::NodeExecutionTerminalReceipt,
                    ),
                ),
            );
            assert_eq!(node_execution_core.state(), NodeExecutionState::Aborting);
        }
        assert!(port.calls.is_empty());
    }
    #[test]
    fn an_abort_before_establishment_keeps_its_original_closed_outcome() {
        let mut node_execution_core = core();
        let mut port = Port::default();
        let _aborted = node_execution_core
            .apply_fixture(
                at(1),
                rpc(
                    operation(2),
                    NodeExecutionCommand::Abort {
                        cause: AbortCause::QueryFailed,
                    },
                ),
                &mut port,
            )
            .unwrap();

        for now in [at(1), at(31)] {
            let closed = node_execution_core
                .handle(
                    now,
                    NodeExecutionInput::MaterializationFinished {
                        result: Ok(NodeExecutionMaterialized {
                            initial_credential_resource: 101,
                        }),
                    },
                    &mut port,
                )
                .unwrap();
            assert_header_contract(
                header_decision(&closed),
                (
                    NonZeroU64::new(2).unwrap(),
                    closed_header_decision(
                        NodeExecutionState::Aborting,
                        OperationOutcome::NodeExecutionTerminalReceipt,
                    ),
                ),
            );
            assert_eq!(node_execution_core.state(), NodeExecutionState::Aborting);
        }
    }
    #[test]
    fn establish_reply_expiry_does_not_undo_the_redeemed_ticket_or_node_execution_materialization()
    {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut control = control();
        let mut port = Port::default();
        control
            .handle_request(
                at(0),
                RequestReplyTag {
                    token: NonZeroU64::new(1).unwrap(),
                    operation: operation(2),
                    deadline: at(1),
                },
                ControlInput::CreationHeader {
                    request: operation(2),
                    node_execution: node_execution(),

                    payload: PayloadId(1),
                    semantics: semantics(),
                    generation: NonZeroU64::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        let expired = control
            .handle(at(1), ControlInput::Tick, &mut port)
            .unwrap();
        assert_eq!(
            expired.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert_eq!(
            control.route(node_execution()),
            NodeExecutionState::Establishing
        );
        assert!(
            !expired
                .effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RetireReservation(_)))
        );
        let materialized = control
            .handle(
                at(2),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: active_header_decision(),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(control.route(node_execution()), NodeExecutionState::Active);
        assert!(materialized.requests.is_empty());
        assert_eq!(port.calls.len(), 1);
    }
    #[test]
    fn coordinator_fence_blocks_late_materialization_and_new_entity_routing() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(100);
        let route = f.request(2, 100, active_header_input(2));
        routed_header_request(&route);
        f.control
            .handle(
                at(0),
                ControlInput::FenceCoordinator {
                    coordinator: node_execution().coordinator_process_id(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Aborting
        );
        let late = f.materialized();
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Aborting
        );
        assert!(late.effects.iter().all(|effect| !matches!(
            effect,
            ControlEffect::Route {
                state: NodeExecutionState::Active,
                ..
            }
        )));
        f.reject(3, 100, active_header_input(3), OperationOutcome::Gone);
        let completed = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            0,
            0,
            Ok(OperationOutcome::InvalidStateOrRequest),
        );
        assert_eq!(
            completed.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            completed.requests[0].result,
            RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
        );
        assert_eq!(f.port.calls.len(), 1);
    }
    #[test]
    fn typed_node_execution_materialization_capacity_refusal_keeps_its_failure_projection() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let refusal = typed_resource_refusal();
        let mut control = control();
        let mut port = Port {
            typed_reject: Some(refusal.clone()),
            ..Port::default()
        };
        let step = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    token: NonZeroU64::new(1).unwrap(),
                    operation: operation(2),
                    deadline: at(100),
                },
                ControlInput::CreationHeader {
                    request: operation(2),
                    node_execution: node_execution(),

                    payload: PayloadId(1),
                    semantics: semantics(),
                    generation: NonZeroU64::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        assert!(
            matches!(&step.requests[0].body, novarocks_worker_decisions::control::ControlReplyBody::Domain(value) if value.outcome.outcome() == refusal.outcome() && Some(&value.failure) == match &refusal { AdmissionRefusal::Domain(_, failure) => Some(failure), _ => None })
        );
        assert_eq!(
            step.requests[0].result,
            RequestResult::Outcome(refusal.outcome())
        );
        assert!(!step.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Materialize { .. } | ControlEffect::RetireReservation(_)
        )));
        assert_eq!(control.route(node_execution()), NodeExecutionState::Absent);
    }
    #[test]
    fn a_routed_deadline_cancels_only_that_route_without_a_reply_selector_loop() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(100);
        let route = f.request(2, 1, active_header_input(2));
        let original = routed_header_request(&route).1.request;
        let timed = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(timed.requests.len(), 1);
        assert_eq!(timed.requests[0].request, original);
        assert_eq!(
            timed.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert_eq!(
            timed
                .effects
                .iter()
                .filter(|effect| matches!(
                    effect,
                    ControlEffect::CancelHeaderRoute { node_execution: target, request }
                        if *target == node_execution() && *request == original
                ))
                .count(),
            1
        );
        let idle = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(idle.effects.is_empty());
        assert!(idle.requests.is_empty());
        let late = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            1,
            0,
            Ok(OperationOutcome::Idempotent),
        );
        assert!(late.requests.is_empty());
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Establishing
        );
    }
    #[test]
    fn a_routed_decision_uses_its_node_execution_time_instead_of_root_delivery_time() {
        let mut f = ActiveControlFixture::new(1);
        let route = f.request(2, 1, active_header_input(2));
        let first = f.materialized();
        assert_eq!(first.requests[0].request.token, NonZeroU64::new(1).unwrap());
        let late = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            2,
            0,
            Ok(OperationOutcome::Idempotent),
        );
        assert_eq!(late.requests[0].request.token, NonZeroU64::new(2).unwrap());
        assert_eq!(
            late.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Idempotent)
        );
    }
    #[test]
    fn typed_materialization_failure_is_original_and_does_not_decide_a_routed_request() {
        use novarocks_worker_decisions::{
            control::{ControlInput, ControlReplyBody},
            node_execution::DomainRefusal,
        };
        let refusal = materialization_refusal();
        let AdmissionRefusal::Domain(outcome, failure) = refusal.clone() else {
            unreachable!()
        };
        let expected = DomainRefusal { outcome, failure };
        let mut f = ActiveControlFixture::new(1);
        let route = f.request(2, 1, active_header_input(2));
        let mut node_execution_core = core();
        let finished = node_execution_core
            .handle(
                at(0),
                NodeExecutionInput::MaterializationFinished {
                    result: Err(refusal),
                },
                &mut f.port,
            )
            .unwrap();
        let (close_epoch, decision) = header_decision(&finished);
        assert_eq!(close_epoch, NonZeroU64::new(2).unwrap());
        assert_eq!(decision.outcome, Err(expected.clone()));
        let first = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision,
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(first.requests.len(), 1);
        assert_eq!(first.requests[0].request.token, NonZeroU64::new(1).unwrap());
        assert_eq!(first.requests[0].body, ControlReplyBody::Domain(expected));
        let duplicate = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: active_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        assert!(duplicate.requests.is_empty());
        let second = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            2,
            0,
            Ok(OperationOutcome::InvalidStateOrRequest),
        );
        assert_eq!(second.requests.len(), 1);
        assert_eq!(
            second.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            second.requests[0].result,
            RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
        );
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Aborting
        );
    }
    #[test]
    fn materialization_host_error_preserves_domain_facts_without_replacing_the_first_close_cause() {
        for expired in [false, true] {
            let mut node_execution_core = core();
            let mut port = Port::default();
            let now = if expired { 30 } else { 1 };
            if !expired {
                node_execution_core
                    .apply_fixture(
                        at(now),
                        rpc(
                            operation(2),
                            NodeExecutionCommand::Abort {
                                cause: AbortCause::QueryFailed,
                            },
                        ),
                        &mut port,
                    )
                    .unwrap();
            }
            let error = node_execution_core
                .handle(
                    at(now),
                    NodeExecutionInput::MaterializationFinished {
                        result: Err(materialization_refusal()),
                    },
                    &mut port,
                )
                .unwrap();
            let (_, decision) = header_decision(&error);
            let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
                unreachable!()
            };
            assert_eq!(
                decision.outcome,
                Err(novarocks_worker_decisions::node_execution::DomainRefusal { outcome, failure })
            );
            assert_eq!(decision.state, NodeExecutionState::Aborting);
            let later = node_execution_core
                .handle(
                    at(31),
                    NodeExecutionInput::MaterializationFinished {
                        result: Ok(NodeExecutionMaterialized {
                            initial_credential_resource: 101,
                        }),
                    },
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                header_decision(&later).1.outcome,
                Ok(OperationOutcome::NodeExecutionTerminalReceipt)
            );
        }
    }
    #[test]
    fn late_materialization_error_reports_actual_releasing_or_terminal_state_without_rollback() {
        use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
        for host_released in [false, true] {
            let mut f = ActiveControlFixture::new(100);
            let mut node_execution_core = core();
            release_while_materialization_is_outstanding(&mut node_execution_core, &mut f.port);
            if host_released {
                node_execution_core
                    .handle(
                        at(0),
                        NodeExecutionInput::MaterializationWithdrawn,
                        &mut f.port,
                    )
                    .unwrap();
                node_execution_core
                    .handle(
                        at(0),
                        NodeExecutionInput::RuntimeFiltersSealed {
                            node_execution: node_execution(),
                        },
                        &mut f.port,
                    )
                    .unwrap();
                // Logical host release is an environment fact. It does not assert
                // that the separate materialization Work/report has retired.
                node_execution_core
                    .handle(at(0), NodeExecutionInput::HostReleased, &mut f.port)
                    .unwrap();
                assert!(!node_execution_core.is_compact_retained());
            }
            let error = node_execution_core
                .handle(
                    at(1),
                    NodeExecutionInput::MaterializationFinished {
                        result: Err(materialization_refusal()),
                    },
                    &mut f.port,
                )
                .unwrap();
            let (_, decision) = header_decision(&error);
            let state = if host_released {
                NodeExecutionState::TerminalRetained
            } else {
                NodeExecutionState::Releasing
            };
            assert_eq!(decision.state, state);
            assert_eq!(node_execution_core.state(), state);
            assert!(!error.effects.iter().any(|effect| matches!(
                effect,
                NodeExecutionEffect::CloseExternalAdmission { .. }
                    | NodeExecutionEffect::ReleaseHost { .. }
            )));
            let result = f
                .control
                .handle(
                    at(1),
                    ControlInput::HeaderDecided {
                        node_execution: node_execution(),
                        decision,
                    },
                    &mut f.port,
                )
                .unwrap();
            assert_eq!(f.control.route(node_execution()), state);
            assert_eq!(result.requests.len(), 1);
            assert!(matches!(
                result.requests[0].body,
                ControlReplyBody::Domain(_)
            ));
        }
    }
    #[test]
    fn original_node_execution_materialization_failure_keeps_its_reply_and_a_pending_route_is_independent()
     {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
        let mut f = ActiveControlFixture::new(100);
        let route = f.request(2, 100, active_header_input(2));
        let calls = f.port.calls.len();
        let mut node_execution_core = core();
        let original_m = node_execution_core
            .handle(
                at(0),
                NodeExecutionInput::MaterializationFinished {
                    result: Err(materialization_refusal()),
                },
                &mut f.port,
            )
            .unwrap();
        let decision = header_decision(&original_m).1;
        let failure = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: decision.clone(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(failure.requests.len(), 1);
        let original = failure.requests[0].body.clone();
        assert!(matches!(original, ControlReplyBody::Domain(_)));
        let duplicate = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision,
                },
                &mut f.port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        assert!(duplicate.requests.is_empty());
        let refused = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            0,
            0,
            Ok(OperationOutcome::OwnerFailed),
        );
        assert_eq!(
            refused.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            refused.requests[0].result,
            RequestResult::Outcome(OperationOutcome::OwnerFailed)
        );
        assert_eq!(failure.requests[0].body, original);
        assert_eq!(f.port.calls.len(), calls);
        assert!(!failure.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Route {
                state: NodeExecutionState::Active,
                ..
            }
        )));
    }
    #[test]
    fn a_routed_typed_decision_keeps_its_own_time_without_reusing_the_creation_body() {
        use novarocks_worker_decisions::{
            control::{ControlInput, ControlReplyBody},
            node_execution::DomainRefusal,
        };
        let mut f = ActiveControlFixture::new(1);
        let route = f.request(2, 1, active_header_input(2));
        let first = f.materialized();
        let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
            unreachable!()
        };
        let expected = DomainRefusal { outcome, failure };
        let second = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            2,
            0,
            Err(expected.clone()),
        );
        assert_eq!(
            second.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(second.requests[0].body, ControlReplyBody::Domain(expected));
        assert_eq!(
            first.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert!(
            f.control
                .handle(at(2), ControlInput::Tick, &mut f.port)
                .unwrap()
                .requests
                .is_empty()
        );
    }
    #[test]
    fn materialization_decisions_reject_impossible_shapes_and_unknown_node_executions() {
        use novarocks_worker_decisions::{control::ControlInput, node_execution::CoreError};
        let mut f = ActiveControlFixture::new(100);
        let unknown = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: another_control_node_execution(),
                    decision: active_header_decision(),
                },
                &mut f.port,
            )
            .unwrap_err();
        assert_eq!(unknown, CoreError::WrongIdentity);
        for (state, outcome) in [
            (
                NodeExecutionState::Establishing,
                Ok(OperationOutcome::Accepted),
            ),
            (
                NodeExecutionState::Active,
                Ok(OperationOutcome::NodeExecutionTerminalReceipt),
            ),
            (NodeExecutionState::Aborting, Ok(OperationOutcome::Accepted)),
        ] {
            assert_eq!(
                f.control
                    .handle(
                        at(0),
                        ControlInput::HeaderDecided {
                            node_execution: node_execution(),
                            decision: HeaderDecision {
                                state,
                                outcome,
                                acknowledgement: None,
                                decided_at: at(0)
                            },
                        },
                        &mut f.port
                    )
                    .unwrap_err(),
                CoreError::IllegalFact
            );
            assert_eq!(
                f.control.route(node_execution()),
                NodeExecutionState::Establishing
            );
        }
        f.finish_original();
    }
    #[test]
    fn a_releasing_node_execution_does_not_accept_a_success_disguised_as_host_refusal() {
        use novarocks_worker_decisions::node_execution::CoreError;
        for outcome in [OperationOutcome::Accepted, OperationOutcome::Idempotent] {
            let mut node_execution_core = core();
            let mut port = Port::default();
            node_execution_core
                .apply_fixture(
                    at(1),
                    rpc(operation(2), NodeExecutionCommand::Release),
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                node_execution_core
                    .handle(
                        at(2),
                        NodeExecutionInput::MaterializationFinished {
                            result: Err(AdmissionRefusal::Verdict(outcome)),
                        },
                        &mut port
                    )
                    .unwrap_err(),
                CoreError::IllegalFact
            );
            assert_eq!(node_execution_core.state(), NodeExecutionState::Releasing);
            assert!(port.calls.is_empty());
        }
    }
    #[test]
    fn original_execution_retirement_does_not_backdate_a_delayed_materialization_reply() {
        use novarocks_worker_decisions::control::ControlInput;
        let mut f = ActiveControlFixture::new(1);
        let mut node_execution_core = core();
        release_while_materialization_is_outstanding(&mut node_execution_core, &mut f.port);
        let finished = node_execution_core
            .handle(
                at(2),
                NodeExecutionInput::MaterializationFinished {
                    result: Err(materialization_refusal()),
                },
                &mut f.port,
            )
            .unwrap();
        node_execution_core
            .handle(
                at(2),
                NodeExecutionInput::RuntimeFiltersSealed {
                    node_execution: node_execution(),
                },
                &mut f.port,
            )
            .unwrap();
        node_execution_core
            .handle(at(2), NodeExecutionInput::HostReleased, &mut f.port)
            .unwrap();
        let close_epoch = node_execution_core.generation();
        node_execution_core
            .handle(
                at(2),
                NodeExecutionInput::ExecutionCustodyRetired {
                    node_execution: node_execution(),
                    close_epoch,
                },
                &mut f.port,
            )
            .unwrap();
        let retired = f
            .control
            .handle(
                at(2),
                ControlInput::ExecutionRetired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: close_epoch,
                },
                &mut f.port,
            )
            .unwrap();
        assert!(retired.requests.is_empty());
        let late = f
            .control
            .handle(
                at(3),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: header_decision(&finished).1,
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(late.requests[0].result, RequestResult::TimeoutWhileAccepted);
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::TerminalRetained
        );
    }
    #[test]
    fn retained_host_removal_preserves_an_independent_routed_reply_without_restarting_retention() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
        let mut f = ActiveControlFixture::new(200);
        let route = f.request(2, 200, active_header_input(2));
        let first = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: terminal_typed_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(first.requests.len(), 1);
        assert!(matches!(
            first.requests[0].body,
            ControlReplyBody::Domain(_)
        ));
        let retained = f
            .control
            .handle(
                at(0),
                ControlInput::ExecutionRetired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        let due = f
            .control
            .handle(
                at(120),
                ControlInput::NodeExecutionExpired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            due.effects
                .iter()
                .filter(|effect| matches!(
                    effect,
                    ControlEffect::RemoveHost { node_execution: target }
                        if *target == node_execution()
                ))
                .count(),
            1
        );
        // A known original NodeExecution expiry projects Gone immediately for new R,
        // while the independently routed original token keeps its frozen result.
        for (token, input) in [
            (
                3,
                ControlInput::CreateWithoutNodeExecutionAddress {
                    node_execution: node_execution(),
                    task: task(1),
                },
            ),
            (4, active_header_input(9)),
        ] {
            let request = RequestReplyTag {
                token: NonZeroU64::new(token).unwrap(),
                operation: operation(2),
                deadline: at(200),
            };
            let reply = f
                .control
                .handle_request(at(120), request, input, &mut f.port)
                .unwrap();
            assert_eq!(reply.requests.len(), 1);
            assert_eq!(reply.requests[0].request, request);
            assert_eq!(
                reply.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Gone)
            );
            assert!(reply.effects.is_empty());
        }
        // The model reports actual NodeExecution physical removal only after its own
        // route leg exited; a Root backchannel may still be awaiting delivery.
        let gone = f
            .control
            .handle(
                at(120),
                ControlInput::HostRemoved {
                    node_execution: node_execution(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Absent
        );
        let second = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            121,
            1,
            Ok(OperationOutcome::NodeExecutionTerminalReceipt),
        );
        assert_eq!(
            second.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            second.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert!(matches!(
            first.requests[0].body,
            ControlReplyBody::Domain(_)
        ));
        assert!(gone.requests.is_empty());
        assert!(retained.requests.is_empty());
    }
    #[test]
    fn an_expired_new_r_cannot_copy_a_creation_domain_body_or_consume_another_route() {
        use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
        let mut f = ActiveControlFixture::new(100);
        let route = f.request(2, 100, active_header_input(2));
        let first = f
            .control
            .handle(
                at(0),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: terminal_typed_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        let expired = f
            .control
            .handle_request(
                at(2),
                RequestReplyTag {
                    token: NonZeroU64::new(3).unwrap(),
                    operation: operation(2),
                    deadline: at(1),
                },
                active_header_input(3),
                &mut f.port,
            )
            .unwrap();
        assert_eq!(expired.requests.len(), 1);
        assert_eq!(
            expired.requests[0].request.token,
            NonZeroU64::new(3).unwrap()
        );
        assert_eq!(
            expired.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert!(expired.effects.is_empty());
        let original = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            2,
            0,
            Ok(OperationOutcome::NodeExecutionTerminalReceipt),
        );
        assert_eq!(
            original.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            original.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert!(matches!(
            first.requests[0].body,
            ControlReplyBody::Domain(_)
        ));
    }
    #[test]
    fn pending_retained_removal_and_a_routed_deadline_keep_separate_obligations() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = ActiveControlFixture::new(200);
        let route = f.request(2, 121, active_header_input(2));
        let original = routed_header_request(&route).1.request;
        f.control
            .handle(
                at(0),
                ControlInput::ExecutionRetired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        // An unrelated timer wake-up cannot
        // substitute for NodeExecutionCore's explicit expiry notification.
        let tick = f
            .control
            .handle(at(120), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(
            !tick
                .effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
        );
        let due = f
            .control
            .handle(
                at(120),
                ControlInput::NodeExecutionExpired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(
            !due.effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
        );
        let decided = f
            .control
            .handle(
                at(121),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: terminal_typed_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            decided.requests[0].request.token,
            NonZeroU64::new(1).unwrap()
        );
        assert_eq!(
            decided
                .effects
                .iter()
                .filter(|effect| matches!(
                    effect,
                    ControlEffect::RemoveHost { node_execution: target }
                        if *target == node_execution()
                ))
                .count(),
            1
        );
        let timed = f
            .control
            .handle(at(121), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(timed.requests[0].request, original);
        assert_eq!(
            timed.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert!(timed.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::CancelHeaderRoute { request, .. }
                if *request == original
        )));

        assert!(
            f.control
                .next_deadline()
                .is_none_or(|deadline| deadline > at(241)),
            "neither M nor routed timeout creates another NodeExecution deadline"
        );
        let idle = f
            .control
            .handle(at(121), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(idle.effects.is_empty());
        let late = finish_routed_header(
            &mut f.control,
            &mut f.port,
            &route,
            121,
            120,
            Ok(OperationOutcome::NodeExecutionTerminalReceipt),
        );
        assert!(late.requests.is_empty());
    }
    #[test]
    fn a_retained_directory_with_no_waiters_still_waits_for_its_real_materialization_decision() {
        use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
        let mut f = creation_and_routed_request_with_deadlines(1, 1);
        let retained = f
            .control
            .handle(
                at(0),
                ControlInput::ExecutionRetired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        let first_timeout = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        let last_timeout = f
            .control
            .handle(at(1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(first_timeout.requests.len(), 2);
        assert!(last_timeout.requests.is_empty());
        assert!(retained.requests.is_empty());
        assert_eq!(
            first_timeout.requests[0].request.token,
            NonZeroU64::new(1).unwrap()
        );
        assert_eq!(
            first_timeout.requests[1].request.token,
            NonZeroU64::new(2).unwrap()
        );
        for result in &first_timeout.requests {
            assert_eq!(result.result, RequestResult::TimeoutWhileAccepted);
        }
        // An unrelated timer wake-up cannot
        // substitute for NodeExecutionCore's explicit expiry notification.
        let tick = f
            .control
            .handle(at(120), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(
            !tick
                .effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
        );
        let due = f
            .control
            .handle(
                at(120),
                ControlInput::NodeExecutionExpired {
                    decision: None,
                    node_execution: node_execution(),
                    retirement: NonZeroU64::new(2).unwrap(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(
            !due.effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. })),
            "timeout is not a NodeExecution materialization completion"
        );
        for _ in 0..2 {
            let idle = f
                .control
                .handle(at(120), ControlInput::Tick, &mut f.port)
                .unwrap();
            assert!(idle.effects.is_empty());
            assert!(idle.requests.is_empty());
        }
        let decided = f
            .control
            .handle(
                at(121),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: terminal_typed_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(
            decided.requests.is_empty(),
            "both original RPC roles already timed out"
        );
        assert_eq!(decided.effects.iter().filter(|effect| matches!(effect, ControlEffect::RemoveHost { node_execution: original } if *original == node_execution())).count(), 1);
        let idle = f
            .control
            .handle(at(121), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(idle.effects.is_empty());
        let gone = f
            .control
            .handle(
                at(121),
                ControlInput::HostRemoved {
                    node_execution: node_execution(),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(gone.requests.is_empty());
        assert_eq!(
            f.control.route(node_execution()),
            NodeExecutionState::Absent
        );
    }
    #[test]
    fn an_ingress_owner_failure_settles_only_its_original_token_without_business_admission() {
        use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
        let mut control = control();
        let mut port = Port::default();
        control
            .handle(
                at(0),
                ControlInput::FenceCoordinator {
                    coordinator: node_execution().coordinator_process_id(),
                },
                &mut port,
            )
            .unwrap();
        control
            .handle(at(0), ControlInput::Tick, &mut port)
            .unwrap();
        let request = RequestReplyTag {
            token: NonZeroU64::new(1).unwrap(),
            operation: operation(90),
            deadline: at(0),
        };
        port.reject = Some(OperationOutcome::ResourceExhausted);
        let failed = control
            .handle_request(
                at(5),
                request,
                ControlInput::IngressOwnerFailed {
                    request: request.operation,
                },
                &mut port,
            )
            .unwrap();

        assert!(failed.effects.is_empty());
        assert_eq!(failed.requests.len(), 1);
        assert_eq!(failed.requests[0].request, request);
        assert_eq!(
            failed.requests[0].body,
            ControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::OwnerFailed))
        );
        assert!(port.calls.is_empty());
        assert_eq!(control.route(node_execution()), NodeExecutionState::Absent);

        // The failed ingress did not leave an operation shape or directory row.
        // This other unfenced node execution can use the same operation for a genuine
        // independently paid acquisition, rather than joining a phantom failure.
        port.reject = None;
        let other = selector_node_execution(15001, 2);
        let accepted = control
            .handle_request(
                at(5),
                RequestReplyTag {
                    token: NonZeroU64::new(2).unwrap(),
                    operation: request.operation,
                    deadline: at(100),
                },
                ControlInput::CreationHeader {
                    node_execution: other,
                    request: request.operation,
                    semantics: semantics(),
                    payload: PayloadId(1),
                    generation: NonZeroU64::MIN,
                },
                &mut port,
            )
            .unwrap();
        assert!(accepted.requests.is_empty());
        assert_eq!(port.calls.len(), 1);
    }
    #[test]
    fn an_ingress_failure_cannot_consume_an_original_creation_or_independent_routed_result() {
        use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
        for phase in 0..3 {
            let mut f = ActiveControlFixture::new(100);
            let route = f.request(2, 1, active_header_input(2));
            let mut first = if phase == 0 {
                None
            } else {
                Some(
                    f.control
                        .handle(
                            at(0),
                            ControlInput::HeaderDecided {
                                node_execution: node_execution(),
                                decision: terminal_typed_header_decision(),
                            },
                            &mut f.port,
                        )
                        .unwrap(),
                )
            };
            let calls = f.port.calls.len();
            let failed = f
                .control
                .handle_request(
                    at(2),
                    RequestReplyTag {
                        token: NonZeroU64::new(3).unwrap(),
                        operation: operation(2),
                        deadline: at(0),
                    },
                    ControlInput::IngressOwnerFailed {
                        request: operation(2),
                    },
                    &mut f.port,
                )
                .unwrap();

            assert!(failed.effects.is_empty());
            assert_eq!(failed.requests.len(), 1);
            assert_eq!(
                failed.requests[0].request.token,
                NonZeroU64::new(3).unwrap()
            );
            assert_eq!(
                failed.requests[0].body,
                ControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::OwnerFailed))
            );
            assert_eq!(f.port.calls.len(), calls);
            if phase == 0 {
                assert_eq!(
                    f.control.route(node_execution()),
                    NodeExecutionState::Establishing
                );
                first = Some(
                    f.control
                        .handle(
                            at(2),
                            ControlInput::HeaderDecided {
                                node_execution: node_execution(),
                                decision: active_header_decision(),
                            },
                            &mut f.port,
                        )
                        .unwrap(),
                );
            }
            let first = first.unwrap();
            assert_eq!(first.requests.len(), 1);
            assert_eq!(first.requests[0].request.token, NonZeroU64::new(1).unwrap());
            let original_body = first.requests[0].body.clone();
            let routed_result = if phase == 0 {
                Ok(OperationOutcome::Idempotent)
            } else if phase == 1 {
                let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
                    unreachable!()
                };
                Err(novarocks_worker_decisions::node_execution::DomainRefusal { outcome, failure })
            } else {
                Ok(OperationOutcome::NodeExecutionTerminalReceipt)
            };
            let second = finish_routed_header(
                &mut f.control,
                &mut f.port,
                &route,
                2,
                0,
                routed_result.clone(),
            );
            assert_eq!(second.requests.len(), 1);
            assert_eq!(
                second.requests[0].request.token,
                NonZeroU64::new(2).unwrap()
            );
            let expected = match routed_result {
                Ok(outcome) => ControlReplyBody::Verdict(RequestResult::Outcome(outcome)),
                Err(refusal) => ControlReplyBody::Domain(refusal),
            };
            assert_eq!(second.requests[0].body, expected);
            assert_eq!(first.requests[0].body, original_body);
            assert!(
                f.control
                    .handle(at(2), ControlInput::Tick, &mut f.port)
                    .unwrap()
                    .requests
                    .is_empty()
            );
        }
    }
    #[test]
    fn an_ingress_failure_requires_a_valid_unique_rpc_token_and_monotonic_time() {
        use novarocks_worker_decisions::{control::ControlInput, node_execution::CoreError};
        let mut f = ActiveControlFixture::new(100);
        let calls = f.port.calls.len();
        assert_eq!(
            f.control
                .handle(
                    at(0),
                    ControlInput::IngressOwnerFailed {
                        request: operation(2),
                    },
                    &mut f.port
                )
                .unwrap_err(),
            CoreError::WrongIdentity
        );
        for (token, candidate_operation) in [(1, operation(2)), (2, operation(3))] {
            assert_eq!(
                f.control
                    .handle_request(
                        at(0),
                        RequestReplyTag {
                            token: NonZeroU64::new(token).unwrap(),
                            operation: candidate_operation,
                            deadline: at(100),
                        },
                        ControlInput::IngressOwnerFailed {
                            request: operation(2)
                        },
                        &mut f.port
                    )
                    .unwrap_err(),
                CoreError::WrongIdentity
            );
        }
        let failed = f
            .control
            .handle_request(
                at(1),
                RequestReplyTag {
                    token: NonZeroU64::new(2).unwrap(),
                    operation: operation(2),
                    deadline: at(0),
                },
                ControlInput::IngressOwnerFailed {
                    request: operation(2),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            failed.requests[0].request.token,
            NonZeroU64::new(2).unwrap()
        );
        assert_eq!(
            f.control
                .handle_request(
                    at(0),
                    RequestReplyTag {
                        token: NonZeroU64::new(3).unwrap(),
                        operation: operation(2),
                        deadline: at(100),
                    },
                    ControlInput::IngressOwnerFailed {
                        request: operation(2)
                    },
                    &mut f.port
                )
                .unwrap_err(),
            CoreError::TimeRegressed
        );
        assert_eq!(f.port.calls.len(), calls);
        let original = f
            .control
            .handle(
                at(1),
                ControlInput::HeaderDecided {
                    node_execution: node_execution(),
                    decision: active_header_decision(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(original.requests.len(), 1);
        assert_eq!(
            original.requests[0].request.token,
            NonZeroU64::new(1).unwrap()
        );
        assert_eq!(
            original.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
    }
    #[test]
    fn an_rpc_transport_wrapper_cannot_bypass_the_actual_request_envelope() {
        use novarocks_worker_decisions::node_execution::CoreError;
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        let command = || NodeExecutionCommand::Create {
            task: task(1),
            payload: PayloadId(1),
        };
        let refused = core.handle(at(0), NodeExecutionInput::Request(command()), &mut port);
        assert_eq!(refused.unwrap_err(), CoreError::WrongIdentity);
        assert!(port.calls.is_empty());
        assert!(core.task(task(1)).is_none());
        let request = RequestReplyTag {
            token: NonZeroU64::new(71).unwrap(),
            operation: operation(9),
            deadline: at(100),
        };
        let admitted = core
            .handle_request(at(0), request, command(), &mut port)
            .unwrap();
        assert!(admitted.requests.is_empty());
        assert!(port.calls.is_empty());
        let loaded = core
            .handle(
                at(0),
                NodeExecutionInput::Loaded {
                    task: task(1),
                    result: Ok(cost()),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(loaded.requests.len(), 1);
        assert_eq!(loaded.requests[0].request, request);
        assert_eq!(loaded.requests[0].task, Some(task(1)));
        assert!(loaded.requests[0].body.matches(loaded.requests[0].result));
    }
}

mod claim_order {
    use super::*;
    use novarocks_execution_types::{AbortCause, NodeExecutionState};
    use novarocks_worker_decisions::control::{ControlEffect, ControlReplyBody};
    #[test]
    fn release_without_a_claim_does_not_allocate_or_prevent_early_abort() {
        use novarocks_execution_types::OperationOutcome::*;
        let mut directory = control();
        let mut port = Port::default();
        let id = node_execution();
        let release = || ControlInput::Release { node_execution: id };
        let abort = |cause| ControlInput::Abort {
            node_execution: id,
            cause,
        };
        for (i, (input, expected)) in [
            (release(), NodeExecutionNotEstablished),
            (abort(AbortCause::QueryFailed), Accepted),
            (release(), NodeExecutionTerminalReceipt),
            (
                abort(AbortCause::PeerTaskFailed),
                NodeExecutionTerminalReceipt,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let tag = request(1 + i as u64, 10 + i as u8, 140);
            let step = directory
                .handle_request(at(1), tag, input, &mut port)
                .unwrap();
            assert!(step.effects.is_empty() && port.calls.is_empty());
            assert_eq!(step.requests.len(), 1);
            let reply = &step.requests[0];
            assert_eq!(reply.request, tag);
            assert_eq!(reply.result, RequestResult::Outcome(expected));
            if i == 0 {
                assert!(matches!(reply.body, ControlReplyBody::Verdict(_)));
                assert_eq!(directory.route(id), NodeExecutionState::Absent);
                assert_eq!(directory.next_deadline(), None);
            } else {
                let ControlReplyBody::NodeExecution(ack) = &reply.body else {
                    panic!("original early abort")
                };
                assert_eq!(ack.receipt.node_execution(), id);
                assert_eq!(ack.receipt.state(), NodeExecutionState::TerminalRetained);
                assert!(ack.receipt.domains().is_empty());
                assert_eq!(
                    ack.receipt.termination_cause(),
                    Some(AbortCause::QueryFailed)
                );
                assert_eq!(directory.next_deadline(), Some(at(121)));
            }
        }
    }

    #[test]
    fn first_close_survives_reply_loss_before_the_next_request() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        for committed in [false, true] {
            let mut root = control();
            let mut port = Port::default();
            let id = node_execution();
            let failed = catch_unwind(AssertUnwindSafe(|| {
                if committed {
                    let _original = root
                        .handle_request(
                            at(1),
                            request(1, 3, 140),
                            ControlInput::Abort {
                                node_execution: id,
                                cause: AbortCause::QueryFailed,
                            },
                            &mut port,
                        )
                        .unwrap();
                }
                panic!("closing caller failed");
            }));
            assert!(failed.is_err());
            let step = root
                .handle_request(
                    at(2),
                    request(2, 4, 140),
                    ControlInput::Release { node_execution: id },
                    &mut port,
                )
                .unwrap();
            assert!(port.calls.is_empty());
            let reply = &step.requests[0];
            if committed {
                let ControlReplyBody::NodeExecution(ack) = &reply.body else {
                    panic!("missing original abort")
                };
                assert_eq!(
                    ack.receipt.termination_cause(),
                    Some(AbortCause::QueryFailed)
                );
                assert_eq!(ack.receipt.state(), NodeExecutionState::TerminalRetained);
                assert_eq!(root.next_deadline(), Some(at(121)));
            } else {
                assert_eq!(
                    reply.result,
                    RequestResult::Outcome(
                        novarocks_execution_types::OperationOutcome::NodeExecutionNotEstablished
                    )
                );
                assert_eq!(root.route(id), NodeExecutionState::Absent);
            }
        }
    }
    #[test]
    fn early_abort_keeps_one_cause_without_a_host_or_a_second_horizon() {
        let mut root = control();
        let mut port = Port::default();
        for (n, input) in [
            (
                1,
                ControlInput::Abort {
                    node_execution: node_execution(),
                    cause: AbortCause::QueryFailed,
                },
            ),
            (
                3,
                ControlInput::Abort {
                    node_execution: node_execution(),
                    cause: AbortCause::PeerTaskFailed,
                },
            ),
            (120, active_header_input(7)),
        ] {
            // Header fixture uses operation 2. Both Abort senders own independent IDs.
            let tag = request(
                n,
                match n {
                    1 => 3,
                    3 => 4,
                    _ => 2,
                },
                140,
            );
            let receipt = root.handle_request(at(n), tag, input, &mut port).unwrap();
            assert!(receipt.effects.is_empty());
            assert_eq!(receipt.requests.len(), 1);
            assert_eq!(receipt.requests[0].request, tag);
            assert!(matches!(
                &receipt.requests[0].body,
                ControlReplyBody::NodeExecution(ack)
                    if ack.receipt.termination_cause() == Some(AbortCause::QueryFailed)
                        && ack.receipt.state() == NodeExecutionState::TerminalRetained
            ));
            assert_eq!(
                root.route(node_execution()),
                NodeExecutionState::TerminalRetained
            );
            assert_eq!(root.next_deadline(), Some(at(121)));
        }
        assert!(port.calls.is_empty());
        root.handle(at(121), ControlInput::Tick, &mut port).unwrap();
        assert_eq!(root.route(node_execution()), NodeExecutionState::Absent);
    }
    #[test]
    fn a_claim_precedes_abort_and_drain_rejects_the_next_claim() {
        for drain_first in [true, false] {
            let mut root = control();
            let mut port = Port::default();
            if drain_first {
                root.handle(at(0), ControlInput::ProcessDrain, &mut port)
                    .unwrap();
            }
            let first = root
                .handle_request(at(0), request(1, 2, 20), active_header_input(2), &mut port)
                .unwrap();
            if drain_first {
                assert_eq!(
                    first.requests[0].result,
                    RequestResult::Outcome(OperationOutcome::Gone)
                );
                assert!(port.calls.is_empty());
                continue;
            }
            assert!(matches!(
                first.effects.as_slice(),
                [ControlEffect::Materialize { .. }]
            ));
            let tag = request(2, 3, 18);
            let routed = root
                .handle_request(
                    at(1),
                    tag,
                    ControlInput::Abort {
                        node_execution: node_execution(),
                        cause: AbortCause::QueryFailed,
                    },
                    &mut port,
                )
                .unwrap();
            assert!(
                matches!(routed.effects.as_slice(), [ControlEffect::RouteClose { request, .. }] if *request == tag)
            );
            assert!(routed.requests.is_empty());
            assert_eq!(port.calls.len(), 1);
        }
    }
    #[test]
    fn foreign_process_rpc_requests_are_fenced_before_admission_or_context_lookup() {
        use novarocks_cluster_types::WorkerProcessId;
        let mut root = control();
        let mut port = Port::default();
        let p = node_execution();
        let foreign = NodeExecutionRef::new(
            p.query_execution_id(),
            p.coordinator_process_id(),
            WorkerProcessId::try_from_bytes(bytes(3)).unwrap(),
        );
        let mut header = active_header_input(4);
        if let ControlInput::CreationHeader { node_execution, .. } = &mut header {
            *node_execution = foreign;
        }
        for input in [
            header,
            ControlInput::Abort {
                node_execution: foreign,
                cause: AbortCause::QueryFailed,
            },
            ControlInput::CreateWithoutNodeExecutionAddress {
                node_execution: foreign,
                task: task(1),
            },
        ] {
            let reply = root
                .handle_request(at(1), request(1, 2, 30), input, &mut port)
                .unwrap();
            assert_eq!(
                reply.requests[0].result,
                RequestResult::Outcome(OperationOutcome::IdentityMismatch)
            );
            assert!(reply.effects.is_empty());
        }
        assert_eq!(root.route(foreign), NodeExecutionState::Absent);
        assert!(port.calls.is_empty());
    }
}
