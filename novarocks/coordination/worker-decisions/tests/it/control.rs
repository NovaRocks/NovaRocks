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
use novarocks_control_runtime_core::identity::InputId;
use novarocks_execution_types::{
    AcquireParticipationAdmissionTicket, AdmissionTicketId, AttemptId, LeaseValidFor,
    OperationOutcome, ParticipationRef, QueryExecutionId, QueryId,
};
use novarocks_worker_decisions::{
    control::{ControlInput, ControlReplyBody},
    creation::RequestReplyTag,
    participation::RequestResult,
};
use std::time::Duration;

fn request(ordinal: u64, operation_number: u8, deadline: u64) -> RequestReplyTag {
    let token = InputId::new(ordinal).unwrap();
    RequestReplyTag {
        author: model_request_author(token),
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
        let ticket = grant(&mut root, &mut port);
        let original = request(1, 2, 100);
        let first = root
            .handle_request(
                at(0),
                original,
                active_establish_input(ticket, 1),
                &mut port,
            )
            .unwrap();
        assert!(first.requests.is_empty());
        let (participation, decision) = active_decision_from_original_materialization(&first);
        let finish = || ControlInput::EstablishmentDecided {
            participation,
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
                .handle_request(
                    at(0),
                    tag,
                    active_establish_input(ticket, ordinal),
                    &mut port,
                )
                .unwrap();
            assert_eq!(routed_establish_request(&step).1.request, tag);
            pending.push((tag, step));
        }
        for (tag, step) in pending.into_iter().rev() {
            let reply = finish_routed_establish(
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
        let ticket = grant(&mut root, &mut port);
        let original = request(2, 2, 100);
        let first = root
            .handle_request(
                at(0),
                original,
                active_establish_input(ticket, 1),
                &mut port,
            )
            .unwrap();
        assert!(first.requests.is_empty());
        let second = request(3, 2, 20);
        let routed = root
            .handle_request(at(2), second, active_establish_input(ticket, 1), &mut port)
            .unwrap();
        assert_eq!(routed_establish_request(&routed).1.request, second);

        let next = request(4, if acquire { 8 } else { 2 }, 20);
        let another_ticket = AdmissionTicketId::try_from_bytes(bytes(8)).unwrap();
        let input = if acquire {
            let another = ParticipationRef::new(
                QueryExecutionId::new(QueryId::new(7002, 8002), AttemptId::new(1).unwrap())
                    .unwrap(),
                participation().coordinator_process_id(),
                participation().worker_process_id(),
            );
            ControlInput::Acquire {
                request: AcquireParticipationAdmissionTicket::new(
                    next.operation,
                    another,
                    LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
                    root.admission().capability(),
                ),
                ticket: another_ticket,
            }
        } else {
            active_establish_input(ticket, 1)
        };
        let step = root.handle_request(at(3), next, input, &mut port).unwrap();
        if acquire {
            assert_eq!(step.requests.len(), 1);
            assert_eq!(step.requests[0].request, next);
            assert!(matches!(
                &step.requests[0].body,
                ControlReplyBody::Admission(Ok(receipt)) if receipt.ticket_id() == another_ticket
            ));
        } else {
            assert_eq!(routed_establish_request(&step).1.request, next);
            let reply = finish_routed_establish(
                &mut root,
                &mut port,
                &step,
                3,
                3,
                Ok(OperationOutcome::Idempotent),
            );
            assert_eq!(reply.requests[0].request, next);
        }
        let reply = finish_routed_establish(
            &mut root,
            &mut port,
            &routed,
            4,
            2,
            Ok(OperationOutcome::Idempotent),
        );
        assert_eq!(reply.requests[0].request, second);
        assert_eq!(port.calls.len(), 1);
    }
}

#[test]
fn local_work_failure_requests_one_abort_even_before_a_task_exists() {
    use novarocks_execution_types::{AbortCause, ParticipationState};
    use novarocks_worker_decisions::participation::{ParticipationEffect, ParticipationInput};
    for active in [false, true] {
        let mut owner = core();
        let mut port = Port::default();
        if active {
            activate(&mut owner, &mut port);
        }
        let first = owner
            .handle(at(0), ParticipationInput::HostWorkFailed, &mut port)
            .unwrap();
        assert_eq!(owner.state(), ParticipationState::Aborting);
        assert!(first.effects.iter().any(|effect| matches!(effect,
            ParticipationEffect::CloseExternalAdmission { close, .. }
                if close.abort_cause() == Some(AbortCause::QueryFailed))));
        let again = owner
            .handle(at(0), ParticipationInput::HostWorkFailed, &mut port)
            .unwrap();
        assert!(
            !again
                .effects
                .iter()
                .any(|effect| matches!(effect, ParticipationEffect::CloseExternalAdmission { .. }))
        );
    }
}
