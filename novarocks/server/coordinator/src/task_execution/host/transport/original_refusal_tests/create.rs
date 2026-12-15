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

use super::*;
use novarocks_execution_types::{TaskIdentity, TaskOperationId};
use novarocks_query::execution_error::ExecutionFailureInput;

#[tokio::test]
async fn pipelined_create_refusal_settles_original_unknown_before_terminal() {
    let mut start = start();
    let task = start.plan.graph.root;
    let participation = *start.plan.establish_material.keys().next().unwrap();
    let facts = AttemptEstablishFacts::freeze(
        Default::default(),
        [(participation.worker_process_id(), Default::default())],
        Default::default(),
        &QueryCredentialLeases::empty(),
    )
    .unwrap();
    let mut payload = id(500);
    let (quotes, material) =
        AttemptEstablishMaterial::project(&facts, [participation], &mut payload).unwrap();
    start.plan.establish_material = quotes;

    let owner = PortOwner::new(&mut start).await;
    let activation = start.activation.identity;
    let clock = Arc::new(SampleClock::default());
    let mut cut = Cut::new(start, clock.clone(), owner, Arc::new(material));

    let Refusal {
        ticket,
        establish,
        create,
        port,
        expected,
    } = create_refusal(&mut cut, task, participation).await;
    assert_ne!(establish, create);
    let ticket_duration = ticket.valid_for().get();
    assert_eq!(ticket_duration, Duration::from_secs(10));

    cut.assert_original_settlement(
        participation,
        establish,
        novarocks_coordination_types::AttemptIssueSettlement::TransportUnknown,
        ticket,
    );
    let terminal = port;
    assert_eq!(terminal.activation, activation);
    let projected = novarocks_attempt::port_projection::project_attempt_message(
        &terminal,
        &mut |_| panic!("no Host failure reference"),
        &mut |_, _| None,
        &mut |_, _, _| None,
    )
    .unwrap();
    let novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptTerminal(
        novarocks_coordination_types::logical_port::AttemptTerminal::Failed(failure),
    ) = &projected.body
    else {
        panic!("the original Create refusal remains the passive terminal");
    };
    assert_eq!(failure.input(), &expected);
    assert_eq!(
        failure.input().site(),
        ExecutionFailureSite::Operation {
            participation,
            operation_id: create,
            kind: OperationKind::CreateTask,
        }
    );
    assert_eq!(failure.class(), AttemptFailureClass::ContractViolation);
    assert_eq!(
        failure.input().detail().as_str(),
        "original Create process mismatch"
    );
    cut.owner.finish().await;
}

struct Refusal {
    ticket: ParticipationAdmissionTicketReceipt,
    establish: TaskOperationId,
    create: TaskOperationId,
    port: Port,
    expected: ExecutionFailureInput,
}

async fn create_refusal(
    cut: &mut Cut,
    task: TaskIdentity,
    participation: ParticipationRef,
) -> Refusal {
    let begun = cut.actor(AttemptInput::StartProtocol);
    let admitted = cut.advance(begun).await.unwrap();
    let (operation, generation, sent) = cut.send(admitted).await;
    let OperationIntent::AcquireParticipationAdmissionTicket(admission) = operation else {
        panic!("the original admission must precede Establish");
    };
    let started = cut.backend(ExecutorFact::SendStarted {
        effect: sent,
        started_at: cut.clock.instant(),
    });
    assert!(cut.advance(started).await.is_none());
    let ticket = ParticipationAdmissionTicketReceipt::new(
        AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
        participation,
        admission.valid_for(),
    );
    let admission_id = admission.envelope().operation_id();
    let admitted = OperationAcknowledgement::worker_receipt(
        admission_id,
        OperationKind::AcquireParticipationAdmissionTicket,
        OperationOutcome::Accepted,
        AckPayload::AdmissionTicket(ticket),
    )
    .attempt_observation(admission_id, generation, None, None)
    .unwrap();
    let got_ticket = cut.backend(ExecutorFact::Operation(admitted));
    let establish = cut.advance(got_ticket).await.unwrap();
    let (operation, establish_generation, establish_send) = cut.send(establish).await;
    let establish_id = operation.operation_id();
    assert!(
        matches!(operation, OperationIntent::EstablishParticipation { participation: exact, ticket: original, .. }
        if exact == participation && original == ticket.ticket_id())
    );

    let started = cut.backend(ExecutorFact::EstablishRpcStarted {
        effect: establish_send,
        operation: establish_id,
        participation,
        started_at: cut.clock.instant(),
    });
    let create = cut
        .advance(started)
        .await
        .expect("the exact RPC start permits the original pipelined Create");
    let (create, create_generation, create_send) = cut.send(create).await;
    assert!(matches!(create, OperationIntent::CreateTask { identity, .. } if identity == task));
    let create_id = create.operation_id();
    let started = cut.backend(ExecutorFact::SendStarted {
        effect: create_send,
        started_at: cut.clock.instant(),
    });
    assert!(cut.advance(started).await.is_none());

    cut.clock.set_seconds(3);
    let unknown = OperationAcknowledgement::transport_unknown(
        establish_id,
        OperationKind::UpdateParticipation,
    )
    .attempt_observation(establish_id, establish_generation, None, None)
    .unwrap();
    let raw = OperationAcknowledgement::worker_receipt(
        create_id,
        OperationKind::CreateTask,
        OperationOutcome::IdentityMismatch,
        AckPayload::None,
    )
    .with_detail(Some(SafeDetail::truncating(
        "original Create process mismatch",
    )));
    let rejection = raw.worker_header().unwrap();
    let original = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::OperationFailed {
        task: Some(task),
        create_rejected_without_custody: true,
        participation,
        operation_id: create_id,
        kind: OperationKind::CreateTask,
        rejection: rejection.clone(),
    }));
    let expected = crate::task_execution::error::TaskExecutionError::OperationFailed {
        participation,
        operation_id: create_id,
        kind: OperationKind::CreateTask,
        rejection,
    }
    .preparation_input();
    let refused = raw
        .attempt_observation(create_id, create_generation, None, None)
        .unwrap();

    // Both replies belong to the selected original Backend FIFO prefix. The
    // Settle the first Unknown before publishing the refusal.
    let held = cut.backend_before_queued_reply(ExecutorFact::Operation(unknown));
    assert!(held.effect.is_none() && held.round_result.is_none());
    assert_eq!(
        held.selection,
        InputSelection::Only(cut.sources.backend_source)
    );
    let decided = cut.backend(ExecutorFact::Operation(refused));
    let query = cut.advance(decided).await.unwrap();
    assert_eq!(cut.round_failure, Some(original.clone()));
    let port = terminal_port(query);
    Refusal {
        ticket,
        establish: establish_id,
        create: create_id,
        port,
        expected,
    }
}
