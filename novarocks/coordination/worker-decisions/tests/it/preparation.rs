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
use novarocks_execution_types::OperationOutcome;
use novarocks_worker_decisions::{
    creation::{AdmissionNeed, PayloadId, RequestReplyTag},
    participation::{
        ParticipationCommand, ParticipationEffect, ParticipationInput, PhysicalFact, RequestResult,
    },
};

#[test]
fn exact_create_replays_share_one_loader_and_reserve_the_complete_preparation_cost() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    core.apply_fixture(
        at(0),
        rpc(
            operation(2),
            ParticipationCommand::Create {
                task: task(1),
                payload: PayloadId(999),
            },
        ),
        &mut port,
    )
    .unwrap();
    assert!(port.calls.is_empty());
    let effects = loaded(&mut core, &mut port, 1);
    assert!(matches!(
        port.calls[0],
        AdmissionNeed::Preparation { bytes: 14, .. }
    ));
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, ParticipationEffect::EnqueuePreparation { .. }))
            .count(),
        1
    );
    let published = effects
        .iter()
        .position(|e| matches!(e, ParticipationEffect::PublishTask { .. }))
        .unwrap();
    let enqueue = effects
        .iter()
        .position(|effect| matches!(effect, ParticipationEffect::EnqueuePreparation { .. }))
        .unwrap();
    assert!(
        published < enqueue,
        "preparation starts only after the Accepted publication commits"
    );
    let enqueue_step = effects
        .steps
        .iter()
        .position(|step| {
            step.effects
                .iter()
                .any(|effect| matches!(effect, ParticipationEffect::EnqueuePreparation { .. }))
        })
        .unwrap();
    let replies: Vec<_> = effects
        .steps
        .iter()
        .enumerate()
        .flat_map(|(index, step)| step.requests.iter().map(move |reply| (index, reply)))
        .collect();
    assert_eq!(replies.len(), 2);
    assert!(replies.iter().all(|(index, reply)| *index >= enqueue_step
        && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
        && reply.body.matches(reply.result)));
    assert_eq!(
        replies
            .iter()
            .map(|(_, reply)| reply.request.token)
            .collect::<Vec<_>>(),
        vec![
            port.request_token(operation(1)),
            port.request_token(operation(2))
        ]
    );
    assert_eq!(core.tasks().count(), 1);
}

#[test]
fn installed_and_body_exit_do_not_return_the_preparation_position() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle(
        at(0),
        ParticipationInput::Installed { task: task(1) },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::PreparationBodyExited,
        },
        &mut port,
    )
    .unwrap();
    create(&mut core, &mut port, 2);
    let settled = loaded(&mut core, &mut port, 2);
    assert!(settled.requests().any(|reply| reply.request.token
        == port.request_token(operation(2))
        && reply.result == RequestResult::Outcome(OperationOutcome::PreparationBusy)
        && reply.body.matches(reply.result)));
    core.handle(
        at(0),
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::PreparationExited,
        },
        &mut port,
    )
    .unwrap();
    create(&mut core, &mut port, 3);
    let settled = loaded(&mut core, &mut port, 3);
    assert!(settled.requests().any(|reply| reply.request.token
        == port.request_token(operation(3))
        && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
        && reply.body.matches(reply.result)));
}

#[test]
fn expired_creation_replies_release_each_waiter_without_canceling_the_loader() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    core.handle_request(
        at(0),
        RequestReplyTag {
            author: model_request_author(InputId::new(1).unwrap()),
            token: InputId::new(1).unwrap(),
            operation: operation(1),
            deadline: at(1),
        },
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(1),
        },
        &mut port,
    )
    .unwrap();
    core.handle(at(1), ParticipationInput::Tick, &mut port)
        .unwrap();
    for n in 0..13u8 {
        let now = u64::from(n) + 1;
        let op = operation(n + 10);
        let admitted = core
            .handle_request(
                at(now),
                RequestReplyTag {
                    author: model_request_author(InputId::new(u64::from(n) + 2).unwrap()),
                    token: InputId::new(u64::from(n) + 2).unwrap(),
                    operation: op,
                    deadline: at(now + 1),
                },
                ParticipationCommand::Create {
                    task: task(1),
                    payload: PayloadId(99),
                },
                &mut port,
            )
            .unwrap();
        assert!(admitted.requests.is_empty());
        core.handle(at(now + 1), ParticipationInput::Tick, &mut port)
            .unwrap();
        assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
        assert!(!core.task(task(1)).unwrap().loader_exited);
    }
    core.handle_request(
        at(20),
        RequestReplyTag {
            author: model_request_author(InputId::new(100).unwrap()),
            token: InputId::new(100).unwrap(),
            operation: operation(50),
            deadline: at(25),
        },
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(99),
        },
        &mut port,
    )
    .unwrap();
    let loaded = core
        .handle(
            at(20),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(loaded.requests.len(), 1);
    assert_eq!(loaded.requests[0].request.operation, operation(50));
    assert_eq!(
        loaded.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(core.task(task(1)).unwrap().payload, PayloadId(1));
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert_eq!(
        port.calls.len(),
        1,
        "one original loader reaches the original preparation reservation"
    );
}

#[test]
fn simultaneous_create_waiters_share_one_loader_and_receive_each_reply_in_order() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let mut requests = Vec::new();
    let mut loaders = Vec::new();
    for ordinal in 1..=65 {
        let token = InputId::new(ordinal).unwrap();
        let request = RequestReplyTag {
            token,
            author: model_request_author(token),
            operation: operation(1),
            deadline: at(30),
        };
        let step = core
            .handle_request(
                at(0),
                request,
                ParticipationCommand::Create {
                    task: task(1),
                    payload: PayloadId(ordinal),
                },
                &mut port,
            )
            .unwrap();
        assert!(step.requests.is_empty());
        for effect in step.effects {
            if let ParticipationEffect::LoadInput { task, payload, .. } = effect {
                loaders.push((task, payload));
            }
        }
        requests.push(request);
    }
    assert_eq!(loaders, [(task(1), PayloadId(1))]);
    let steps = loaded(&mut core, &mut port, 1);
    assert_eq!(
        steps
            .requests()
            .map(|reply| reply.request)
            .collect::<Vec<_>>(),
        requests
    );
    assert!(steps.requests().all(|reply| {
        reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
            && reply.body.matches(reply.result)
    }));
    assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
    assert_eq!(core.task(task(1)).unwrap().payload, PayloadId(1));
}
