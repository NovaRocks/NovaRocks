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

//! Update order follows accepted installation and the original publication result.

use super::fixtures::*;
use novarocks_attempt::{effect::*, input::*};
use novarocks_execution_types::{
    OperationOutcome, TaskDomainReceipt, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    UpdateTaskReceipt,
};
fn updates(effects: &[AttemptEffect]) -> Vec<OperationIntent> {
    effects
        .iter()
        .filter_map(|e| {
            if let EffectBody::SendBatch { batch } = &e.body {
                Some(batch.items())
            } else {
                None
            }
        })
        .flatten()
        .filter(|op| matches!(op, OperationIntent::UpdateTask { .. }))
        .cloned()
        .collect()
}
#[test]
fn only_the_original_publication_result_applies_the_protocol_batch() {
    let mut run = Run::start();
    let (send, batch) = run.first[1].clone();
    run.confirm(1);
    let identity = run.task(1);
    let reply = worker(
        &batch.items()[0],
        OperationOutcome::Accepted,
        AckPayload::Create(Box::new(novarocks_execution_types::CreateTaskReceipt::new(
            identity,
            TaskStatus::created(identity).with_installed(),
        ))),
    );
    let step = run.turn(AttemptInput::Executor(ExecutorFact::Operation(
        OperationObservation {
            reply_contract_violation: false,
            generation: send,
            reply,
        },
    )));
    let cut = step
        .effects
        .iter()
        .find(|e| matches!(e.body, EffectBody::Publish(Publication::ProtocolBatch(_))))
        .unwrap();
    let before = run.turn(AttemptInput::Executor(ExecutorFact::PublicationApplied {
        effect: send,
        result: Ok(PublicationApplied::ProtocolBatch { published: true }),
    }));
    assert!(
        before.effects.is_empty(),
        "a foreign ACK cannot advance the cut"
    );
    let applied = run.turn(AttemptInput::Executor(ExecutorFact::PublicationApplied {
        effect: cut.id,
        result: Ok(PublicationApplied::ProtocolBatch { published: true }),
    }));
    assert!(matches!(applied.round_result, Some(Ok(()))));
}
#[test]
fn original_edge_open_waits_for_its_own_producer_create_receipt() {
    let mut run = Run::start();
    for n in 0..3 {
        run.confirm(n);
    }
    let root = run.task(0);
    let effects = run.create(0, TaskStatus::created(root).with_installed());
    assert!(updates(&effects).is_empty());
    let middle = run.task(1);
    let effects = run.create(1, TaskStatus::created(middle).with_installed());
    assert!(
        matches!(updates(&effects).as_slice(),[OperationIntent::UpdateTask{identity,domain,..}] if *identity==middle && matches!(domain.as_ref(),TaskDomainIntent::OpenExchangeEdges{..}))
    );
}
#[test]
fn destination_close_reservation_matches_frozen_control_class() {
    let mut run = Run::start();
    for n in 0..3 {
        run.confirm(n);
    }
    let root = run.task(0);
    let middle = run.task(1);
    run.create(1, TaskStatus::created(middle).with_installed());
    let status = TaskStatus::try_new_with_installed(
        root,
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
        true,
    )
    .unwrap();
    let effects = run.create(0, status);
    let list = updates(&effects);
    let [close] = list.as_slice() else {
        panic!("only the exact close should be ready: {effects:?}")
    };
    assert!(close.requires_control_progress());
    let OperationIntent::UpdateTask { domain, .. } = close else {
        unreachable!()
    };
    let TaskDomainIntent::CloseExchangeDestination { destinations } = domain.as_ref() else {
        unreachable!()
    };
    assert_eq!(destinations.len(), 1);
    assert_eq!(destinations[0].1, root);
    let send=effects.iter().find(|e|matches!(&e.body,EffectBody::SendBatch{batch} if batch.items().iter().any(|op|op.operation_id()==close.operation_id()))).unwrap().id;
    let receipt = TaskDomainReceipt::CloseExchangeDestination {
        destinations: destinations.clone(),
    };
    let effects = run.send(
        send,
        worker(
            close,
            OperationOutcome::Accepted,
            AckPayload::Update(UpdateTaskReceipt::new(middle, receipt)),
        ),
    );
    assert!(
        updates(&effects).is_empty(),
        "no consumer remains on this edge"
    );
}

#[test]
fn a_waiting_update_and_a_withdrawal_do_not_block_each_other() {
    use super::operation_settlement::{accepted, branching, observe, sends};
    use novarocks_attempt::AttemptCore;
    for waiting_first in [true, false] {
        let (mut run, streams, send, update) = branching();
        if waiting_first {
            run.send(send, lost(&update));
        }
        let step = run.turn(observe(&run, &streams[1], 1, TaskState::Finished));
        let effects = run.apply(step);
        let (close_send, close) = sends(&effects)
            .find(|(_, op)| {
                op.worker_process_id() == update.worker_process_id()
                    && op.requires_control_progress()
            })
            .unwrap();
        assert_ne!(close.operation_id(), update.operation_id());
        let waiting = if waiting_first {
            run.send(close_send, accepted(close));
            &update
        } else {
            run.send(close_send, lost(close));
            run.send(send, accepted(&update));
            close
        };
        run.now = run.core.next_deadline().unwrap();
        let retry = run.turn(AttemptInput::Timer);
        let batch: Vec<_> = sends(&retry.effects).collect();
        assert_eq!(batch.len(), 1);
        let (next, op) = batch[0];
        assert_eq!(op.operation_id(), waiting.operation_id());
        assert_eq!(
            op.requires_control_progress(),
            waiting.requires_control_progress()
        );
        run.send(next, accepted(op));
    }
}
