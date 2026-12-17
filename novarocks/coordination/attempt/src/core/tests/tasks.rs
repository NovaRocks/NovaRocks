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

//! First sends retain the exact task and header identities and both wire bounds.

use super::*;
#[test]
fn dispatch_continuation_preserves_original_effects_and_settlement_order() {
    let (core, step) = boot(start());
    let mut headers = BTreeSet::new();
    let mut sent = BTreeSet::new();
    for effect in step.effects {
        match effect.body {
            EffectBody::Port(message) => {
                if let Output::HeaderDispatch {
                    send,
                    settlement: Settlement::TransportOwned,
                    ..
                } = message.body
                {
                    assert!(headers.insert(send));
                }
            }
            EffectBody::SendBatch { batch } => {
                assert!(headers.remove(&effect.id));
                assert_eq!(batch.items().len(), 1);
                assert_eq!(batch.header().unwrap().kind(), Kind::CreationHeader);
                assert!(sent.insert(batch.backend));
                assert_eq!(batch.deadline, core.now.saturating_add(core.budget));
            }
            _ => {}
        }
    }
    assert_eq!(sent.len(), 3);
    assert!(headers.is_empty());
}
#[test]
fn first_batch_may_be_header_only_but_every_individual_operation_must_fit() {
    for reply in [false, true] {
        let mut input = start();
        if reply {
            input.plan.transport.ordinary_response_max_bytes = 256;
        } else {
            input.plan.transport.ordinary_request_max_bytes = 261;
        }
        let mut valid = start();
        valid.plan = input.plan.clone();
        let (_, step) = boot(valid);
        assert_eq!(batches(&step).count(), 3);
        assert!(
            batches(&step).all(|(_, batch)| batch.items().is_empty() && batch.header().is_some())
        );
        if reply {
            input.plan.transport.ordinary_response_max_bytes -= 1;
        } else {
            input.plan.transport.ordinary_request_max_bytes -= 1;
        }
        assert!(Core::new(input).is_err());
    }
}

#[test]
fn frozen_tail_preserves_suffix_verdict_and_first_error_before_qa_settlement() {
    use crate::operation::OperationDispatchResult;
    use novarocks_execution_types::{CreateTaskReceipt, TaskStatus};
    let (mut core, step) = boot(start());
    let (send, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let item = &batch.items()[0];
    let OperationIntent::CreateTask { identity: task, .. } = *item else {
        unreachable!()
    };
    let p = core
        .execution
        .graph()
        .participation_on_backend(batch.backend)
        .unwrap();
    let mut source = claim(core.sources.backend_source);
    source.backend_cut = Some(AttemptSourceCut {
        source: source.source,
        tail: Some(AttemptInputId(id(2))),
    });
    let result = core
        .handle(
            core.now,
            source,
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                generation: send,
                reply_contract_violation: true,
                reply: confirmed(header),
            })),
        )
        .unwrap();
    assert_eq!(result.selection, InputSelection::Only(source.source));
    assert!(core.execution.owner(p).unwrap().acknowledged());
    assert_eq!(batches(&result).count(), 0);
    source.input = AttemptInputId(id(2));
    let reply = worker(
        item,
        OperationOutcome::Accepted,
        AckPayload::Create(Box::new(CreateTaskReceipt::new(
            task,
            vec![],
            TaskStatus::created(task),
        ))),
    );
    let result = core
        .handle(
            core.now,
            source,
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                generation: send,
                reply_contract_violation: false,
                reply,
            })),
        )
        .unwrap();
    assert!(
        core.execution
            .task(task.task_id())
            .unwrap()
            .create_ownership_proven()
    );
    assert_eq!(batches(&result).count(), 0);
    let Some(Err(AttemptFailure::TaskProtocol(failure))) = result.round_result else {
        panic!("missing contract failure")
    };
    assert!(matches!(
        *failure,
        Error::DispatchRejected {
            kind: Kind::CreationHeader,
            result: OperationDispatchResult::ApplyReplyContractViolation
        }
    ));
}
#[test]
fn missing_item_records_unknown_and_does_not_issue_any_later_create() {
    let mut input = start();
    input.plan.transport.ordinary_response_max_bytes = 256;
    let (mut core, step) = boot(input);
    let (send, batch) = batches(&step).next().unwrap();
    let p = core
        .execution
        .graph()
        .participation_on_backend(batch.backend)
        .unwrap();
    let result = core
        .handle(
            core.now,
            claim(core.sources.backend_source),
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                generation: send,
                reply_contract_violation: true,
                reply: confirmed(batch.header().unwrap()),
            })),
        )
        .unwrap();
    assert!(core.execution.owner(p).unwrap().acknowledged());
    assert!(result.stop_producing);
    assert_eq!(batches(&result).count(), 0);
    assert!(result.round_result.unwrap().is_err());
}

#[test]
fn current_unsent_retracts_a_contributor_only_without_prior_unknown() {
    for unknown in [false, true] {
        let (mut core, initial) = boot(start());
        let (send, batch) = batches(&initial).next().unwrap();
        let item = &batch.items()[0];
        let OperationIntent::CreateTask { identity: task, .. } = *item else {
            unreachable!()
        };
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        let send = if unknown {
            submit(&mut core, send, lost(item));
            let due = core.next_deadline().unwrap();
            let step = core
                .handle(due, claim(core.sources.actor), AttemptInput::Timer)
                .unwrap();
            let (retry, b) = batches(&step).next().unwrap();
            assert_eq!(b.items()[0].operation_id(), item.operation_id());
            retry
        } else {
            send
        };
        core.stop_business(true).unwrap();
        core.counters().unwrap();
        assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::Expected(tasks))) if tasks.contains(&task))));
        core.receive(send, item.operation_id(), None).unwrap();
        assert_eq!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::NotTaken(id))) if *id==task)),!unknown);
    }
}
