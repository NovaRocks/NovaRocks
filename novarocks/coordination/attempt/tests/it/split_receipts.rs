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

use super::{
    fixtures::{Run, id, lost, start, worker},
    operation_settlement::{accepted, sends, stop},
};
use novarocks_attempt::{
    domain_tracker::{TaskDomainIntentTracker, verify_task_domain_receipt},
    effect::TaskDomainIntent,
    start::PayloadRef,
};
use novarocks_attempt::{
    effect::{AttemptEffect, EffectBody, OperationIntent},
    input::{
        AttemptInput, ExecutorFact, LocalDispatchResult, ObservationBatch, ObservationEvent,
        ObservationFact, ObservationOpening, ReceivedObservation,
    },
    observation::SubscriptionRequest,
    operation::IngressRejection,
};
use novarocks_attempt::{
    input::{AckPayload, OperationReply, OperationReplyResult},
    split_delivery::{
        AcceptedPlanNode, SplitDeliverySettlement, SplitOutcome, SplitSubmission, settle,
    },
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptConvergenceMode, LogicalToAttempt, LogicalToAttemptBody,
    QueryFailureReason,
};
use novarocks_execution_types::DomainConflict;
use novarocks_execution_types::{
    AttemptId, OperationKind, OperationOutcome, QueryExecutionId, QueryId, StageId, TaskId,
    TaskIdentity, UpdateTaskReceipt, operation::OperationResult,
};
use novarocks_execution_types::{
    DomainProgression, PlanNodeId, PlanNodeSplitReceipt, SplitOffer, SplitSequence, SplitWatermark,
    TaskDomainReceipt, failure::FailureProjection,
};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, SafeDetail, SplitProgress, TaskFailure,
    TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion, TerminationDetail,
};
use std::num::NonZeroU64;
use std::{sync::Arc, time::Duration};

fn split(node: PlanNodeId, offer: SplitOffer) -> TaskDomainIntent {
    TaskDomainIntent::SplitAssignment {
        node,
        offer,
        payload: PayloadRef(NonZeroU64::MIN),
        queued_bytes: 1,
    }
}
fn receipt(node: PlanNodeId, through: u64, sealed: bool, no_demand: bool) -> TaskDomainReceipt {
    let mut mark = SplitWatermark::empty();
    if through > 0 {
        mark = mark.apply_batch(SplitSequence::new(through).unwrap(), false);
    }
    if sealed {
        mark = mark.apply_no_more();
    }
    TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(node, mark, no_demand))
}

#[test]
fn receipt_must_cover_the_exact_sent_split_intent() {
    let scan = PlanNodeId::new(4).unwrap();
    let other = PlanNodeId::new(7).unwrap();
    let mut tracker = TaskDomainIntentTracker::new([scan], []);
    let batch = split(scan, SplitOffer::from_sequences(1..=2, true).unwrap());
    assert_eq!(tracker.record(&batch), DomainProgression::Apply);
    let expected = tracker.receipt_expectation(&batch);
    for (node, through, sealed, stop, allowed) in [
        (scan, 2, true, false, true),
        (scan, 2, false, false, false),
        (scan, 1, false, false, false),
        (scan, 1, true, false, false),
        (scan, 3, true, false, false),
        (other, 2, true, false, false),
        (scan, 2, true, true, false),
        (scan, 2, false, true, true),
        (scan, 0, false, true, true),
        (scan, 1, false, true, false),
        (scan, 0, true, true, false),
        (scan, 3, false, true, false),
    ] {
        let answer = receipt(node, through, sealed, stop);
        assert_eq!(
            verify_task_domain_receipt(&batch, &expected, &answer).is_ok(),
            allowed,
            "{answer:?}"
        );
    }
}

#[test]
fn seal_receipt_cannot_discard_the_previously_issued_watermark() {
    let scan = PlanNodeId::new(4).unwrap();
    let mut tracker = TaskDomainIntentTracker::new([scan], []);
    let batch = split(scan, SplitOffer::from_sequences(1..=3, false).unwrap());
    assert_eq!(tracker.record(&batch), DomainProgression::Apply);
    let seal = split(scan, SplitOffer::Seal);
    assert_eq!(tracker.record(&seal), DomainProgression::Apply);
    let expected = tracker.receipt_expectation(&seal);
    for (through, sealed, stop, allowed) in [
        (3, true, false, true),
        (0, true, false, false),
        (4, true, false, false),
        (3, false, false, false),
        (3, false, true, true),
        (2, false, true, false),
        (3, true, true, false),
    ] {
        let answer = receipt(scan, through, sealed, stop);
        assert_eq!(
            verify_task_domain_receipt(&seal, &expected, &answer).is_ok(),
            allowed,
            "{answer:?}"
        );
    }
}

fn node(value: i32) -> PlanNodeId {
    PlanNodeId::new(value).expect("valid node")
}

fn sequence(value: u64) -> SplitSequence {
    SplitSequence::new(value).expect("valid sequence")
}

#[test]
fn split_watermarks_reject_gaps_and_content_after_seal() {
    let scan = node(7);
    let mut tracker = TaskDomainIntentTracker::new([scan], []);
    let gap = TaskDomainIntent::SplitAssignment {
        node: scan,
        offer: SplitOffer::batch(sequence(2), sequence(2), false).expect("range"),
        payload: PayloadRef(NonZeroU64::MIN),
        queued_bytes: 1,
    };
    assert_eq!(
        tracker.record(&gap),
        DomainProgression::Conflict(DomainConflict::Gap)
    );
    let seal = TaskDomainIntent::SplitAssignment {
        node: scan,
        offer: SplitOffer::Seal,
        payload: PayloadRef(NonZeroU64::new(2).unwrap()),
        queued_bytes: 1,
    };
    assert_eq!(tracker.record(&seal), DomainProgression::Apply);
    assert_eq!(tracker.record(&seal), DomainProgression::Idempotent);
    assert!(tracker.split_watermark(scan).no_more_splits());
}

fn reply(body: TaskDomainReceipt) -> OperationReply {
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(51, 52), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::WorkerProcessId::try_from_bytes([
            0, 0, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
    );
    OperationReply {
        operation_id: novarocks_attempt::ids::OperationIds::new(
            novarocks_attempt::ids::IdSeed::new(1, 100),
        )
        .issue(),
        kind: OperationKind::UpdateTask,
        result: OperationReplyResult::Worker(OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(AckPayload::Update(UpdateTaskReceipt::new(task, body))),
        }),
    }
}

#[test]
fn an_applied_update_without_a_split_receipt_cannot_resume_the_producer() {
    let wrong = TaskDomainReceipt::OpenExchangeEdges {
        opened: vec![novarocks_execution_types::ExchangeEdgeId::new(1).unwrap()],
    };
    assert!(matches!(
        settle(&reply(wrong)).unwrap(),
        SplitDeliverySettlement::Local(_)
    ));
}

#[test]
fn accepted_split_retains_the_original_watermark_and_seal() {
    for (through, sealed, no_demand) in [(171, true, false), (0, false, true), (171, false, true)] {
        let actual = settle(&reply(receipt(node(7), through, sealed, no_demand))).unwrap();
        assert_eq!(
            actual,
            SplitDeliverySettlement::Accepted(AcceptedPlanNode {
                plan_node_id: 7,
                accepted_through_sequence: through,
                no_more_splits: sealed,
                no_demand
            })
        );
    }
}

fn queue(closed: bool) -> Arc<[SplitProgress]> {
    Arc::from([SplitProgress {
        plan_node_id: node(7),
        received_through: None,
        dequeued_through: None,
        queued_items: 0,
        queued_bytes: 0,
        window_bytes: 64 << 20,
        closed,
    }])
}
/// Every Task is installed, and these ones read a scan.
fn installed(scanning: &[usize]) -> (Run, [SubscriptionRequest; 3]) {
    let mut input = start();
    let graph = &mut input.plan.graph;
    graph
        .edges
        .get_mut(&ExchangeEdgeId::new(2).unwrap())
        .unwrap()
        .delivery = ExchangeDeliveryRequirement::DemandDriven;
    for task in scanning {
        let id = TaskId::new(*task as u32 + 1).unwrap();
        graph.tasks.get_mut(&id).unwrap().split_plan_nodes = Box::new([node(7)]);
    }
    let mut run = Run::from_start(input);
    let streams = std::array::from_fn(|i| {
        run.confirm(i)
            .into_iter()
            .find_map(|e| match e.body {
                EffectBody::OpenSubscription(s) => Some(*s),
                _ => None,
            })
            .unwrap()
    });
    for i in 0..3 {
        let mut status = TaskStatus::created(run.task(i)).with_installed();
        if scanning.contains(&i) {
            status = status.with_split_progress(queue(false));
        }
        for (send, item) in sends(&run.create(i, status)) {
            run.send(send, accepted(item));
        }
    }
    (run, streams)
}

fn submit(run: &mut Run, submission: SplitSubmission) -> Vec<AttemptEffect> {
    let step = run.turn(AttemptInput::Executor(ExecutorFact::SplitSubmitted(
        submission,
    )));
    run.apply(step)
}

// The original split source remains live until this delivery has one final answer.
fn dispatched_split() -> (
    Run,
    [SubscriptionRequest; 3],
    AttemptActionId,
    OperationIntent,
) {
    let (mut run, streams) = installed(&[2]);
    let sealed = seal(run.task(2));
    let effects = submit(&mut run, sealed);
    let (send, update) = sends(&effects)
        .next()
        .unwrap_or_else(|| panic!("{effects:?}"));
    (run, streams, send, update.clone())
}

fn seal(task: TaskIdentity) -> SplitSubmission {
    SplitSubmission {
        task,
        node: node(7),
        offer: SplitOffer::Seal,
        payload: PayloadRef(id(201)),
        queued_bytes: 1,
    }
}

/// Takes every verdict decided since the last call.
fn results(run: &mut Run) -> Vec<SplitDeliverySettlement> {
    let target = run.task(2);
    std::iter::from_fn(|| run.core.next_split_outcome())
        .map(
            |SplitOutcome {
                 task,
                 payload,
                 settlement,
             }| {
                assert_eq!((task, payload), (target, PayloadRef(id(201))));
                settlement
            },
        )
        .collect()
}
#[derive(Clone, Copy, Debug)]
enum Answer {
    Unknown,
    Busy,
    Terminal,
    Rejected,
    Accepted,
}
fn answer(op: &OperationIntent, which: Answer) -> OperationReply {
    match which {
        Answer::Unknown => lost(op),
        Answer::Busy => {
            let mut busy = lost(op);
            let OperationReplyResult::Local { result, .. } = &mut busy.result else {
                unreachable!()
            };
            *result = LocalDispatchResult::IngressRejected(IngressRejection::DataJobsFull);
            busy
        }
        Answer::Terminal => worker(op, OperationOutcome::TerminalRejected, AckPayload::None),
        Answer::Rejected => worker(op, OperationOutcome::DomainConflict, AckPayload::None),
        Answer::Accepted => {
            let OperationIntent::UpdateTask { identity, .. } = op else {
                unreachable!()
            };
            worker(
                op,
                OperationOutcome::Accepted,
                AckPayload::Update(UpdateTaskReceipt::new(
                    *identity,
                    receipt(node(7), 0, true, false),
                )),
            )
        }
    }
}
#[test]
fn stopping_settles_a_waiting_split_without_another_send() {
    for kind in [Answer::Unknown, Answer::Busy, Answer::Terminal] {
        let (mut run, _, send, op) = dispatched_split();
        run.send(send, answer(&op, kind));
        assert!(results(&mut run).is_empty());
        let step = stop(&mut run);
        let effects = run.apply(step);
        assert!(
            matches!(
                results(&mut run).as_slice(),
                [SplitDeliverySettlement::Local(_)]
            ),
            "{kind:?} {effects:?}"
        );
        assert!(sends(&effects).all(|(_, item)| item.operation_id() != op.operation_id()));
        let step = run.turn(AttemptInput::Port(LogicalToAttempt {
            activation: run.activation,
            body: LogicalToAttemptBody::BeginConvergence {
                mode: AttemptConvergenceMode::Cleanup,
                remote_deadline: run.now.saturating_add(Duration::from_secs(1)),
                computation_ready: None,
                retain_diagnostics: false,
            },
        }));
        assert!(
            step.effects
                .iter()
                .any(|e| matches!(e.body, EffectBody::PrepareLocalConvergence)),
            "{step:?}"
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum End {
    Finished,
    Withdrawn,
    Failed,
    Stop,
}
fn end_delivery(run: &mut Run, streams: &[SubscriptionRequest; 3], end: End) -> Vec<AttemptEffect> {
    if matches!(end, End::Stop) {
        let step = stop(run);
        return run.apply(step);
    }
    let (i, state) = match end {
        End::Withdrawn => (1, TaskState::Finished),
        End::Finished => (2, TaskState::Finished),
        End::Failed => (2, TaskState::Failed),
        End::Stop => unreachable!(),
    };
    let stream = &streams[i];
    let mut status = TaskStatus::try_new_with_installed(
        run.task(i),
        TaskStatusVersion::new(4).unwrap(),
        state,
        (state == TaskState::Failed).then(|| {
            TerminationDetail::Failed(TaskFailure::new(
                QueryFailureReason::PreparationFailed.failure_fact(),
                SafeDetail::truncating("failed source"),
            ))
        }),
        TaskOutputFacts::new(state == TaskState::Finished),
        true,
    )
    .unwrap();
    if i == 2 {
        status = status.with_split_progress(queue(true));
    }
    let step = run.turn(AttemptInput::Executor(ExecutorFact::Observations(
        ObservationBatch::new(vec![ReceivedObservation {
            node_execution: stream.node_execution,
            generation: stream.generation,
            received_at: run.now,
            opening: ObservationOpening {
                started_at: run.now,
                opened_at: Some(run.now),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact: ObservationFact::Status(status),
            },
        }])
        .unwrap(),
    )));
    run.apply(step)
}

#[test]
fn an_in_flight_split_settles_once_after_the_stop() {
    use SplitDeliverySettlement as Settlement;
    for end in [End::Finished, End::Withdrawn, End::Failed, End::Stop] {
        for kind in [
            Answer::Unknown,
            Answer::Busy,
            Answer::Terminal,
            Answer::Accepted,
            Answer::Rejected,
        ] {
            for answer_first in [true, false] {
                if answer_first && !matches!(kind, Answer::Terminal) {
                    continue;
                }
                let (mut run, streams, send, op) = dispatched_split();
                let (first, second) = if answer_first {
                    run.send(send, answer(&op, kind));
                    let first = results(&mut run);
                    end_delivery(&mut run, &streams, end);
                    (first, results(&mut run))
                } else {
                    end_delivery(&mut run, &streams, end);
                    let first = results(&mut run);
                    run.send(send, answer(&op, kind));
                    (first, results(&mut run))
                };
                assert!(first.is_empty(), "{end:?} {kind:?} {first:?}");
                let [outcome] = second.as_slice() else {
                    panic!("{end:?} {kind:?} {second:?}")
                };
                match kind {
                    Answer::Accepted => assert!(
                        matches!(outcome,Settlement::Accepted(node) if node.plan_node_id==7 && node.no_more_splits)
                    ),
                    Answer::Rejected => assert!(
                        matches!(outcome,Settlement::Rejected{reason,..} if reason=="DomainConflict")
                    ),
                    _ if matches!(end, End::Failed | End::Stop) => assert!(
                        matches!(outcome, Settlement::Local(_)),
                        "{end:?} {kind:?} {outcome:?}"
                    ),
                    _ => assert!(
                        matches!(outcome, Settlement::DestinationFinished(_)),
                        "{end:?} {kind:?} {outcome:?}"
                    ),
                }
                run.turn(AttemptInput::Timer);
                assert!(results(&mut run).is_empty());
            }
        }
    }
}

#[test]
fn each_task_settles_its_own_split_whichever_answers_first() {
    let (mut run, _) = installed(&[1, 2]);
    let mut sent = Vec::new();
    for (task, payload) in [(1, 201), (2, 202)] {
        let submission = SplitSubmission {
            payload: PayloadRef(id(payload)),
            ..seal(run.task(task))
        };
        // A Task with an update in flight does not hold the other one back.
        let effects = submit(&mut run, submission);
        let (send, update) = sends(&effects).next().unwrap();
        sent.push((run.task(task), submission.payload, send, update.clone()));
        assert!(run.core.next_split_outcome().is_none());
    }
    for (task, payload, send, update) in sent.into_iter().rev() {
        run.send(send, answer(&update, Answer::Accepted));
        let settled = run.core.next_split_outcome().unwrap();
        assert_eq!((settled.task, settled.payload), (task, payload));
        assert!(matches!(
            settled.settlement,
            SplitDeliverySettlement::Accepted(node) if node.no_more_splits
        ));
        assert!(run.core.next_split_outcome().is_none());
    }
}
