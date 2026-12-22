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

use novarocks_attempt::{
    domain_tracker::{TaskDomainIntentTracker, verify_task_domain_receipt},
    effect::TaskDomainIntent,
    start::PayloadRef,
};
use novarocks_execution_types::{
    DomainProgression, PlanNodeId, PlanNodeSplitReceipt, SplitOffer, SplitSequence, SplitWatermark,
    TaskDomainReceipt,
};
use std::num::NonZeroU64;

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

use novarocks_execution_types::DomainConflict;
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

use novarocks_attempt::{
    input::{AckPayload, OperationReply, OperationReplyResult},
    split_delivery::{AcceptedPlanNode, SplitDeliverySettlement, settle},
};
use novarocks_execution_types::{
    AttemptId, OperationKind, OperationOutcome, QueryExecutionId, QueryId, StageId, TaskId,
    TaskIdentity, UpdateTaskReceipt, operation::OperationResult,
};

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
        settle(&reply(wrong)),
        SplitDeliverySettlement::Local(_)
    ));
}

#[test]
fn accepted_split_retains_the_original_watermark_and_seal() {
    for (through, sealed, no_demand) in [(171, true, false), (0, false, true), (171, false, true)] {
        let actual = settle(&reply(receipt(node(7), through, sealed, no_demand)));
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
