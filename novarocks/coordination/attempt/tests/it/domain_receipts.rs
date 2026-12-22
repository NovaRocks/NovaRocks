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
};
use novarocks_execution_types::{DomainProgression, ExchangeEdgeId, TaskDomainReceipt};

#[test]
fn opening_an_overlapping_set_acknowledges_the_exact_request() {
    let [a, b, c] = [1, 2, 3].map(|id| ExchangeEdgeId::new(id).unwrap());
    let mut tracker = TaskDomainIntentTracker::new([], [a, b, c]);
    assert_eq!(
        tracker.record(&TaskDomainIntent::OpenExchangeEdges { edges: vec![a, c] }),
        DomainProgression::Apply
    );
    let offer = TaskDomainIntent::OpenExchangeEdges { edges: vec![a, b] };
    assert_eq!(tracker.record(&offer), DomainProgression::Apply);
    let expected = tracker.receipt_expectation(&offer);
    for (edges, allowed) in [
        (vec![a, b], true),
        (vec![b, a], true),
        (vec![], false),
        (vec![b], false),
        (vec![a, c], false),
        (vec![a, b, c], false),
        (vec![a, b, b], false),
    ] {
        let answer = TaskDomainReceipt::OpenExchangeEdges { opened: edges };
        assert_eq!(
            verify_task_domain_receipt(&offer, &expected, &answer).is_ok(),
            allowed,
            "{answer:?}"
        );
    }
}

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    AttemptId, ContentFingerprint, DomainConflict, DomainVersion, QueryExecutionId, QueryId,
    StageId, TaskId, TaskIdentity,
};
fn edge(value: u32) -> ExchangeEdgeId {
    ExchangeEdgeId::new(value).expect("valid edge")
}

fn version(value: u64) -> DomainVersion {
    DomainVersion::new(value).expect("valid version")
}

fn destination(task: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(4, 5), AttemptId::new(1).expect("attempt"))
            .expect("query"),
        StageId::new(2).expect("stage"),
        TaskId::new(task).expect("task"),
        backend(task as u8),
    )
}

#[test]
fn destination_close_uses_exact_members_and_worker_receipt_set() {
    let target = destination(1);
    let sibling = destination(2);
    let first = (edge(1), target);
    let other = (edge(1), sibling);
    let mut tracker =
        TaskDomainIntentTracker::new([], [edge(1)]).with_exchange_destinations([first, other]);
    let close = |destinations| TaskDomainIntent::CloseExchangeDestination { destinations };
    assert_eq!(
        tracker.record(&close(vec![first, (edge(2), target)])),
        DomainProgression::Conflict(DomainConflict::UnknownMember)
    );
    assert_eq!(
        tracker.record(&close(vec![first])),
        DomainProgression::Apply
    );
    let offer = close(vec![first, other]);
    assert_eq!(tracker.record(&offer), DomainProgression::Apply);
    assert_eq!(tracker.record(&offer), DomainProgression::Idempotent);
    let expected = tracker.receipt_expectation(&offer);
    for (destinations, ok) in [
        (vec![first, other], true),
        (vec![other, first], true),
        (vec![other], false),
        (vec![first, first], false),
        (vec![first, (edge(2), sibling)], false),
    ] {
        let ack = TaskDomainReceipt::CloseExchangeDestination { destinations };
        assert_eq!(
            verify_task_domain_receipt(&offer, &expected, &ack).is_ok(),
            ok
        );
    }
}
fn payload(byte: u8) -> novarocks_attempt::effect::FrozenContentRef {
    novarocks_attempt::effect::FrozenContentRef {
        resource: novarocks_attempt::start::PayloadRef(
            std::num::NonZeroU64::new(u64::from(byte) + 1).unwrap(),
        ),
        fingerprint: ContentFingerprint::from_bytes([byte; 16]),
        queued_bytes: 1,
    }
}

fn backend(value: u8) -> WorkerProcessId {
    WorkerProcessId::try_from_bytes([0, 0, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, value])
        .unwrap()
}

#[test]
fn scalar_same_token_requires_the_same_content() {
    let mut tracker = TaskDomainIntentTracker::new([], []);
    let first = TaskDomainIntent::TaskDynamicFilter {
        version: version(1),
        payload: payload(1),
    };
    let changed = TaskDomainIntent::TaskDynamicFilter {
        version: version(1),
        payload: payload(2),
    };
    assert_eq!(tracker.record(&first), DomainProgression::Apply);
    assert_eq!(tracker.record(&first), DomainProgression::Idempotent);
    assert_eq!(
        tracker.record(&changed),
        DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
    );
}

#[test]
fn edge_membership_is_frozen() {
    let mut tracker = TaskDomainIntentTracker::new([], [edge(1), edge(2), edge(3)]);
    let open = |edges| TaskDomainIntent::OpenExchangeEdges { edges };
    assert_eq!(
        tracker.record(&open(vec![edge(9)])),
        DomainProgression::Conflict(DomainConflict::UnknownMember)
    );
    let pair = open(vec![edge(1), edge(2)]);
    assert_eq!(tracker.record(&pair), DomainProgression::Apply);
    assert_eq!(tracker.record(&pair), DomainProgression::Idempotent);
    assert_eq!(
        tracker.record(&open(vec![edge(3)])),
        DomainProgression::Apply
    );
    let ack = TaskDomainReceipt::OpenExchangeEdges {
        opened: vec![edge(2), edge(3)],
    };
    assert!(verify_task_domain_receipt(&pair, &tracker.receipt_expectation(&pair), &ack).is_err());
}

#[test]
fn filter_receipt_cannot_advance_a_rejected_version() {
    let mut tracker = TaskDomainIntentTracker::new([], []);
    let update = TaskDomainIntent::TaskDynamicFilter {
        version: version(4),
        payload: payload(2),
    };
    assert_eq!(tracker.record(&update), DomainProgression::Apply);
    let expected = tracker.receipt_expectation(&update);
    for (kept, progression, ok) in [
        (4, DomainProgression::Apply, true),
        (4, DomainProgression::Idempotent, true),
        (5, DomainProgression::Older, false),
        (5, DomainProgression::Apply, false),
    ] {
        let answer = TaskDomainReceipt::TaskDynamicFilter {
            accepted_version: version(kept),
            progression,
        };
        assert_eq!(
            verify_task_domain_receipt(&update, &expected, &answer).is_ok(),
            ok
        );
    }
}
