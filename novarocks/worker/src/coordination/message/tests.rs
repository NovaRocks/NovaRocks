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
use crate::WorkerIngressBacking;
use novarocks_execution_types::{
    AttemptId, ExchangeTopology, FrozenBytes, QueryExecutionId, QueryId, StageId, TaskConclusion,
    TaskDescriptor, TaskId, testkit::task_operation_id,
};
use std::{num::NonZeroUsize, sync::Barrier, thread};

fn task(id: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(9, 12), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(id).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn end(id: u64) -> NodeMessage {
    NodeMessage::Subscription(StreamEvent::End(SubscriptionId(id)))
}

fn send(sender: &Sender, message: NodeMessage) {
    assert!(sender.send(message).is_ok());
}

#[test]
fn concurrent_producers_keep_their_own_order_in_one_queue() {
    let mut inbox = Inbox::default();
    let start = Barrier::new(4);
    thread::scope(|scope| {
        for producer in 0..4 {
            let sender = inbox.sender.clone();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for value in 0..100 {
                    send(&sender, end(value * 4 + producer));
                }
            });
        }
    });
    assert_eq!(inbox.sender.snapshot().messages, 400);
    inbox.mark_batch();
    let mut next = [0; 4];
    while let Some(message) = inbox.next_in_batch() {
        let NodeMessage::Subscription(StreamEvent::End(SubscriptionId(value))) = message else {
            panic!("missing stream end")
        };
        let producer = (value % 4) as usize;
        assert_eq!(next[producer], value / 4);
        next[producer] += 1;
    }
    assert_eq!(next, [100; 4]);
}

#[tokio::test]
async fn messages_arriving_during_a_batch_wake_the_next_turn() {
    let mut inbox = Inbox::default();
    send(&inbox.sender, NodeMessage::Drain);
    inbox.ready().await;
    inbox.mark_batch();
    let sender = inbox.sender.clone();
    thread::spawn(move || send(&sender, NodeMessage::IngressClosed))
        .join()
        .unwrap();
    assert!(matches!(inbox.next_in_batch(), Some(NodeMessage::Drain)));
    assert!(inbox.next_in_batch().is_none());
    inbox.ready().await;
    inbox.mark_batch();
    assert!(matches!(
        inbox.next_in_batch(),
        Some(NodeMessage::IngressClosed)
    ));
    assert!(inbox.next_in_batch().is_none());
    assert!(futures::FutureExt::now_or_never(inbox.ready()).is_none());
}

fn proposal(id: u64) -> Proposal {
    Proposal {
        conclusion: TaskConclusion::Succeeded,
        evidence: None,
        source: Some(SourceId(id)),
        diagnostic: None,
        cleanup: false,
    }
}

fn assert_batch(inbox: &mut Inbox, expected_task: TaskIdentity, expected_source: u64) {
    let Some(NodeMessage::Proposals { task, batch }) = inbox.next_in_batch() else {
        panic!("missing proposal batch")
    };
    assert_eq!(task, expected_task);
    assert_eq!(
        batch.candidate_sources().collect::<Vec<_>>(),
        [SourceId(expected_source)]
    );
}

#[test]
fn proposals_merge_only_at_an_unmarked_tail_for_the_same_task() {
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let (a, b) = (task(1), task(2));
    assert_eq!(sender.propose(a, proposal(1)), Ok(None));
    inbox.mark_batch();
    thread::spawn(move || {
        assert_eq!(sender.propose(a, proposal(2)), Ok(None));
        assert_eq!(sender.propose(a, proposal(3)), Ok(Some(SourceId(3))));
        assert_eq!(sender.propose(b, proposal(4)), Ok(None));
        assert_eq!(sender.propose(a, proposal(5)), Ok(None));
        send(&sender, NodeMessage::OwnerFenced);
        assert_eq!(sender.propose(a, proposal(6)), Ok(None));
    })
    .join()
    .unwrap();
    assert_batch(&mut inbox, a, 1);
    assert!(inbox.next_in_batch().is_none());
    inbox.mark_batch();
    assert_batch(&mut inbox, a, 2);
    assert_batch(&mut inbox, b, 4);
    assert_batch(&mut inbox, a, 5);
    assert!(matches!(
        inbox.next_in_batch(),
        Some(NodeMessage::OwnerFenced)
    ));
    assert_batch(&mut inbox, a, 6);
    assert!(inbox.next_in_batch().is_none());
    inbox.close();
    assert_eq!(inbox.sender.propose(a, proposal(7)), Err(proposal(7)));
}

struct Ingress;
impl WorkerIngressBacking for Ingress {}

fn create(bytes: usize) -> NodeMessage {
    let operation = task_operation_id();
    let request = Arc::new(CreateTask::new(
        operation,
        TaskDescriptor::new(
            task(1),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            NonZeroUsize::MIN,
            ExchangeTopology::default(),
        ),
    ));
    let input = TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![0; bytes]));
    let projection = TaskCreationProjection::project(&request, &input, 41).unwrap();
    let kind = RequestKind::Create {
        request,
        input,
        projection,
        ingress: WorkerIngressResponsibility::from_admitted(Arc::new(Ingress)),
    };
    NodeMessage::Request(Box::new(NodeRequest::new(
        MonotonicInstant::ORIGIN,
        MonotonicInstant::ORIGIN,
        operation,
        kind,
        ReplySlot::pair().0,
    )))
}

#[test]
fn backlog_counts_only_queued_bodies_and_preserves_unsettled_items_on_close() {
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let start = Instant::now();
    send(&sender, create(17));
    let first = sender.snapshot().oldest.unwrap();
    assert!(first >= start);
    inbox.mark_batch();
    let second = Instant::now();
    send(&sender, create(5));
    assert_eq!(
        sender.snapshot(),
        QueueSnapshot {
            messages: 2,
            body_bytes: 22,
            oldest: Some(first)
        }
    );
    assert!(matches!(
        inbox.next_in_batch(),
        Some(NodeMessage::Request(_))
    ));
    let rest = sender.snapshot();
    assert_eq!((rest.messages, rest.body_bytes), (1, 5));
    assert!(rest.oldest.unwrap() >= second);
    inbox.close();
    let Err(NodeMessage::Request(rejected)) = sender.send(create(8)) else {
        panic!("closed sender must return the original request")
    };
    assert_eq!(rejected.body_bytes, 8);
    assert_eq!(sender.snapshot(), rest);
    inbox.mark_batch();
    assert!(matches!(
        inbox.next_in_batch(),
        Some(NodeMessage::Request(_))
    ));
    assert_eq!(sender.snapshot(), QueueSnapshot::default());
}
