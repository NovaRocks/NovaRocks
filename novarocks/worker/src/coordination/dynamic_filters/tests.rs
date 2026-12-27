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
use crate::coordination::message::Inbox;
use novarocks_execution_types::{
    AttemptId, ContentFingerprint, QueryExecutionId, QueryId, StageId, TaskId,
};
use std::sync::mpsc;

#[derive(Debug)]
struct Body;
impl CodecOwnedContent for Body {
    fn fingerprint(&self) -> ContentFingerprint {
        panic!("the writer must keep codec payloads opaque")
    }
    fn encoded_len(&self) -> usize {
        panic!("payload size already checked by the codec")
    }
}

struct Notice(mpsc::Sender<(TaskIdentity, DomainVersion)>);
impl TaskDynamicFilterCommittedNotice for Notice {
    fn committed(self: Box<Self>, task: TaskIdentity, version: DomainVersion) {
        self.0.send((task, version)).unwrap();
    }
}

fn fixture() -> (Inbox, TaskDynamicFilterProducer, TaskDynamicFilters) {
    let inbox = Inbox::default();
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(8, 42), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let (producer, filters) = TaskDynamicFilterProducer::new(task, inbox.sender.clone());
    (inbox, producer, filters)
}

#[test]
fn only_advertised_versions_are_readable_and_pins_survive_replacement() {
    let (mut inbox, producer, mut filters) = fixture();
    let writer = producer.writer();
    let task = producer.identity();
    assert_eq!(writer.identity(), Some(task));
    let first = DomainVersion::FIRST;
    let next = DomainVersion::new(2).unwrap();
    let original: Arc<dyn CodecOwnedContent> = Arc::new(Body);
    let (send, receive) = mpsc::channel();
    assert_eq!(
        writer.submit(2, original.clone(), Some(Box::new(Notice(send)))),
        DynamicFilterSubmission::Pending
    );
    assert_eq!(
        writer.submit(4, Arc::new(Body), None),
        DynamicFilterSubmission::Pending
    );
    assert!(filters.read(first, PayloadId(1), None).is_none());
    assert!(receive.try_recv().is_err());
    inbox.mark_batch();
    assert!(
        matches!(inbox.next_in_batch(), Some(NodeMessage::FilterPublished{
        task: owner, version, domain_count: 1 }) if owner == task && version == first)
    );
    let commit = filters.commit(first).unwrap();
    assert!(filters.commit(first).is_none());
    assert!(receive.try_recv().is_err());
    commit.finish();
    assert_eq!(receive.recv().unwrap(), (task, first));
    assert!(receive.try_recv().is_err());
    let pin = filters.read(first, PayloadId(1), None).unwrap();
    assert!(filters.read(next, PayloadId(2), None).is_none());
    assert!(
        matches!(inbox.next_in_batch(), Some(NodeMessage::FilterPublished{
        task: owner, version, domain_count: 1 }) if owner == task && version == next)
    );
    filters.commit(next).unwrap().finish();
    assert_eq!(pin.version(), first);
    assert!(Arc::ptr_eq(&pin.domains()[0].1, &original));
    assert!(filters.read(first, PayloadId(1), None).is_none());
    assert!(filters.read(next, PayloadId(1), None).is_none());
    let both = filters.read(next, PayloadId(2), None).unwrap();
    assert_eq!(both.version(), next);
    assert_eq!(both.domains().len(), 2);
    let later = filters.read(next, PayloadId(2), Some(first)).unwrap();
    assert_eq!(later.domains().len(), 1);
    assert_eq!(later.domains()[0].0, next);
    assert!(
        filters
            .read(next, PayloadId(2), Some(next))
            .unwrap()
            .domains()
            .is_empty()
    );
    assert!(filters.commit(next).is_none());
    assert_eq!(both.domains().len(), 2);
    assert!(Arc::ptr_eq(&pin.domains()[0].1, &original));
}

#[test]
fn stale_weak_writers_and_closed_queues_cannot_publish() {
    let (mut inbox, producer, mut filters) = fixture();
    let writer = producer.writer();
    filters.seal();
    assert_eq!(
        writer.submit(1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
    drop(producer);
    assert!(writer.identity().is_none());
    assert_eq!(
        writer.submit(1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
    assert_eq!(inbox.sender.snapshot().messages, 0);
    let (producer, _filters) = TaskDynamicFilterProducer::new(filters.task, inbox.sender.clone());
    inbox.close();
    assert_eq!(
        producer.writer().submit(1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
}

#[test]
fn concurrent_channels_share_enqueue_order_and_freeze_once() {
    let (mut inbox, producer, mut filters) = fixture();
    std::thread::scope(|threads| {
        for channel in 1..=8 {
            let writer = producer.writer();
            threads.spawn(move || {
                assert_eq!(
                    writer.submit(channel, Arc::new(Body), None),
                    DynamicFilterSubmission::Pending
                )
            });
        }
    });
    inbox.mark_batch();
    for i in 1..=8 {
        let Some(NodeMessage::FilterPublished { version, .. }) = inbox.next_in_batch() else {
            panic!("missing advertisement")
        };
        assert_eq!(version.get(), i);
        filters.commit(version).unwrap().finish();
    }
    let selected = filters
        .read(
            DomainVersion::new(8).unwrap(),
            PayloadId(8),
            DomainVersion::new(3).ok(),
        )
        .unwrap();
    assert_eq!(selected.domains().len(), 5);
    let final_read = filters.seal().unwrap();
    assert_eq!(final_read.domains().len(), 5);
    assert!(final_read.domains().iter().all(|(v, _)| v.get() > 3));
    assert!(filters.seal().is_none());
    assert!(filters.commit(final_read.version()).is_none());
}
