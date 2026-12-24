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
        writer.submit(first, 2, original.clone(), Some(Box::new(Notice(send)))),
        DynamicFilterSubmission::Pending
    );
    assert_eq!(
        writer.submit(next, 4, Arc::new(Body), None),
        DynamicFilterSubmission::Pending
    );
    assert_eq!(
        writer.submit(first, 2, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
    assert!(filters.read(first, PayloadId(1)).is_none());
    assert!(receive.try_recv().is_err());
    inbox.mark_batch();
    assert!(
        matches!(inbox.next_in_batch(), Some(NodeMessage::FilterPublished{
        task: owner, version, domain_count: 2 }) if owner == task && version == first)
    );
    let commit = filters.commit(first).unwrap();
    assert!(filters.commit(first).is_none());
    assert!(receive.try_recv().is_err());
    commit.finish();
    assert_eq!(receive.recv().unwrap(), (task, first));
    assert!(receive.try_recv().is_err());
    let pin = filters.read(first, PayloadId(1)).unwrap();
    assert!(filters.read(next, PayloadId(2)).is_none());
    assert!(
        matches!(inbox.next_in_batch(), Some(NodeMessage::FilterPublished{
        task: owner, version, domain_count: 4 }) if owner == task && version == next)
    );
    filters.commit(next).unwrap().finish();
    assert_eq!(pin.version(), first);
    assert!(Arc::ptr_eq(pin.payload(), &original));
    assert!(filters.read(first, PayloadId(1)).is_none());
    assert!(filters.read(next, PayloadId(1)).is_none());
    assert_eq!(filters.read(next, PayloadId(2)).unwrap().version(), next);
}

#[test]
fn stale_weak_writers_and_closed_queues_cannot_publish() {
    let (mut inbox, producer, filters) = fixture();
    let writer = producer.writer();
    filters.seal();
    assert_eq!(
        writer.submit(DomainVersion::FIRST, 1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
    drop(producer);
    assert!(writer.identity().is_none());
    assert_eq!(
        writer.submit(DomainVersion::FIRST, 1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
    assert_eq!(inbox.sender.snapshot().messages, 0);
    let (producer, _filters) = TaskDynamicFilterProducer::new(filters.task, inbox.sender.clone());
    inbox.close();
    assert_eq!(
        producer
            .writer()
            .submit(DomainVersion::FIRST, 1, Arc::new(Body), None),
        DynamicFilterSubmission::Sealed
    );
}
