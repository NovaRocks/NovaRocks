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

use super::super::{message::Inbox, reply::ReplySlot};
use super::*;
use crate::MonotonicInstant;
use novarocks_cluster_types::testkit::{coordinator_process_id, worker_process_id};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, CodecOwnedContent, ConfidentialContent,
    ContentFingerprint, CredentialDomainId, CredentialEpoch, CredentialUpdate,
    NodeExecutionCreationHeader, OperationIdentity, QueryId, StageId, TaskId, TaskOperationId,
    TaskStopVersion, testkit::task_operation_id,
};
use std::{sync::Barrier, thread, time::Duration};

fn node() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(1, 21), AttemptId::new(1).unwrap()).unwrap(),
        coordinator_process_id(),
        worker_process_id(),
    )
}

fn task(identity: NodeExecutionRef) -> TaskIdentity {
    TaskIdentity::new(
        identity.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        identity.worker_process_id(),
    )
}

fn address(identity: NodeExecutionRef, instance: u64, inbox: &Inbox) -> Arc<Address<u64>> {
    Arc::new(Address {
        identity,
        instance: NonZeroU64::new(instance).unwrap(),
        sender: inbox.sender.clone(),
        access: LastAccess::default(),
        published: Arc::new(instance),
    })
}

fn time(seconds: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(seconds))
}

fn request(operation: TaskOperationId, seconds: u64, kind: RequestKind) -> Box<NodeRequest> {
    Box::new(NodeRequest::new(
        time(seconds),
        time(120),
        operation,
        kind,
        ReplySlot::pair().0,
    ))
}

#[derive(Debug)]
struct Body;
impl CodecOwnedContent for Body {
    fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint::from_bytes([4; 16])
    }
    fn encoded_len(&self) -> usize {
        4
    }
}
impl ConfidentialContent for Body {
    fn encoded_len(&self) -> usize {
        5
    }
    fn matches(&self, _: &dyn ConfidentialContent) -> bool {
        true
    }
}

fn header(identity: NodeExecutionRef) -> NodeMessage {
    let op = task_operation_id();
    let header = NodeExecutionCreationHeader::new(
        op,
        identity,
        Arc::new(Body),
        Arc::new(Body),
        Arc::new(Body),
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::new(1).unwrap(),
            Arc::new(Body),
        ),
        OperationIdentity::Background,
        novarocks_execution_types::testkit::node_execution_timing(),
    );
    NodeMessage::Request(request(op, 0, RequestKind::Header(header)))
}

fn abort(identity: NodeExecutionRef) -> Box<NodeRequest> {
    let op = task_operation_id();
    request(
        op,
        1,
        RequestKind::Abort(AbortNodeExecution::new(
            op,
            identity,
            AbortCause::QueryFailed,
            novarocks_execution_types::testkit::protocol_retention(),
        )),
    )
}

#[test]
fn racing_abort_can_only_reach_the_elected_instance_after_its_header() {
    let identity = node();
    let mut directory = Directory::default();
    let mut inbox = Inbox::default();
    let elected = address(identity, 1, &inbox);
    let routes = directory.reader();
    let race = Barrier::new(2);
    thread::scope(|scope| {
        let caller = scope.spawn(|| {
            race.wait();
            let request = abort(identity);
            if let Some(address) = routes.get(identity) {
                assert!(address.request(request).is_ok());
                None
            } else {
                Some(request)
            }
        });
        race.wait();
        assert!(inbox.sender.send(header(identity)).is_ok());
        directory.publish(elected.clone(), Arc::new(()));
        if let Some(missed) = caller.join().unwrap() {
            let original = directory.reader().get(identity).unwrap();
            assert!(Arc::ptr_eq(&original, &elected));
            assert!(original.request(missed).is_ok());
        }
    });
    assert_eq!(inbox.sender.snapshot().body_bytes, 17);
    inbox.mark_batch();
    let Some(NodeMessage::Request(first)) = inbox.next_in_batch() else {
        panic!("header not delivered")
    };
    assert!(matches!(first.kind, RequestKind::Header(_)));
    let Some(NodeMessage::Request(second)) = inbox.next_in_batch() else {
        panic!("abort not delivered")
    };
    assert!(matches!(second.kind, RequestKind::Abort(_)));
    assert!(inbox.next_in_batch().is_none());
}

#[test]
fn delayed_exit_and_stale_delivery_cannot_touch_a_new_instance() {
    let identity = node();
    let mut directory = Directory::default();
    let mut first = Inbox::default();
    let next = Inbox::default();
    let original = address(identity, 1, &first);
    let replacement = address(identity, 2, &next);
    directory.publish(original.clone(), Arc::new(()));
    let routes = directory.reader();
    let held = Barrier::new(2);
    let replaced = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            let old = routes.task(task(identity)).unwrap();
            held.wait();
            replaced.wait();
            let result = old.request(abort(identity));
            assert!(matches!(result, Err(NodeMessage::Request(_))));
            assert_eq!(*old.published, 1);
            assert_eq!(*routes.get(identity).unwrap().published, 2);
        });
        held.wait();
        first.close();
        let removed = directory.remove(identity, original.instance).unwrap();
        assert!(Arc::ptr_eq(&removed.control, &original));
        directory.publish(replacement.clone(), Arc::new(()));
        replaced.wait();
        assert!(directory.remove(identity, original.instance).is_none());
    });
    assert_eq!(next.sender.snapshot().messages, 0);
    assert!(Arc::ptr_eq(&routes.get(identity).unwrap(), &replacement));
    assert_eq!(routes.addresses().len(), 1);
}

#[test]
fn task_lookup_verifies_worker_and_exact_node_lookup_also_verifies_coordinator() {
    let identity = node();
    let mut directory = Directory::default();
    let inbox = Inbox::default();
    let original = address(identity, 1, &inbox);
    directory.publish(original.clone(), Arc::new(()));
    let routes = directory.reader();
    let other_worker = NodeExecutionRef::new(
        identity.query_execution_id(),
        identity.coordinator_process_id(),
        worker_process_id(),
    );
    let other_coordinator = NodeExecutionRef::new(
        identity.query_execution_id(),
        coordinator_process_id(),
        identity.worker_process_id(),
    );
    assert!(routes.task(task(other_worker)).is_none());
    assert!(routes.get(other_worker).is_none());
    assert!(routes.get(other_coordinator).is_none());
    assert!(
        directory
            .remove(other_coordinator, original.instance)
            .is_none()
    );
    assert!(Arc::ptr_eq(
        &routes.task(task(identity)).unwrap(),
        &original
    ));
    assert!(!routes.is_draining());
    directory.begin_drain();
    assert!(routes.clone().is_draining());
    assert!(routes.get(identity).is_some());
}

#[test]
fn authorized_access_uses_arrival_before_delivery_and_diagnostics_do_not_renew_it() {
    let identity = node();
    let mut inbox = Inbox::default();
    let address = address(identity, 1, &inbox);
    for second in [63, 90, 64] {
        let message = request(
            task_operation_id(),
            second,
            RequestKind::DynamicFilters {
                task: task(identity),
                acknowledged: None,
            },
        );
        assert!(address.request(message).is_ok());
        assert_eq!(
            address.access.load(),
            time(if second == 63 { 63 } else { 90 })
        );
    }
    let info = request(
        task_operation_id(),
        99,
        RequestKind::FinalInfo {
            task: task(identity),
            stop_version: TaskStopVersion::new(1).unwrap(),
        },
    );
    assert!(address.request(info).is_ok());
    assert_eq!(address.access.load(), time(90));
    inbox.mark_batch();
    while inbox.next_in_batch().is_some() {}
    assert_eq!(address.access.load(), time(90));
}
