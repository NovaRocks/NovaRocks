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
use crate::{
    WorkerControlReplyBody, WorkerMonotonicClock,
    coordination::{
        message::Reply,
        writer::tests::{Fixture, header, node, task},
    },
};
use novarocks_execution_types::{OperationOutcome, testkit::task_operation_id};

#[tokio::test(start_paused = true)]
async fn lost_supervisor_returns_the_entire_running_node_for_one_cleanup() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    let route = f.writer.route.clone();
    let recovery = Recovery::default();
    let details = f.writer.services.task_info.clone();
    f.writer.services.ingress_closed = tokio::sync::watch::channel(true).1;
    // Cancellation before the first poll must also return both original scopes.
    drop(Guard::new(Box::new(f.writer), recovery.clone()).supervise());
    let original = recovery.lock().unwrap().take().unwrap();
    assert!(!original.business.is_empty());
    Guard::new(original, recovery.clone()).recover().await;
    assert!(recovery.lock().unwrap().is_none());
    assert!(route.published.failed.load(Ordering::Acquire));
    assert!(route.published.retired.load(Ordering::Acquire));
    assert_eq!(f.host.releases.load(Ordering::Acquire), 1);
    assert_eq!(f.host.drops.load(Ordering::Acquire), 1);
    assert_eq!(
        *f.host.retired.lock().unwrap(),
        Some(TaskIngressRetirement::FailureStop)
    );
    // The header's retention holds without a close request.
    assert_eq!(
        route.published.retention.get().unwrap().expires_at(),
        f.clock
            .now()
            .saturating_add(novarocks_execution_types::testkit::protocol_retention().get())
    );
    let info = details.read(task(1), f.clock.now()).unwrap();
    assert_eq!(info.status.state(), TaskState::Failing);
    assert!(info.status.diagnostics().unwrap().created_at.is_some());
    f.clock.advance(std::time::Duration::from_secs(60));
    assert_eq!(
        details.read(task(1), f.clock.now()),
        Err(novarocks_execution_types::TaskInfoUnavailable::NotFound)
    );
    f.pool.join();
}

#[tokio::test(start_paused = true)]
async fn writer_failure_preserves_taken_and_committed_replies_but_fails_a_pending_one() {
    let mut f = Fixture::active(false).await;
    let op = f.writer.route.published.header.operation;
    let taken = f.enqueue(op, header(op), 120);
    let committed = f.enqueue(op, header(op), 120);
    f.writer.turn().unwrap();
    let Ok(Reply::Control(first)) = taken.await else {
        panic!("expected control reply")
    };
    assert!(
        matches!(&*first,WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Idempotent)
    );
    assert!(f.writer.inbox.sender.send(NodeMessage::Panic).is_ok());
    let pending = f.enqueue(task_operation_id(), header(op), 120);
    f.writer.services.ingress_closed = tokio::sync::watch::channel(true).1;
    Guard::new(Box::new(f.writer), Recovery::default())
        .supervise()
        .await;
    assert!(matches!(committed.await,Ok(Reply::Control(second)) if first==second));
    assert!(matches!(
        pending.await,
        Err(WorkerRequestError::OwnerFailed)
    ));
    assert_eq!(f.host.releases.load(Ordering::Acquire), 1);
    f.pool.join();
}

#[tokio::test(start_paused = true)]
async fn panic_fences_late_installation_before_stopping_an_installed_receiver() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    *f.host.endpoint_seal.lock().unwrap() = Some(EndpointSeal::Released);
    f.host.hold_next.store(true, Ordering::Release);
    let second = f.create(2, 120);
    f.writer.turn().unwrap();
    assert!(matches!(second.await, Ok(Reply::Node(_))));
    f.host.before_install.notified().await;
    let route = f.writer.route.clone();
    assert_eq!(route.identity, node());
    assert!(route.sender.send(NodeMessage::Panic).is_ok());
    f.writer.services.ingress_closed = tokio::sync::watch::channel(true).1;
    let guard = Guard::new(Box::new(f.writer), Recovery::default());
    tokio::join!(guard.supervise(), async {
        while route.published.closed.get().is_none() {
            tokio::task::yield_now().await;
        }
        assert_eq!(f.host.releases.load(Ordering::Acquire), 0);
        f.host.second.release();
    });
    assert!(f.host.refused.load(Ordering::Acquire));
    assert_eq!(
        *f.host.endpoint_seal.lock().unwrap(),
        Some(EndpointSeal::Aborted)
    );
    assert_eq!(f.host.drops.load(Ordering::Acquire), 1);
    assert_eq!(f.host.releases.load(Ordering::Acquire), 1);
    for id in [1, 2] {
        let row = route
            .published
            .binding(task(id))
            .unwrap()
            .snapshot()
            .unwrap();
        assert_eq!(row.status.installed(), id == 1);
        assert_eq!(row.status.state(), TaskState::Failing);
    }
    f.pool.join();
}

#[tokio::test(start_paused = true)]
async fn failure_after_release_preserves_the_receipt_but_aborts_local_delivery() {
    let mut f = Fixture::active(false).await;
    let route = f.writer.route.clone();
    let release = f.release();
    f.until(|w| w.release_published && w.business.is_empty() && w.cleanup.is_empty())
        .await;
    assert!(release.await.is_ok());
    assert_eq!(
        route.published.closed.get(),
        Some(&NodeExecutionClose::Release)
    );
    let retention = *route.published.retention.get().unwrap();
    assert_eq!(
        *f.host.endpoint_seal.lock().unwrap(),
        Some(EndpointSeal::Released)
    );
    assert!(route.sender.send(NodeMessage::Panic).is_ok());
    f.writer.services.ingress_closed = tokio::sync::watch::channel(true).1;
    Guard::new(Box::new(f.writer), Recovery::default())
        .supervise()
        .await;
    assert!(route.published.failed.load(Ordering::Acquire));
    assert_eq!(
        route.published.closed.get(),
        Some(&NodeExecutionClose::Release)
    );
    assert_eq!(route.published.retention.get(), Some(&retention));
    assert_eq!(
        *f.host.endpoint_seal.lock().unwrap(),
        Some(EndpointSeal::Aborted)
    );
    assert_eq!(f.host.releases.load(Ordering::Acquire), 1);
    f.pool.join();
}
