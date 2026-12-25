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

//! A shutdown timeout must never consume an outstanding task.

use super::*;
use crate::coordination::message::Inbox;
use novarocks_workload_control::{RootWork, WorkClass, WorkRequest, WorkloadControl};
use std::time::Duration;

/// The real work whose cancellation an accepted execution carries.
pub(super) struct Work {
    _control: WorkloadControl,
    root: RootWork,
}

impl Work {
    pub(super) fn new() -> Self {
        let counted = WorkloadControl::try_new_counted(Default::default()).unwrap();
        let control = counted.owner;
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        Self {
            _control: control,
            root,
        }
    }

    pub(super) fn accept(&self, task: BoxFuture<'static, LogicalExit>) -> AcceptedExecution {
        AcceptedExecution {
            cancel: self.root.owner.cancellation_requester(),
            task,
        }
    }

    fn cancelled(&self) -> Option<CancellationReason> {
        self.root.owner.scope().cancellation().unwrap().reason()
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

#[tokio::test]
async fn shutdown_lists_pending_tasks_and_another_wait_collects_the_original_join() {
    let running = Running::default();
    let executor = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
    let work = Work::new();
    let activation = crate::task_execution::tests::start().activation.identity;
    let id = activation.execution();
    let inbox = Inbox::default();
    let (handle, commands) = Handle::new(activation, &inbox.sender);
    let (returned, rx) = tokio::sync::oneshot::channel();
    assert!(matches!(
        running.install(id, &handle),
        Err(LogicalInstallRefusal::DuplicateExecution)
    ));
    running
        .accept(
            &executor,
            id,
            work.accept(Box::pin(async move {
                rx.await.unwrap();
                LogicalExit::Completed
            })),
        )
        .unwrap();
    running.install(id, &handle).unwrap();
    let (duplicate, _) = Handle::new(activation, &inbox.sender);
    assert!(matches!(
        running.accept(&executor, id, work.accept(Box::pin(std::future::pending()))),
        Err(LogicalInstallRefusal::DuplicateExecution)
    ));
    assert!(matches!(
        running.install(id, &duplicate),
        Err(LogicalInstallRefusal::DuplicateExecution)
    ));
    assert_eq!(running.shutdown_until(Instant::now()).await, vec![id]);
    assert_eq!(commands.borrow().close, Some(RegistryClose::Shutdown));
    assert_eq!(
        work.cancelled(),
        None,
        "an installed execution closes through its handle"
    );
    returned.send(()).unwrap();
    assert!(running.shutdown_until(soon()).await.is_empty());
    for _ in 0..2 {
        assert!(matches!(
            std::future::poll_fn(|cx| handle.poll_exit(cx)).await,
            LogicalExit::Completed
        ));
    }
}

#[tokio::test]
async fn stopping_cancels_an_execution_without_a_writer_and_refuses_new_ones() {
    let running = Running::default();
    let executor = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
    let work = Work::new();
    let activation = crate::task_execution::tests::start().activation.identity;
    let id = activation.execution();
    let cancellation = work.root.owner.scope().cancellation().unwrap();
    running
        .accept(
            &executor,
            id,
            work.accept(Box::pin(async move {
                cancellation.cancelled().await;
                LogicalExit::Completed
            })),
        )
        .unwrap();
    running.stop_accepting();
    assert_eq!(work.cancelled(), Some(CancellationReason::ServerShutdown));
    let inbox = Inbox::default();
    let (handle, _) = Handle::new(activation, &inbox.sender);
    assert!(matches!(
        running.install(id, &handle),
        Err(LogicalInstallRefusal::RuntimeClosed)
    ));
    assert!(matches!(
        running.accept(&executor, id, work.accept(Box::pin(std::future::pending()))),
        Err(LogicalInstallRefusal::RuntimeClosed)
    ));
    assert!(running.shutdown_until(soon()).await.is_empty());
}

#[tokio::test]
async fn an_execution_that_ends_before_installation_leaves_the_table() {
    let running = Running::default();
    let executor = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
    let work = Work::new();
    let id = crate::task_execution::tests::start()
        .activation
        .identity
        .execution();
    running
        .accept(
            &executor,
            id,
            work.accept(Box::pin(std::future::ready(LogicalExit::Completed))),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !running.remaining().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("nobody waits for this execution's join");
}
