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
use std::time::Duration;

#[tokio::test]
async fn shutdown_lists_pending_tasks_and_another_wait_collects_the_original_join() {
    let running = Running::default();
    let executor = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
    let activation = crate::task_execution::tests::start().activation.identity;
    let id = activation.execution();
    let inbox = Inbox::default();
    let (handle, commands) = Handle::new(activation, &inbox.sender);
    let (returned, rx) = tokio::sync::oneshot::channel();
    running
        .install(&executor, id, &handle, async move {
            rx.await.unwrap();
            LogicalExit::Completed
        })
        .unwrap();
    let (duplicate, _) = Handle::new(activation, &inbox.sender);
    assert!(matches!(
        running.install(&executor, id, &duplicate, std::future::pending()),
        Err(LogicalInstallRefusal::DuplicateExecution)
    ));
    assert_eq!(running.shutdown_until(Instant::now()).await, vec![id]);
    assert_eq!(commands.borrow().close, Some(RegistryClose::Shutdown));
    assert!(matches!(
        running.install(&executor, id, &duplicate, std::future::pending()),
        Err(LogicalInstallRefusal::RuntimeClosed)
    ));
    returned.send(()).unwrap();
    assert!(
        running
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .is_empty()
    );
    assert!(matches!(
        std::future::poll_fn(|cx| handle.poll_exit(cx)).await,
        LogicalExit::Completed
    ));
    assert!(matches!(
        std::future::poll_fn(|cx| handle.poll_exit(cx)).await,
        LogicalExit::Completed
    ));
}
