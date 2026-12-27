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

//! Installation and registry admission are distinct operations.

use super::*;
use crate::coordination::message::{Inbox, Message};
use novarocks_coordination::logical_source::{LogicalSourceKind, LogicalSourceRefusal};
use novarocks_logical_execution::input::RegistryClose;
use novarocks_query::api::logical_runtime::{InstalledLogicalExecution, LogicalJoinReadiness};

#[tokio::test]
async fn cancelled_readiness_waiter_keeps_its_original_reply_slot() {
    let mut inbox = Inbox::default();
    let activation = crate::task_execution::tests::start().activation.identity;
    let (handle, commands) = Handle::new(activation, &inbox.sender);
    assert!(handle.source(LogicalSourceKind::Consumer).is_ok());
    assert!(matches!(
        handle.source(LogicalSourceKind::Consumer),
        Err(LogicalSourceRefusal::AlreadyTaken)
    ));
    let mut pending = handle.join_readiness(false);
    assert!(futures::poll!(&mut pending).is_pending());
    drop(pending);
    let mut next = handle.join_readiness(true);
    assert!(futures::poll!(&mut next).is_pending());
    inbox.mark_batch();
    let Some(Message::Registry(_, first)) = inbox.next_in_batch() else {
        panic!()
    };
    assert!(inbox.next_in_batch().is_none());
    first
        .send(Ok(LogicalJoinReadiness::WaitingForConvergence))
        .unwrap();
    assert!(futures::poll!(&mut next).is_pending());
    inbox.mark_batch();
    let Some(Message::Registry(_, second)) = inbox.next_in_batch() else {
        panic!()
    };
    second.send(Ok(LogicalJoinReadiness::Ready)).unwrap();
    assert!(matches!(next.await, Ok(LogicalJoinReadiness::Ready)));
    handle.request_close(RegistryClose::Retire);
    handle.request_close(RegistryClose::Shutdown);
    handle.request_close(RegistryClose::Retire);
    assert!(!commands.borrow().committed);
    assert_eq!(commands.borrow().close, Some(RegistryClose::Shutdown));
    inbox.sender.stop_sources();
    assert!(handle.join_readiness(false).await.is_err());
}
