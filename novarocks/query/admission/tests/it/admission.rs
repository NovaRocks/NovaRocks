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

use novarocks_query_admission::*;
use novarocks_resource_api::PositionCount;
use std::task::Waker;

#[tokio::test]
async fn only_the_original_cut_returns_a_claimed_position() {
    let control = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 2,
        },
        Waker::wake,
    )
    .unwrap();
    control.open();
    let count = PositionCount::default();
    let first = control.statement();
    let history = first.observation();
    let original = first.submit(Some(count.clone())).unwrap().await.unwrap();
    let second = control.statement();
    let waiting = second.submit(None).unwrap();
    assert!(
        first
            .record_cancel(CancellationReason::ClientDisconnected, None)
            .0
    );
    first.withdraw_failed();
    assert!(history.released_at().is_none());
    assert_eq!(control.snapshot().queued_queries, 1);
    assert!(first.settle());
    assert!(!first.settle());
    assert!(history.released_at().is_some());
    assert_eq!(count.get(), 1);
    assert!(waiting.await.unwrap().is_none());
    drop(original);
    assert_eq!(count.get(), 0);
    assert!(second.settle());
}

#[tokio::test]
async fn unclaimed_grant_is_retracted_once_without_waiting_for_a_poll() {
    let control = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 2,
        },
        Waker::wake,
    )
    .unwrap();
    control.open();
    let first = control.statement();
    let count = PositionCount::default();
    let grant = first.submit(Some(count.clone())).unwrap();
    let second = control.statement();
    let next = second.submit(None).unwrap();
    assert_eq!(count.get(), 1);
    assert!(!first.record_if_waiting(CancellationReason::ClientDisconnected));
    first.record_cancel(CancellationReason::Requested, None);
    first.withdraw_failed();
    assert_eq!(count.get(), 0);
    assert!(second.is_granted());
    assert!(grant.await.is_err());
    next.await.unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);
    assert_eq!(second.seal_success(), DecisionOutcome::Sealed);
    assert!(
        !second
            .record_cancel(CancellationReason::ServerShutdown, None)
            .0
    );
    assert!(second.settle());
}
