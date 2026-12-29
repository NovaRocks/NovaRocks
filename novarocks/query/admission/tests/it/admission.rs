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
use std::sync::Arc;
use std::task::Waker;

struct Idle;

impl UsageSource for Idle {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        Usage::default()
    }
}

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
    let original = first
        .submit(
            StatementScheduling::for_default_group(),
            Some(count.clone()),
            Arc::new(Idle),
        )
        .unwrap()
        .await
        .unwrap();
    let second = control.statement();
    let waiting = second
        .submit(
            StatementScheduling::for_default_group(),
            None,
            Arc::new(Idle),
        )
        .unwrap();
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
    let grant = first
        .submit(
            StatementScheduling::for_default_group(),
            Some(count.clone()),
            Arc::new(Idle),
        )
        .unwrap();
    let second = control.statement();
    let next = second
        .submit(
            StatementScheduling::for_default_group(),
            None,
            Arc::new(Idle),
        )
        .unwrap();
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

#[tokio::test(start_paused = true)]
async fn priority_is_checked_only_before_waiting_and_does_not_reorder_fifo() {
    use novarocks_resource_group_types::{PriorityOrigin, QueryPriority};
    use std::time::Duration;
    use tokio::time::Instant;
    let schedule = |value| StatementScheduling {
        group: ResourceGroup::Default,
        priority: QueryPriority {
            value,
            origin: PriorityOrigin::Statement,
        },
    };
    let control = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 2,
        },
        Waker::wake,
    )
    .unwrap();
    control.open();
    let held = control.statement();
    held.submit(schedule(0), None, Arc::new(Idle))
        .unwrap()
        .await
        .unwrap();
    assert_eq!(control.snapshot().admitted_queries, 1);

    let refuse = |value, error| {
        let place = control.statement();
        let result = place.submit(schedule(value), None, Arc::new(Idle));
        assert!(matches!(result, Err(actual) if actual == error));
        let history = place.observation();
        assert_eq!(history.group().unwrap().segments(), &["global"]);
        assert!(history.queued_at().is_none());
        assert!(history.dequeued_at().is_none());
        assert!(history.granted_at().is_none());
        assert!(history.released_at().is_none());
        assert_eq!(history.wait_duration(Instant::now()), Duration::ZERO);
        assert!(!place.settle());
    };
    for value in [0, -1, i32::MIN] {
        refuse(value, AdmissionError::NonPositiveQueryPriority);
        assert_eq!(control.snapshot().queued_queries, 0);
    }

    let early = control.statement();
    let late = control.statement();
    let one = early.submit(schedule(1), None, Arc::new(Idle)).unwrap();
    let mut two = late
        .submit(schedule(i32::MAX), None, Arc::new(Idle))
        .unwrap();
    refuse(0, AdmissionError::QueryQueueFull(QueueLimit::Default));
    assert_eq!(control.snapshot().queued_queries, 2);
    assert!(held.settle());
    assert!(early.is_granted());
    assert!(
        std::pin::Pin::new(&mut two)
            .poll(&mut std::task::Context::from_waker(Waker::noop()))
            .is_pending()
    );
    one.await.unwrap();
    assert!(early.settle());
    two.await.unwrap();
    assert!(late.settle());
    assert_eq!(control.snapshot().queued_queries, 0);
    assert_eq!(control.snapshot().admitted_queries, 0);
}

#[tokio::test(start_paused = true)]
async fn observations_freeze_per_read_and_preserve_the_original_cancellation_time() {
    struct NeverGranted;

    impl UsageSource for NeverGranted {
        fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
            0
        }

        fn read_usage(&self) -> Usage {
            panic!("a withdrawn waiter has no running usage")
        }
    }

    let control = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        Waker::wake,
    )
    .unwrap();
    control.open();
    let first = control.statement();
    first
        .submit(
            StatementScheduling::for_default_group(),
            None,
            Arc::new(Idle),
        )
        .unwrap()
        .await
        .unwrap();
    let second = control.statement();
    let source = second.observation();
    let before = source.snapshot();
    let claim = second
        .submit(
            StatementScheduling::for_default_group(),
            None,
            Arc::new(NeverGranted),
        )
        .unwrap();
    let queued = source.snapshot();
    assert_eq!(queued.group().unwrap().segments(), &["global"]);
    let cut = tokio::time::Instant::now();
    assert!(
        second
            .record_cancel(CancellationReason::Requested, Some(cut))
            .0
    );
    let delay = std::time::Duration::from_millis(20);
    tokio::time::advance(delay).await;
    second.withdraw_failed();
    let removed = source.snapshot();
    assert!(before.group().is_none());
    assert!(queued.dequeued_at().is_none());
    assert_eq!(
        removed.rejection(),
        Some((
            &AdmissionError::Cancelled(CancellationReason::Requested),
            cut
        ))
    );
    assert_eq!(removed.dequeued_at(), Some(cut + delay));
    assert_eq!(removed.wait_duration(cut + delay), delay);
    assert!(matches!(
        claim.await,
        Err(AdmissionError::Cancelled(CancellationReason::Requested))
    ));
    assert!(first.settle());
}
