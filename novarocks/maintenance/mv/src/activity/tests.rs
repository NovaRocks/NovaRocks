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

use novarocks_query::cancellation::{QueryCancellationReason, QueryCancellationSource};

use super::*;

fn target(name: &str) -> CanonicalMvTarget {
    CanonicalMvTarget::from_parts(Some("iceberg"), "db", name)
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_async_foreground_transition_returns_a_terminal_cancellation_without_a_host_wait_loop()
 {
    let gate = MvActivityGate::new();
    let first = gate
        .acquire_foreground_async(target("mv"), std::future::pending())
        .await
        .expect("first foreground transition acquires its lease");
    let cancelled = gate
        .acquire_foreground_async(target("mv"), std::future::ready(()))
        .await;
    assert!(matches!(
        cancelled,
        Err(MvActivityAdmissionError::Cancelled)
    ));
    assert_eq!(gate.observe(&target("mv")).waiting, 0);
    drop(first);
    assert_eq!(gate.tracked_target_count(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_async_foreground_waiter_is_woken_by_lease_release() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let gate = MvActivityGate::new();
    let first = gate
        .acquire_foreground_async(target("mv"), std::future::pending())
        .await
        .expect("legacy admission owns the same target");
    let wake = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    let mut second = Box::pin(gate.acquire_foreground_async(target("mv"), std::future::pending()));
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let before = wake.0.load(Ordering::SeqCst);
    drop(first);
    assert!(wake.0.load(Ordering::SeqCst) > before);
    let Poll::Ready(Ok(lease)) = second.as_mut().poll(&mut cx) else {
        panic!("actual lease release must wake and admit the original FIFO waiter");
    };
    drop(second);
    drop(lease);
    assert_eq!(gate.tracked_target_count(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_async_cancellation_wakes_and_removes_the_original_waiter_without_a_gate_timer()
{
    let gate = MvActivityGate::new();
    let first = gate
        .acquire_foreground_async(target("mv"), std::future::pending())
        .await
        .unwrap();
    let cancellation = QueryCancellationSource::new();
    let view = cancellation.view();
    let mut second = Box::pin(gate.acquire_foreground_async(target("mv"), async {
        let _ = view.cancelled().await;
    }));
    struct Count(std::sync::atomic::AtomicUsize);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let wake = Arc::new(Count(std::sync::atomic::AtomicUsize::new(0)));
    let waker = std::task::Waker::from(wake.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert_eq!(gate.observe(&target("mv")).waiting, 1);
    cancellation.request(QueryCancellationReason::ClientDisconnected);
    assert!(
        wake.0.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "same cancellation must wake without a gate timer"
    );
    assert!(matches!(
        second.await,
        Err(MvActivityAdmissionError::Cancelled)
    ));
    assert_eq!(gate.observe(&target("mv")).waiting, 0);
    drop(first);
    assert_eq!(gate.tracked_target_count(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_async_borrow_drop_keeps_ticket_and_enqueue_does_not_wake_waiters() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Wake, Waker};
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let gate = MvActivityGate::new();
    let first = gate
        .acquire_foreground_async(target("mv"), std::future::pending())
        .await
        .unwrap();
    let mut original = gate.request(target("mv")).unwrap();
    let wake = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    {
        let mut borrow = Box::pin(original.acquire_waiting_async(std::future::pending()));
        assert!(borrow.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(gate.observe(&target("mv")).waiting, 1);
    let before = wake.0.load(Ordering::SeqCst);
    let mut later = gate.request(target("mv")).unwrap();
    assert_eq!(
        wake.0.load(Ordering::SeqCst),
        before,
        "enqueue cannot enable an existing waiter"
    );
    drop(first);
    assert!(
        later.try_acquire().unwrap().is_none(),
        "borrow drop cannot surrender the original FIFO position"
    );
    let lease = original
        .acquire_waiting_async(std::future::pending())
        .await
        .unwrap()
        .unwrap();
    assert!(later.try_acquire().unwrap().is_none());
    drop(lease);
    drop(later.try_acquire().unwrap().unwrap());
    assert_eq!(gate.tracked_target_count(), 0);
}

#[test]
fn cancelled_and_finished_activity_reaps_target() {
    let gate = MvActivityGate::new();
    let ticket = gate.request(target("cancelled")).unwrap();
    assert_eq!(gate.tracked_target_count(), 1);
    drop(ticket);
    assert_eq!(gate.tracked_target_count(), 0);

    let mut terminal = gate.request(target("terminal")).unwrap();
    let lease = terminal.try_acquire().unwrap().unwrap();
    assert_eq!(gate.tracked_target_count(), 1);
    drop(lease);
    assert_eq!(gate.tracked_target_count(), 0);
}

#[test]
fn ddl_refresh_and_repartition_share_one_fifo_target_queue() {
    let gate = MvActivityGate::new();
    let mut create = gate.request(target("mv")).unwrap();
    let mut refresh = gate.request(target("mv")).unwrap();
    let mut repartition = gate.request(target("mv")).unwrap();
    let mut drop_ticket = gate.request(target("mv")).unwrap();
    let create_lease = create.try_acquire().unwrap().unwrap();
    assert!(refresh.try_acquire().unwrap().is_none());
    assert!(repartition.try_acquire().unwrap().is_none());
    assert!(drop_ticket.try_acquire().unwrap().is_none());
    drop(create_lease);
    let refresh_lease = refresh.try_acquire().unwrap().unwrap();
    assert!(repartition.try_acquire().unwrap().is_none());
    drop(refresh_lease);
    let repartition_lease = repartition.try_acquire().unwrap().unwrap();
    assert!(drop_ticket.try_acquire().unwrap().is_none());
    drop(repartition_lease);
    assert!(drop_ticket.try_acquire().unwrap().is_some());
}

/// The process-local gate is a fairness and shutdown mechanism, not a
/// durable MV ownership fence.
#[test]
fn separate_process_runtimes_do_not_arbitrate_publications() {
    let target = CanonicalMvTarget::from_parts(Some("ice"), "sales", "daily");
    let first = MvActivityGate::new();
    let mut first_ticket = first.request(target.clone()).unwrap();
    let first_lease = first_ticket.try_acquire().unwrap().unwrap();
    let mut same_process = first.request(target.clone()).unwrap();
    assert!(same_process.try_acquire().unwrap().is_none());

    let second = MvActivityGate::new();
    let mut other_process = second.request(target).unwrap();
    assert!(other_process.try_acquire().unwrap().is_some());
    drop(first_lease);
}

#[tokio::test]
async fn stopping_wakes_waiters_and_preserves_active_permits() {
    let gate = MvActivityGate::new();
    let enter = || gate.acquire_foreground_async(target("mv"), std::future::pending());
    let held = enter().await.unwrap();
    let mut queued = Box::pin(enter());
    assert!(futures::poll!(&mut queued).is_pending());
    gate.begin_stopping();
    assert!(matches!(
        queued.await,
        Err(MvActivityAdmissionError::Stopping)
    ));
    assert!(matches!(
        enter().await,
        Err(MvActivityAdmissionError::Stopping)
    ));
    assert!(gate.observe(&target("mv")).active);
    assert_eq!(gate.observe(&target("mv")).waiting, 0);
    drop(held);
    assert_eq!(gate.tracked_target_count(), 0);
}
