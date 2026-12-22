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

//! Inspect the original claim key, retained payload and owner retirement transitions.

#[cfg(novarocks_dev_controls)]
mod component;

use super::*;
use novarocks_execution_types::{AttemptId, QueryId, StageId, TaskId};
use novarocks_physical_plan::PlanVersionId;
use std::pin::Pin;
use std::task::Poll;

fn execution(attempt: u32) -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(23, 91),
        AttemptId::new(u64::from(attempt)).unwrap(),
    )
    .unwrap()
}
fn key(attempt: u32) -> ClaimKey {
    let execution = execution(attempt);
    ClaimKey {
        activation: AttemptActivationIdentity::from_parts(17, execution, u64::from(attempt)),
        root: TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        plan: PlanSeal::Version(PlanVersionId::try_new([3; 16]).unwrap()),
    }
}
async fn pending<F: Future>(future: Pin<&mut F>) {
    let mut future = future;
    std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("the original unbound handoff must still wait"),
    })
    .await;
}
#[test]
fn closing_is_final_even_if_the_registered_waiter_panics() {
    struct WakeFailure;
    struct PanicWake;
    impl std::task::Wake for PanicWake {
        fn wake(self: Arc<Self>) {
            std::panic::panic_any(WakeFailure);
        }
    }
    let (offers, _claims) = attempt_handoff_mailbox();
    let view = offers.reserve_view();
    let mut old_target = None;
    view.reserve_in(execution(1), &mut old_target).unwrap();
    let mut original = old_target.take().unwrap();
    {
        let cell = Arc::clone(&original.cell);
        let mut notified = std::pin::pin!(cell.changed.notified());
        let wake = std::task::Waker::from(Arc::new(PanicWake));
        let mut cx = std::task::Context::from_waker(&wake);
        assert!(notified.as_mut().poll(&mut cx).is_pending());
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| original.retire_unclaimed()));
        let original_panic = result.expect_err("the previous real waiter must panic");
        assert!(original_panic.is::<WakeFailure>());
        assert!(matches!(
            *original.cell.state.lock().unwrap(),
            State::Closed(Closed::OwnerConverging)
        ));
    }
    assert!(offers.reserve(execution(1)).is_err());
    assert!(offers.reserve(execution(2)).is_err());
}

#[test]
fn a_factory_view_cannot_recreate_an_exited_directory() {
    let (offers, claims) = attempt_handoff_mailbox();
    let view = offers.reserve_view();
    drop(offers);
    let mut target = None;
    view.reserve_in(execution(1), &mut target).unwrap();
    let producer = target.take().unwrap();
    drop(claims);
    assert!(view.mailbox.upgrade().is_none());
    assert!(view.reserve_in(execution(2), &mut target).is_err());
    assert!(target.is_none());
    assert!(matches!(
        *producer.cell.state.lock().unwrap(),
        State::Reserved
    ));
    // The actual producer retains its independent original cell until exit.
    drop(producer);
}

#[tokio::test]
async fn producer_drop_wakes_the_exact_unbound_waiter() {
    let (offers, claims) = attempt_handoff_mailbox();
    let producer = offers.reserve(execution(1)).unwrap();
    let waiting = claim_exact(Arc::clone(&claims.mailbox), key(1));
    tokio::pin!(waiting);
    pending(waiting.as_mut()).await;
    drop(producer);
    assert!(waiting.await.is_err());
}
#[tokio::test]
async fn foreign_claim_and_second_reservation_leave_the_original_waiter_unchanged() {
    let (offers, claims) = attempt_handoff_mailbox();
    let mut producer = offers.reserve(execution(1)).unwrap();
    let waiting = claim_exact(claims.mailbox.clone(), key(1));
    tokio::pin!(waiting);
    pending(waiting.as_mut()).await;
    assert!(claim_exact(claims.mailbox.clone(), key(2)).await.is_err());
    assert!(offers.reserve(execution(2)).is_err());
    pending(waiting.as_mut()).await;
    producer.retire_unclaimed();
    assert!(waiting.await.is_err());
    assert!(offers.reserve(execution(1)).is_err());
}
#[cfg(novarocks_dev_controls)]
fn staged(
    key: ClaimKey,
) -> (
    AttemptHandoffProducer,
    Arc<Mailbox>,
    Weak<AttemptCredentialStorage>,
) {
    let (offer, claims) = attempt_handoff_mailbox();
    let execution = key.activation.execution();
    let mut producer = offer.reserve(execution).unwrap();
    let storage =
        crate::query_execution::lifecycle_plan::QueryCredentialLeases::empty().into_storage();
    let weak = Arc::downgrade(&storage);
    let receiver = AttemptProtocolFactsReceiver::for_handoff_fixture(key.plan, key.root);
    producer
        .stage(
            execution,
            key.root,
            key.plan,
            AttemptHandoffResources::new(receiver, Some(storage), None),
        )
        .unwrap();
    (producer, claims.mailbox, weak)
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn bind_notification_cannot_preserve_resources_after_owner_close() {
    let original = key(1);
    let (mut producer, mailbox, weak) = staged(original);
    let waiting = claim_exact(mailbox.clone(), original);
    tokio::pin!(waiting);
    #[derive(Default)]
    struct Wake(std::sync::atomic::AtomicBool);
    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let wake = Arc::new(Wake::default());
    let waker = std::task::Waker::from(wake.clone());
    assert!(
        waiting
            .as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );
    producer.bind(original.activation).unwrap();
    assert!(wake.0.load(std::sync::atomic::Ordering::SeqCst));
    assert!(weak.upgrade().is_some());
    producer.retire_unclaimed();
    assert!(weak.upgrade().is_none());
    assert!(waiting.await.is_err());
    assert!(producer.bind(original.activation).is_err());
    assert!(mailbox.reserve(execution(1)).is_err());
    assert!(claim_exact(mailbox, original).await.is_err());
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn only_the_exact_bound_consumer_can_take_the_payload_once() {
    let original = key(1);
    let (mut producer, mailbox, weak) = staged(original);
    producer.bind(original.activation).unwrap();
    let other = key(2);
    for wrong in [
        other,
        ClaimKey {
            activation: AttemptActivationIdentity::from_parts(17, execution(1), 42),
            ..original
        },
        ClaimKey {
            root: TaskIdentity::new(
                execution(1),
                StageId::new(1).unwrap(),
                TaskId::new(2).unwrap(),
                original.root.worker_process_id(),
            ),
            ..original
        },
        ClaimKey {
            plan: PlanSeal::Version(PlanVersionId::try_new([4; 16]).unwrap()),
            ..original
        },
    ] {
        assert!(claim_exact(mailbox.clone(), wrong).await.is_err());
    }
    let claimed = claim_exact(mailbox.clone(), original).await.unwrap();
    producer.bind(original.activation).unwrap();
    producer.retire_unclaimed();
    drop(producer);
    assert!(mailbox.reserve(execution(1)).is_err());
    assert!(mailbox.reserve(execution(2)).is_err());
    assert!(claim_exact(mailbox, original).await.is_err());
    assert_eq!(weak.strong_count(), 1);
    drop(claimed);
    assert!(weak.upgrade().is_none());
}

#[cfg(novarocks_dev_controls)]
#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_claim_and_retirement_move_the_original_payload_exactly_once() {
    // Exercise the production transitions under the same single-lock rule.
    // The Tokio notification order is covered separately with a real waiter.
    loom::model(|| {
        let key = key(1);
        let (mut producer, _mailbox, weak) = staged(key);
        producer.bind(key.activation).unwrap();
        let original = std::mem::replace(
            &mut *producer.cell.state.lock().unwrap(),
            State::Closed(Closed::ProducerDropped),
        );
        let state = loom::sync::Arc::new(loom::sync::Mutex::new(original));
        let consumer = state.clone();
        let worker =
            loom::thread::spawn(move || consumer.lock().unwrap().claim(key).ok().flatten());
        let retired = state.lock().unwrap().retire(Closed::OwnerConverging);
        let claimed = worker.join().unwrap();
        assert_ne!(retired.is_some(), claimed.is_some());
        assert_eq!(weak.strong_count(), 1);
        assert!(state.lock().unwrap().claim(key).is_err());
        assert!(
            state
                .lock()
                .unwrap()
                .retire(Closed::ProducerDropped)
                .is_none()
        );
        drop((retired, claimed));
        assert!(weak.upgrade().is_none());
    });
}

#[test]
fn a_duplicate_offer_does_not_replace_the_original_cell() {
    let (offers, claims) = attempt_handoff_mailbox();
    let producer = offers.reserve(execution(1)).unwrap();
    assert!(offers.reserve(execution(1)).is_err());
    assert!(Arc::ptr_eq(
        claims.mailbox.offer.get().unwrap(),
        &producer.cell
    ));
}
