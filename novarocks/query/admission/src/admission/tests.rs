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

#[derive(Default)]
struct Totals(std::sync::Mutex<Usage>);

impl UsageSource for Totals {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        *self.0.lock().unwrap()
    }
}

pub(super) fn idle_usage() -> Arc<dyn UsageSource> {
    Arc::new(Totals::default())
}

fn scheduler(limit: usize) -> QueryAdmission {
    let control = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: limit,
        },
        Waker::wake,
    )
    .unwrap();
    control.open();
    control
}

// The live reader on the original request is private to admission.
#[tokio::test]
async fn direct_and_queued_grants_retain_the_first_live_usage_source() {
    let control = scheduler(1);
    for queued in [false, true] {
        let holder = control.statement();
        if queued {
            holder
                .submit(StatementScheduling::for_default_group(), None, idle_usage())
                .unwrap()
                .await
                .unwrap();
        }
        let place = control.statement();
        let source = Arc::new(Totals::default());
        let claim = place
            .submit(
                StatementScheduling::for_default_group(),
                None,
                source.clone(),
            )
            .unwrap();
        assert_eq!(place.observation().queued_at().is_some(), queued);
        assert!(matches!(
            place.submit(StatementScheduling::for_default_group(), None, idle_usage()),
            Err(AdmissionError::AlreadySubmitted)
        ));
        if queued {
            assert!(holder.settle());
        }
        claim.await.unwrap();
        let reader = place.request.usage.get().unwrap();
        for totals in [
            Usage {
                cpu_ms: 5,
                physical_bytes: 14,
            },
            Usage {
                cpu_ms: 6,
                physical_bytes: i64::MAX as u64 + 9,
            },
        ] {
            *source.0.lock().unwrap() = totals;
            assert_eq!(reader.read_usage(), totals);
        }
        assert!(place.settle());
    }
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_grant_cancellation_and_late_wake_return_one_running_place() {
    struct Signal;
    impl std::task::Wake for Signal {
        fn wake(self: Arc<Self>) {
            loom::thread::yield_now();
        }
    }
    loom::model(|| {
        let control = scheduler(2);
        let first = control.statement();
        let second = control.statement();
        let last = control.statement();
        let waker = Waker::from(Arc::new(Signal));
        let mut cx = Context::from_waker(&waker);
        let poll = |claim: &mut StatementClaim, cx: &mut Context<'_>| Pin::new(claim).poll(cx);
        assert!(
            poll(
                &mut first
                    .submit(StatementScheduling::for_default_group(), None, idle_usage())
                    .unwrap(),
                &mut cx
            )
            .is_ready()
        );
        let mut waiting = second
            .submit(StatementScheduling::for_default_group(), None, idle_usage())
            .unwrap();
        let mut next = last
            .submit(StatementScheduling::for_default_group(), None, idle_usage())
            .unwrap();
        assert!(poll(&mut waiting, &mut cx).is_pending());
        let cancel = loom::thread::spawn(move || {
            second.record_cancel(CancellationReason::Requested, None);
            second.withdraw_failed();
        });
        first.settle();
        cancel.join().unwrap();
        assert!(matches!(
            poll(&mut waiting, &mut cx),
            Poll::Ready(Err(AdmissionError::Cancelled(_)))
        ));
        assert!(matches!(poll(&mut next, &mut cx), Poll::Ready(Ok(None))));
        assert!(last.settle());
        assert_eq!(control.snapshot().admitted_queries, 0);
    });
}

#[test]
fn closing_rejects_all_queued_requests_and_retains_the_unclaimed_grant() {
    let admission = scheduler(257);
    let running = admission.statement();
    let grant = running
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    let mut requests = (0..257)
        .map(|_| {
            admission
                .statement()
                .submit(StatementScheduling::for_default_group(), None, idle_usage())
                .unwrap()
        })
        .collect::<Vec<_>>();
    let full = admission.statement();
    assert!(matches!(
        full.submit(StatementScheduling::for_default_group(), None, idle_usage()),
        Err(AdmissionError::QueryQueueFull(_))
    ));
    assert_eq!(full.observation().queued_at(), None);
    assert!(!full.record_cancel(CancellationReason::Requested, None).0);
    admission.close();
    assert_eq!(
        admission.snapshot(),
        AdmissionSnapshot {
            admitted_queries: 1,
            queued_queries: 0,
            peak_queued_queries: 257
        }
    );
    let mut cx = Context::from_waker(Waker::noop());
    for request in &mut requests {
        assert!(matches!(
            Pin::new(request).poll(&mut cx),
            Poll::Ready(Err(AdmissionError::Closed))
        ));
    }
    drop(grant);
    assert_eq!(admission.snapshot().admitted_queries, 0);
}

#[tokio::test(start_paused = true)]
async fn original_deadline_wins_over_late_grant_and_shutdown() {
    let control = scheduler(2);
    let first = control.statement();
    first
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap()
        .await
        .unwrap();
    let second = control.statement();
    let deadline = Instant::now() + Duration::from_millis(500);
    second.bind_deadline(Some(deadline));
    second.set_planning(Some((
        deadline,
        PlanningTimeLimit::new(Duration::from_millis(500), "500ms"),
    )));
    let waiting = second
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    let last = control.statement();
    let next = last
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    tokio::time::advance(Duration::from_millis(501)).await;
    first.settle();
    control.close();
    assert!(matches!(
        waiting.await,
        Err(AdmissionError::Cancelled(
            CancellationReason::DeadlineExceeded
        ))
    ));
    assert_eq!(
        second.outcome(),
        DecisionOutcome::Failed(
            AdmissionError::Cancelled(CancellationReason::DeadlineExceeded),
            deadline
        )
    );
    next.await.unwrap();
    assert!(last.settle());
}

#[test]
fn cancel_before_submission_preserves_the_winning_reason() {
    let control = scheduler(1);
    let place = control.statement();
    assert!(place.record_if_waiting(CancellationReason::ExplicitKill {
        requester_session: 9
    }));
    control.close();
    assert!(matches!(
        place.submit(StatementScheduling::for_default_group(), None, idle_usage()),
        Err(AdmissionError::Cancelled(
            CancellationReason::ExplicitKill {
                requester_session: 9
            }
        ))
    ));
    assert!(place.observation().queued_at().is_none());
}

#[test]
fn delayed_grant_notification_cannot_reclaim_the_next_position() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let admission = QueryAdmission::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 2,
        },
        move |waker| sender.send(waker).unwrap(),
    )
    .unwrap();
    admission.open();
    let mut context = Context::from_waker(Waker::noop());
    let first = admission.statement();
    let second = admission.statement();
    let third = admission.statement();
    assert!(
        Pin::new(
            &mut first
                .submit(StatementScheduling::for_default_group(), None, idle_usage())
                .unwrap()
        )
        .poll(&mut context)
        .is_ready()
    );
    let mut waiting = second
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    let mut next = third
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    assert!(Pin::new(&mut waiting).poll(&mut context).is_pending());
    assert!(Pin::new(&mut next).poll(&mut context).is_pending());
    assert!(first.settle());
    let late = receiver.try_recv().unwrap();
    assert!(second.record_cancel(CancellationReason::Requested, None).0);
    second.withdraw_failed();
    receiver.try_recv().unwrap().wake();
    assert!(Pin::new(&mut next).poll(&mut context).is_ready());
    late.wake();
    assert!(matches!(
        Pin::new(&mut waiting).poll(&mut context),
        Poll::Ready(Err(_))
    ));
    assert_eq!(admission.snapshot().admitted_queries, 1);
    assert!(third.settle());
}

#[test]
fn replacing_a_waiter_drops_its_callback_outside_both_locks() {
    struct Probe(Arc<StatementPlace>);
    impl std::task::Wake for Probe {
        fn wake(self: Arc<Self>) {
            panic!("replaced registration must never wake")
        }
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            assert!(self.0.request.state.try_lock().is_ok());
            assert!(self.0.scheduler.0.queue.try_lock().is_ok());
        }
    }
    let control = scheduler(1);
    let first = control
        .statement()
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    let place = control.statement();
    let mut waiting = place
        .submit(StatementScheduling::for_default_group(), None, idle_usage())
        .unwrap();
    let waker = Waker::from(Arc::new(Probe(place.clone())));
    assert!(
        Pin::new(&mut waiting)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    assert!(
        Pin::new(&mut waiting)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop((waiting, first));
    assert_eq!(control.snapshot().admitted_queries, 0);
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_expiry_and_cancellation_preserve_one_original_decision() {
    loom::model(|| {
        let statement = scheduler(1).statement();
        let before = Instant::now();
        let deadline = before + Duration::from_secs(60);
        statement.bind_deadline(Some(deadline));
        let observed = statement.clone();
        let expiry = loom::thread::spawn(move || observed.check_at(deadline));
        let (won, original) = statement.record_cancel(CancellationReason::Requested, Some(before));
        let expected = if won {
            DecisionOutcome::Failed(
                AdmissionError::Cancelled(CancellationReason::Requested),
                before,
            )
        } else {
            DecisionOutcome::Failed(
                AdmissionError::Cancelled(CancellationReason::DeadlineExceeded),
                deadline,
            )
        };
        assert_eq!(expiry.join().unwrap(), expected);
        assert_eq!(original, expected);
        assert_eq!(statement.seal_success(), expected);
    });
}
