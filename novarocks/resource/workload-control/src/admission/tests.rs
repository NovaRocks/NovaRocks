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
use crate::{WorkClass, WorkRequest, WorkloadConfig, WorkloadControl};

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_grant_cancellation_and_late_wake_return_one_running_place() {
    use loom::sync::atomic::{AtomicBool, Ordering};

    struct Signal(AtomicBool);
    impl std::task::Wake for Signal {
        fn wake(self: Arc<Self>) {
            // Model a late callback after the grant transaction released
            // State. Cancellation may win before or after this point.
            loom::thread::yield_now();
            self.0.store(true, Ordering::Release);
        }
    }

    loom::model(|| {
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            query_concurrency_limit: 1,
            waiting_limit: 2,
        })
        .unwrap()
        .owner;
        control.mark_ready().unwrap();
        let begin = || {
            control
                .begin_query_root(WorkRequest::new(WorkClass::Query))
                .unwrap()
        };
        let first = begin();
        let second = begin();
        let last = begin();
        let mut first_grant = first.owner.scope().admit_query().unwrap();
        let mut waiting = second.owner.scope().admit_query().unwrap();
        let mut last_wait = last.owner.scope().admit_query().unwrap();
        let signal = Arc::new(Signal(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&signal));
        let mut context = Context::from_waker(&waker);
        let Poll::Ready(Ok(permit)) = Pin::new(&mut first_grant).poll(&mut context) else {
            panic!("the first statement must run immediately");
        };
        assert!(Pin::new(&mut waiting).poll(&mut context).is_pending());
        let requester = second.owner.cancellation_requester();
        let cancellation = loom::thread::spawn(move || {
            requester.request(CancellationReason::Requested).unwrap();
        });
        loom::thread::yield_now();
        permit.release();
        cancellation.join().unwrap();
        assert!(signal.0.load(Ordering::Acquire));
        assert!(matches!(
            Pin::new(&mut waiting).poll(&mut context),
            Poll::Ready(Err(WorkError::Cancelled(CancellationReason::Requested)))
        ));
        // Check the exact private state before the final receipt. A late
        // wake must neither strand the next root nor refund its permit.
        {
            let state = control.inner.state.lock().unwrap();
            assert!(state.query_queue.is_empty());
            assert_eq!(state.admitted_queries, 1);
            assert!(state.nodes[&last.owner.scope().id()].query_admitted);
            assert!(!state.nodes[&second.owner.scope().id()].query_admitted);
        }
        let Poll::Ready(Ok(grant)) = Pin::new(&mut last_wait).poll(&mut context) else {
            panic!("the next waiter must receive the transferred place");
        };
        grant.release();
        first.owner.complete();
        second.owner.complete_after_terminal_cancel_settled();
        last.owner.complete();
        assert_eq!(control.snapshot().admitted_queries, 0);
        assert_eq!(control.snapshot().root_responsibilities, 0);
    });
}

#[tokio::test]
async fn a_query_without_a_result_window_has_one_pending_request_and_reply() {
    let control = WorkloadControl::try_new_counted(WorkloadConfig {
        query_concurrency_limit: 1,
        ..WorkloadConfig::default()
    })
    .unwrap()
    .owner;
    control.mark_ready().unwrap();
    let blocker = control
        .begin_query_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let blocker_permit = blocker.owner.scope().admit_query().unwrap().await.unwrap();
    let queued = control
        .begin_query_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = queued.owner.scope();
    let pending = scope.admit_query().unwrap();
    assert!(matches!(scope.admit_query(), Err(WorkError::Conflict)));
    assert_eq!(control.snapshot().admission_records, 1);
    drop(pending);
    assert_eq!(control.snapshot().admission_records, 0);
    let replacement = scope.admit_query().unwrap();
    assert!(matches!(scope.admit_query(), Err(WorkError::Conflict)));
    drop(blocker_permit);
    let admitted = replacement.await.unwrap();
    assert!(matches!(
        scope.admit_query(),
        Err(WorkError::AlreadyAdmitted)
    ));
    assert_eq!(control.snapshot().admission_records, 0);
    blocker.owner.complete();
    queued.owner.complete();
    drop(admitted);
    assert_eq!(control.snapshot().root_responsibilities, 0);
}
