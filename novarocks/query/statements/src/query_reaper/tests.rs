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

//! Private custody must survive loss of the observer itself. HTTP can see
//! the gauge but cannot distinguish retention from destroying the captures.

use super::*;
use prometheus::Registry;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

struct Witness(Arc<AtomicBool>);
impl Drop for Witness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn query() -> DetachedQuery {
    DetachedQuery {
        query_id: "original".into(),
        kind: QueryWorkKind::Statement,
        waited: Duration::from_secs(1),
        effects: Default::default(),
    }
}

fn observed(registry: &Registry) -> (i64, u64) {
    let mut current = 0;
    let mut total = 0;
    for family in registry.gather() {
        for sample in family.get_metric() {
            if family.get_name() == "novarocks_detached_work_current" {
                current += sample.get_gauge().get_value() as i64;
            } else {
                total += sample.get_counter().get_value() as u64;
            }
        }
    }
    (current, total)
}

#[tokio::test(start_paused = true)]
async fn awaiting_a_join_counts_once_even_after_a_task_panic() {
    for panic in [false, true] {
        let runtime = tokio::runtime::Handle::current();
        let termination = Termination::coordinator(Duration::from_secs(1));
        let registry = Registry::new();
        termination.register(&registry).unwrap();
        let (release, waiting) = tokio::sync::oneshot::channel();
        #[expect(
            clippy::disallowed_methods,
            reason = "The cleanup under test joins this task and checks its panic status."
        )]
        let task = runtime.spawn(async move {
            waiting.await.unwrap();
            assert!(!panic, "local query panic");
        });
        let reaper = QueryReaper::new(
            runtime,
            termination,
            &CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
        );
        let (finished, done) = tokio::sync::oneshot::channel();
        reaper.continue_cleanup(
            query(),
            Box::pin(async move {
                let result = task.await;
                assert_eq!(result.as_ref().is_err_and(|e| e.is_panic()), panic);
                finished.send(()).unwrap();
                Ok("joined")
            }),
        );
        tokio::task::yield_now().await;
        assert_eq!(observed(&registry), (1, 1));
        release.send(()).unwrap();
        done.await.unwrap();
        assert!(
            reaper
                .shutdown_until(Instant::now() + Duration::from_secs(2))
                .await
        );
        assert_eq!(observed(&registry), (0, 1));
    }
}

#[tokio::test(start_paused = true)]
async fn unproven_and_unpolled_originals_survive_observer_drop() {
    let termination = Termination::coordinator(Duration::from_secs(1));
    let registry = Registry::new();
    termination.register(&registry).unwrap();
    let reaper = QueryReaper::new(
        tokio::runtime::Handle::current(),
        termination,
        &CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
    );
    let dropped = Arc::new(AtomicBool::new(false));
    reaper.retain(query(), Box::new(Witness(dropped.clone())));
    let witness = Witness(dropped.clone());
    let cleanup = Cleanup {
        work: Some(Box::pin(async move {
            drop(witness);
            Ok("returned")
        })),
        retained: reaper.retained.clone(),
    };
    let _detached = reaper.observe(query(), DetachReason::Shutdown);
    drop(cleanup.run());
    drop(reaper);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(observed(&registry), (2, 2));
}

#[test]
fn separate_executors_keep_business_work_on_data_and_collect_only_receipts() {
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::runtime::{Builder, Handle};
    struct Original {
        first: bool,
        fail_poll: bool,
        fail_drop: bool,
        calls: Arc<Mutex<Vec<tokio::runtime::Id>>>,
    }
    impl Future for Original {
        type Output = Result<&'static str, Box<dyn Send>>;
        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            self.calls.lock().push(Handle::current().id());
            if std::mem::take(&mut self.first) {
                return Poll::Pending;
            }
            assert!(!self.fail_poll, "original poll");
            Poll::Ready(Ok("joined"))
        }
    }
    impl Drop for Original {
        fn drop(&mut self) {
            self.calls.lock().push(Handle::current().id());
            assert!(!self.fail_drop, "observer drop");
        }
    }
    let runtime = || Builder::new_current_thread().enable_all().build().unwrap();
    let data = runtime();
    let control = runtime();
    let termination = Termination::coordinator(Duration::from_secs(1));
    let registry = Registry::new();
    termination.register(&registry).unwrap();
    let reaper = data.block_on(async {
        QueryReaper::new(
            data.handle().clone(),
            termination,
            &CoordinationExecutor::for_test(control.handle().clone()),
        )
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    for (id, fail_poll, fail_drop) in [
        ("poll_failed", true, false),
        ("panic", false, true),
        ("joined", false, false),
    ] {
        let mut work: RemainingQueryWork = Box::pin(Original {
            first: true,
            fail_poll,
            fail_drop,
            calls: calls.clone(),
        });
        data.block_on(async {
            assert!(futures::poll!(&mut work).is_pending());
        });
        reaper.continue_cleanup(
            DetachedQuery {
                query_id: id.into(),
                ..query()
            },
            work,
        );
        control.block_on(tokio::task::yield_now());
        if id == "joined" {
            // The paused data runtime cannot make progress. Coordination can
            // still receive both earlier failures without polling this job.
            assert_eq!(reaper.retained.receipts.lock().len(), 2);
            assert_eq!(calls.lock().len(), 6);
        }
        data.block_on(tokio::task::yield_now());
    }
    assert!(control.block_on(reaper.shutdown_until(Instant::now() + Duration::from_secs(5))));
    assert_eq!(*calls.lock(), vec![data.handle().id(); 8]);
    assert_eq!(observed(&registry), (2, 3));
    let receipts = reaper.retained.receipts.lock();
    assert_eq!(receipts.len(), 3);
    for (runtime, id, outcome) in receipts.iter() {
        assert_eq!(*runtime, control.handle().id());
        assert_eq!(id.as_ref(), *outcome);
    }
    assert_eq!(reaper.retained.originals.lock().len(), 3);
    let dropped = Arc::new(AtomicBool::new(false));
    let original = Witness(dropped.clone());
    reaper.continue_cleanup(
        query(),
        Box::pin(async move {
            drop(original);
            Ok("unreachable")
        }),
    );
    assert_eq!(reaper.retained.originals.lock().len(), 4);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(observed(&registry), (3, 4));
}

#[tokio::test(start_paused = true)]
async fn drain_waits_for_the_last_monitor_to_hand_off_the_original() {
    let registry = Registry::new();
    let termination = Termination::coordinator(Duration::from_secs(1));
    termination.register(&registry).unwrap();
    let handle = tokio::runtime::Handle::current();
    let reaper = Arc::new(QueryReaper::new(
        handle.clone(),
        termination,
        &CoordinationExecutor::for_test(handle),
    ));
    let observer = reaper.clone();
    let (release, wait) = tokio::sync::oneshot::channel();
    reaper.monitor("original".into(), QueryWorkKind::Blocking, async move {
        wait.await.unwrap();
        observer.continue_cleanup(query(), Box::pin(async { Ok("joined") }));
    });
    assert!(!reaper.shutdown_until(Instant::now()).await);
    assert_eq!(observed(&registry), (0, 0));
    release.send(()).unwrap();
    assert!(
        reaper
            .shutdown_until(tokio::time::Instant::now().into_std() + Duration::from_secs(1))
            .await
    );
    assert_eq!(observed(&registry), (0, 1));
}

#[tokio::test]
async fn ordinary_terminal_inventory_keeps_the_original_without_a_detachment() {
    let termination = Termination::coordinator(Duration::from_secs(1));
    let registry = Registry::new();
    termination.register(&registry).unwrap();
    let reaper = QueryReaper::new(
        tokio::runtime::Handle::current(),
        termination,
        &CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
    );
    let dropped = Arc::new(AtomicBool::new(false));
    reaper.hold(query(), Box::new(Witness(dropped.clone())));
    assert!(
        reaper
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
    );
    assert_eq!(reaper.retained_count(), 1);
    assert_eq!(observed(&registry), (0, 0));
    assert!(!dropped.load(Ordering::SeqCst));
}
