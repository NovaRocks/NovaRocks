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

//! White-box tests of the read-ahead candidates: the watcher slot, the retained
//! input and the exit error that the stream only sees through its close.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use novarocks_connector_types::StorageAccessDomainId;
use novarocks_fs::{
    FileIdentity, FileIoRuntime, FileIoSpawner, FileRangeScope, FileRangeService, FsAccessResolver,
    TokioFileIoRuntime, TokioFileIoSpawner,
};

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn prefetch_respects_remaining_capacity_and_transfers_exact_input() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("input.parquet");
    std::fs::write(&path, b"abcdefghijklmnop").expect("write input");
    let location = path.to_string_lossy().to_string();
    use novarocks_connector_api::connector::ConnectorIoBytes;
    let external = ConnectorIoBytes::default();
    let accepted = ConnectorIoBytes::default();
    let meter = accepted.child_with_read_sources(ConnectorIoBytes::default(), external.clone());
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([7; 32]),
            location.clone(),
            None,
        )
        .expect("resolve input")
        .with_physical_read_bytes(Some(&meter));
    let file = access
        .bind(0, FileIdentity::new(location, 16, None))
        .expect("bind input");
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(tokio::runtime::Handle::current()));
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        Arc::clone(&io_spawner),
    );
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(10)),
        runtime: Arc::new(TokioFileIoRuntime::new(tokio::runtime::Handle::current()))
            as Arc<dyn FileIoRuntime>,
        io_spawner,
        range: Some(service.bind(
            FileRangeScope::for_test(1, 0, 1, 2, 0, 3).unwrap(),
            Default::default(),
            Default::default(),
        )),
    };
    let planner = Arc::new(move |_context: FileReadContext| {
        Ok(Some(PlannedInput {
            file: file.clone(),
            range: FileReadRange::bounded(0, 16).map_err(map_file_error)?,
        }))
    });
    let mut candidate = PreparedRangeCandidate::new(context, planner).expect("candidate");
    let control = candidate.control();
    let mut input = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let progress = candidate.advance(4).expect("advance candidate");
            assert!(candidate.control().retained_input_bytes() <= 4);
            if progress == ConnectorPreparationProgress::Ready {
                return candidate.take_ready().expect("ready input");
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let state = candidate.shared.lock();
        panic!(
            "candidate readiness: phase={} jobs={} reserved={} paused={}",
            match state.phase {
                Phase::New => "new",
                Phase::Planned(_) => "planned",
                Phase::Reading => "reading",
                Phase::Ready => "ready",
                Phase::Failed => "failed",
                Phase::Stopped => "stopped",
            },
            state.active_jobs,
            state.reserved_bytes,
            state.paused,
        );
    })
    .expect("physical prepared input");
    assert_eq!(input.range(), 0..4);
    assert_eq!(external.snapshot(), Some(4));
    assert_eq!(accepted.snapshot(), Some(0));
    let mut alias = input.clone();
    input.accept();
    alias.accept();
    assert_eq!(accepted.snapshot(), Some(4));
    assert_eq!(external.snapshot(), Some(4));
    assert_eq!(input.retained_backing_capacity(), 4);
    assert_eq!(candidate.control().retained_input_bytes(), 0);
    drop(candidate);
    control.wait_drained().await.expect("clean watcher exit");
    assert!(control.is_drained());
}

fn start_owned_test_watcher(shared: &Arc<Shared>, body: novarocks_fs::FileIoFuture) {
    {
        let mut state = shared.lock();
        state.active_jobs = 1;
        state.reserved_bytes = 8;
    }
    shared.install_watcher();
    shared.spawn_watcher(
        &TokioFileIoSpawner::new(tokio::runtime::Handle::current()),
        body,
    );
}

#[tokio::test]
async fn reclaim_preserves_a_real_error_and_wakes_actual_drain_waiter() {
    let shared = Shared::new();
    let original = ConnectorError::new(ConnectorErrorKind::CorruptData, "saved candidate error");
    shared.lock().failure = Some(original.clone());
    shared.lock().phase = Phase::Failed;
    let (release, gate) = tokio::sync::oneshot::channel();
    let backing = Arc::new(vec![1_u8; 8]);
    let weak = Arc::downgrade(&backing);
    start_owned_test_watcher(
        &shared,
        Box::pin(async move {
            let _ = gate.await;
            drop(backing);
        }),
    );
    shared.request_reclaim();
    let state_before = {
        let state = shared.lock();
        (
            matches!(state.phase, Phase::Failed),
            state.failure.clone(),
            state.reserved_bytes,
        )
    };
    let mut waiter = shared.wait_drained();
    let pending = futures::poll!(waiter.as_mut()).is_pending();
    let owned_before = weak.upgrade().is_some();
    let _ = release.send(());
    let outcome = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("actual join wake");
    assert_eq!(state_before, (true, Some(original), 8));
    assert!(pending && owned_before);
    outcome.expect("clean watcher exit");
    assert!(weak.upgrade().is_none());
    assert!(shared.is_drained());
}

#[tokio::test]
async fn reclaim_keeps_a_physical_error_published_after_generation_changed() {
    let shared = Shared::new();
    shared.lock().phase = Phase::Reading;
    let (release, gate) = tokio::sync::oneshot::channel();
    start_owned_test_watcher(
        &shared,
        Box::pin(async move {
            let _ = gate.await;
        }),
    );
    shared.request_reclaim();
    let original = ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "physical corruption before cancellation",
    );
    shared.publish_job(0, Err(original.clone()));
    let state_before = {
        let state = shared.lock();
        (
            matches!(state.phase, Phase::Failed),
            state.failure.clone(),
            state.reserved_bytes,
        )
    };
    let not_exited = !shared.is_drained();
    let _ = release.send(());
    let outcome = tokio::time::timeout(Duration::from_secs(1), shared.wait_drained())
        .await
        .expect("real watcher join");
    assert!(not_exited);
    assert_eq!(state_before, (true, Some(original.clone()), 8));
    outcome.expect("clean watcher exit");
    assert_eq!(shared.lock().failure.as_ref(), Some(&original));
    assert_eq!(shared.lock().reserved_bytes, 0);
    assert!(shared.is_drained());
}

struct WatcherWakeCount(std::sync::atomic::AtomicUsize);
impl std::task::Wake for WatcherWakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
struct TailRelease(Option<std::sync::mpsc::Sender<()>>);
impl Drop for TailRelease {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_input_and_original_join_survive_reclaim_tail_and_cancelled_waiter() {
    use super::super::test_spawners::{CountingFileIoSpawner, route_reads_through};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("prepared-input");
    std::fs::write(&path, b"abcdefghijklmnop").expect("input");
    let location = path.to_string_lossy().to_string();
    let file = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([9; 32]),
            location.clone(),
            None,
        )
        .expect("access")
        .bind(0, FileIdentity::new(location, 16, None))
        .expect("file");
    let spawner = Arc::new(CountingFileIoSpawner {
        handle: tokio::runtime::Handle::current(),
        spawned: AtomicUsize::new(0),
    });
    let mut context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(10)),
        runtime: Arc::new(TokioFileIoRuntime::new(tokio::runtime::Handle::current())),
        io_spawner: spawner.clone(),
        range: None,
    };
    route_reads_through(&mut context, spawner.clone());
    let planner = Arc::new(move |_: FileReadContext| {
        Ok(Some(PlannedInput {
            file: file.clone(),
            range: FileReadRange::bounded(0, 16).map_err(map_file_error)?,
        }))
    });
    let mut candidate = PreparedRangeCandidate::new(context, planner).expect("candidate");
    let control = candidate.control();
    let had_real_input = Arc::new(AtomicBool::new(false));
    let weak = Arc::downgrade(&candidate.shared);
    let observed = had_real_input.clone();
    *candidate.shared.before_result_publication.lock().unwrap() = Some(Arc::new(move |ok| {
        observed.store(ok, Ordering::SeqCst);
        weak.upgrade().expect("original owner").request_reclaim();
    }));
    let entered = Arc::new(Notify::new());
    let entered_hook = entered.clone();
    let (release, gate) = std::sync::mpsc::channel();
    let gate = Mutex::new(gate);
    let release = TailRelease(Some(release));
    *candidate.shared.before_watcher_return.lock().unwrap() = Some(Arc::new(move || {
        entered_hook.notify_one();
        let _ = gate.lock().unwrap().recv();
    }));
    candidate.advance(4).expect("plan");
    candidate.advance(4).expect("dispatch");
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .expect("actual result tail");
    let calls_before = spawner.spawned.load(Ordering::SeqCst);
    let bytes_before = control.retained_input_bytes();
    let jobs_before = candidate.shared.lock().active_jobs;
    let progress = candidate
        .advance(4)
        .expect("cannot rearm original live join");
    let calls_after = spawner.spawned.load(Ordering::SeqCst);
    control.request_stop();
    let wake_one = Arc::new(WatcherWakeCount(AtomicUsize::new(0)));
    let wake_two = Arc::new(WatcherWakeCount(AtomicUsize::new(0)));
    let one = std::task::Waker::from(wake_one);
    let two = std::task::Waker::from(wake_two.clone());
    let mut cancelled = control.wait_drained();
    let mut survivor = control.wait_drained();
    let first_pending = cancelled
        .as_mut()
        .poll(&mut std::task::Context::from_waker(&one))
        .is_pending();
    let second_pending = survivor
        .as_mut()
        .poll(&mut std::task::Context::from_waker(&two))
        .is_pending();
    drop(cancelled);
    let mut late = control.wait_drained();
    let late_pending = futures::poll!(late.as_mut()).is_pending();
    let physical_pending = !control.is_drained();
    drop(release);
    tokio::time::timeout(Duration::from_secs(10), async {
        while wake_two.0.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the original join metadata wake reaches the surviving registered waiter");
    let (survivor_exit, late_exit) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(survivor, late)
    })
    .await
    .expect("same original join wakes all remaining waiters");
    assert!(had_real_input.load(Ordering::SeqCst));
    assert_eq!((bytes_before, jobs_before), (4, 1));
    assert_eq!(calls_before, calls_after);
    assert_eq!(progress, ConnectorPreparationProgress::Pending);
    assert!(first_pending && second_pending && late_pending && physical_pending);
    survivor_exit.expect("clean watcher exit");
    late_exit.expect("clean watcher exit");
    assert!(control.is_drained());
    assert_eq!(control.retained_input_bytes(), 0);
    assert_eq!(candidate.shared.lock().active_jobs, 0);
}

#[tokio::test]
async fn a_stopped_read_ahead_drains_while_its_background_file_read_is_held() {
    use super::super::test_spawners::{GatedFileIoSpawner, route_reads_through};
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("prepared-input");
    std::fs::write(&path, b"abcdefghijklmnop").expect("input");
    let location = path.to_string_lossy().to_string();
    let file = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([9; 32]),
            location.clone(),
            None,
        )
        .expect("access")
        .bind(0, FileIdentity::new(location, 16, None))
        .expect("file");
    let handle = tokio::runtime::Handle::current();
    let watcher_spawner = Arc::new(TokioFileIoSpawner::new(handle.clone()));
    let mut context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(60)),
        runtime: Arc::new(TokioFileIoRuntime::new(handle.clone())),
        io_spawner: watcher_spawner.clone(),
        range: None,
    };
    // Only the file read is held; the watcher itself runs.
    let held = GatedFileIoSpawner::closed(handle);
    let service = route_reads_through(&mut context, held.clone());
    context.io_spawner = watcher_spawner;
    let planner = Arc::new(move |_: FileReadContext| {
        Ok(Some(PlannedInput {
            file: file.clone(),
            range: FileReadRange::bounded(0, 16).map_err(map_file_error)?,
        }))
    });
    let mut candidate = PreparedRangeCandidate::new(context, planner).expect("candidate");
    let control = candidate.control();
    candidate.advance(16).expect("plan");
    candidate.advance(16).expect("dispatch");
    tokio::time::timeout(Duration::from_secs(10), async {
        while held.started() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the file read is dispatched");
    assert!(!control.is_drained());

    control.request_stop();
    tokio::time::timeout(Duration::from_secs(10), control.wait_drained())
        .await
        .expect("the read-ahead ends without the held file read")
        .expect("the stop is not an exit error");
    assert!(control.is_drained());
    let mut background = Box::pin(service.drain());
    assert!(
        futures::poll!(background.as_mut()).is_pending(),
        "the file read is still held"
    );
    held.release(1);
    let _ = tokio::time::timeout(Duration::from_secs(10), background)
        .await
        .expect("the released file read ends");
}

fn watcher_failure(error: &ConnectorError) -> &PreparationWatcherFailure {
    std::error::Error::source(error)
        .and_then(std::error::Error::source)
        .and_then(|source| source.downcast_ref())
        .expect("the original watcher failure")
}

#[tokio::test]
async fn watcher_join_panic_is_an_exit_with_the_original_error() {
    let shared = Shared::new();
    let weak = Arc::downgrade(&shared);
    start_owned_test_watcher(
        &shared,
        Box::pin(async move {
            panic!("read-ahead body failed");
        }),
    );
    let error = tokio::time::timeout(Duration::from_secs(1), shared.wait_drained())
        .await
        .expect("join observation")
        .expect_err("a panicked watcher reports its error");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert!(
        matches!(watcher_failure(&error), PreparationWatcherFailure::Join(join) if join.is_panic())
    );
    assert!(
        error.to_string().contains("read-ahead body failed"),
        "{error}"
    );
    assert!(shared.is_drained());
    assert_eq!(shared.retained_input_bytes(), 0);
    assert_eq!(shared.wait_drained().await, Err(error));
    drop(shared);
    assert!(weak.upgrade().is_none(), "a failed exit retains no owner");
}

#[tokio::test]
async fn watcher_cancelled_by_its_runtime_is_an_exit_with_a_cancellation() {
    let shared = Shared::new();
    start_owned_test_watcher(&shared, Box::pin(std::future::pending()));
    match &mut shared.watcher_lock().watcher {
        Watcher::Running(task) => task.abort(),
        _ => panic!("the watcher was started"),
    }
    let error = tokio::time::timeout(Duration::from_secs(1), shared.wait_drained())
        .await
        .expect("join observation")
        .expect_err("a cancelled watcher reports its error");
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(
        error.failure_fact().evidence(),
        FailureEvidence::Originating,
        "no stop of the read-ahead cancels its watcher"
    );
    assert!(shared.is_drained());
}

#[tokio::test]
async fn a_retired_candidate_leaves_its_exit_error_with_the_group() {
    let group = SuccessorPreparationGroup::new();
    let failed = Shared::new();
    start_owned_test_watcher(
        &failed,
        Box::pin(async move {
            panic!("retired body failed");
        }),
    );
    let original = failed.wait_drained().await.expect_err("panicked watcher");
    group.add(failed);
    group.add(Shared::new());
    assert_eq!(group.controls().len(), 1);
    assert_eq!(group.wait_drained().await, Err(original));
}

#[test]
fn an_observed_stop_never_hides_another_exit_error() {
    let stopped = ConnectorError::observed_cancellation("stopped");
    let cancelled = ConnectorError::new(ConnectorErrorKind::Cancelled, "cancelled");
    let corrupt = ConnectorError::new(ConnectorErrorKind::CorruptData, "corrupt");
    let internal = ConnectorError::new(ConnectorErrorKind::Internal, "internal");
    assert_eq!(first_exit_error([Ok(()), Ok(())]), Ok(()));
    assert_eq!(
        first_exit_error([Err(stopped.clone()), Err(corrupt.clone()), Err(internal)]),
        Err(corrupt.clone())
    );
    assert_eq!(
        first_exit_error([Err(cancelled.clone()), Err(corrupt)]),
        Err(cancelled),
        "a cancellation nobody asked for is an error like the rest"
    );
    assert_eq!(
        first_exit_error([Ok(()), Err(stopped.clone())]),
        Err(stopped)
    );
}

struct RejectWatcherSpawner {
    panics: bool,
}
impl FileIoSpawner for RejectWatcherSpawner {
    fn spawn(&self, task: novarocks_fs::FileIoFuture) -> novarocks_fs::FileResult<FileIoJob> {
        drop(task);
        assert!(!self.panics, "watcher spawner failed");
        Err(novarocks_fs::FileError::new(
            novarocks_fs::FileErrorKind::ResourceExhausted,
            "watcher rejected",
        ))
    }
}
#[tokio::test]
async fn watcher_spawn_preserves_the_original_failure_and_exit() {
    for panics in [false, true] {
        let shared = Shared::new();
        {
            let mut state = shared.lock();
            state.active_jobs = 1;
            state.reserved_bytes = 8;
            state.phase = Phase::Reading;
        }
        shared.install_watcher();
        let input = Arc::new(vec![4_u8; 8]);
        let weak = Arc::downgrade(&input);
        shared.spawn_watcher(
            &RejectWatcherSpawner { panics },
            Box::pin(async move {
                drop(input);
            }),
        );
        let outcome = shared.wait_drained().await;
        if panics {
            let error = outcome.expect_err("a panicking spawner reports its error");
            assert!(matches!(
                watcher_failure(&error),
                PreparationWatcherFailure::SpawnPanicked(detail)
                    if detail == "watcher spawner failed"
            ));
        } else {
            // A refused spawn is the candidate's own failure, delivered to
            // the read that asks for the input.
            outcome.expect("a refused watcher never ran");
            let failure = shared.lock().failure.clone().expect("refused spawn");
            assert_eq!(failure.kind(), ConnectorErrorKind::ResourceExhausted);
        }
        assert!(shared.is_drained());
        assert_eq!(shared.lock().reserved_bytes, 0);
        assert!(weak.upgrade().is_none());
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_and_reclaim_between_result_observation_and_commit_do_not_resurrect_real_input() {
    use super::super::test_spawners::{CountingFileIoSpawner, route_reads_through};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    for stop in [false, true] {
        let directory = tempfile::tempdir().expect("real input directory");
        let path = directory.path().join("publication-input");
        std::fs::write(&path, b"abcdefghijklmnop").expect("actual input");
        let location = path.to_string_lossy().to_string();
        let file = FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([11; 32]),
                location.clone(),
                None,
            )
            .expect("access")
            .bind(0, FileIdentity::new(location, 16, None))
            .expect("file");
        let spawner = Arc::new(CountingFileIoSpawner {
            handle: tokio::runtime::Handle::current(),
            spawned: AtomicUsize::new(0),
        });
        let mut context = FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: Some(Instant::now() + Duration::from_secs(10)),
            runtime: Arc::new(TokioFileIoRuntime::new(tokio::runtime::Handle::current())),
            io_spawner: spawner.clone(),
            range: None,
        };
        route_reads_through(&mut context, spawner);
        let planner = Arc::new(move |_: FileReadContext| {
            Ok(Some(PlannedInput {
                file: file.clone(),
                range: FileReadRange::bounded(0, 16).map_err(map_file_error)?,
            }))
        });
        let mut candidate = PreparedRangeCandidate::new(context, planner).expect("candidate");
        let control = candidate.control();
        let (transaction_send, transaction_entered) = std::sync::mpsc::channel();
        let (transaction_release, transaction_gate) = std::sync::mpsc::channel();
        let transaction_release = TailRelease(Some(transaction_release));
        let transaction_gate = Mutex::new(transaction_gate);
        *candidate.shared.before_result_transaction.lock().unwrap() =
            Some(Arc::new(move |observed_current| {
                let _ = transaction_send.send(observed_current);
                let _ = transaction_gate.lock().unwrap().recv();
            }));
        let (drop_send, drop_entered) = std::sync::mpsc::channel();
        let (drop_release, drop_gate) = std::sync::mpsc::channel();
        let drop_release = TailRelease(Some(drop_release));
        let drop_gate = Mutex::new(drop_gate);
        let original = Arc::downgrade(&candidate.shared);
        *candidate.shared.before_unused_input_drop.lock().unwrap() = Some(Arc::new(move |input| {
            let owner = original.upgrade().expect("original shared role");
            let state_available = owner.state.try_lock().is_ok();
            let _ = drop_send.send((
                input.range(),
                input.retained_backing_capacity(),
                state_available,
            ));
            let _ = drop_gate.lock().unwrap().recv();
        }));
        let input_drop_returned = Arc::new(AtomicBool::new(false));
        let retired = input_drop_returned.clone();
        *candidate.shared.after_unused_input_drop.lock().unwrap() = Some(Arc::new(move || {
            // This marker is emitted only after the real PreparedFileInput
            // Drop statement returned, never from a stop or counter change.
            retired.store(true, Ordering::SeqCst);
        }));
        let (tail_send, tail_entered) = std::sync::mpsc::channel();
        let (tail_release, tail_gate) = std::sync::mpsc::channel();
        let tail_release = TailRelease(Some(tail_release));
        let tail_gate = Mutex::new(tail_gate);
        *candidate.shared.before_watcher_return.lock().unwrap() = Some(Arc::new(move || {
            let _ = tail_send.send(());
            let _ = tail_gate.lock().unwrap().recv();
        }));
        candidate.advance(4).expect("actual planner");
        candidate.advance(4).expect("actual dispatch");
        let observed_current = transaction_entered
            .recv_timeout(Duration::from_secs(10))
            .expect("real result transaction gate");
        if stop {
            control.request_stop();
        } else {
            control.request_reclaim();
        }
        drop(transaction_release);
        let (range, capacity, state_available) = drop_entered
            .recv_timeout(Duration::from_secs(10))
            .expect("stale real input retirement");
        let before_drop = {
            let state = candidate.shared.lock();
            (
                state.ready_input.is_none(),
                state.failure.is_none(),
                matches!(state.phase, Phase::Stopped),
                matches!(state.phase, Phase::New),
                state.active_jobs,
                state.reserved_bytes,
            )
        };
        let drop_had_not_returned = !input_drop_returned.load(Ordering::SeqCst);
        let mut waiter = control.wait_drained();
        let pending_before_drop = futures::poll!(waiter.as_mut()).is_pending();
        drop(drop_release);
        tail_entered
            .recv_timeout(Duration::from_secs(10))
            .expect("actual drop returned before original tail");
        let actual_drop_returned = input_drop_returned.load(Ordering::SeqCst);
        let pending_at_tail = futures::poll!(waiter.as_mut()).is_pending();
        let tail_responsibility = {
            let state = candidate.shared.lock();
            (
                state.active_jobs,
                state.reserved_bytes,
                state.ready_input.is_none(),
            )
        };
        control.request_stop();
        drop(tail_release);
        let outcome = tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .expect("same original join");
        assert!(
            observed_current,
            "the earlier observation genuinely preceded stop/reclaim"
        );
        assert_eq!((range, capacity, state_available), (0..4, 4, true));
        assert_eq!(before_drop, (true, true, stop, !stop, 1, 4));
        assert!(drop_had_not_returned && pending_before_drop);
        assert!(actual_drop_returned && pending_at_tail);
        assert_eq!(tail_responsibility, (1, 4, true));
        outcome.expect("clean watcher exit");
        assert!(
            candidate
                .take_ready()
                .expect("stopped result has no error")
                .is_none()
        );
        assert_eq!(control.retained_input_bytes(), 0);
        assert!(control.is_drained());
    }
}
