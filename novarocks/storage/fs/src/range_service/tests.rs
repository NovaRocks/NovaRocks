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

use super::*;
use crate::{FileIdentity, FileIoFuture, FileIoJob, FsAccessResolver};
use novarocks_connector_types::{ConnectorError, StorageAccessDomainId};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::runtime::Handle;
use tokio::sync::{Notify, Semaphore};

pub(crate) struct GateSpawner {
    permits: Arc<Semaphore>,
    started: AtomicUsize,
    dispatched: Notify,
}

impl GateSpawner {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(0)),
            started: AtomicUsize::new(0),
            dispatched: Notify::new(),
        })
    }
    pub(crate) fn release(&self, count: usize) {
        self.permits.add_permits(count);
    }
    pub(crate) fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }
}

impl FileIoSpawner for GateSpawner {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.dispatched.notify_one();
        let permits = Arc::clone(&self.permits);
        Ok(FileIoJob::new(tokio::spawn(async move {
            let permit = permits.acquire_owned().await.expect("gate open");
            permit.forget();
            task.await;
        })))
    }
}

fn fixture() -> (tempfile::TempDir, BoundFile) {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("range.parquet");
    std::fs::write(&path, b"abcdefghijklmnop").expect("fixture");
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([7; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access");
    let file = access
        .bind(0, FileIdentity::new(path.to_string_lossy(), 16, None))
        .expect("bound file");
    (dir, file)
}

fn scope(query: i64, source: i64) -> FileRangeScope {
    FileRangeScope::for_test(query, 0, 1, source, 0, 1).expect("scope")
}

fn range(offset: u64, length: u64) -> FileReadRange {
    FileReadRange::bounded(offset, length).expect("range")
}

thread_local! {
    static RANGE_OWNER: std::cell::Cell<&'static str> = const { std::cell::Cell::new("outside") };
}

fn with_range_owner<T>(owner: &'static str, step: impl FnOnce() -> T) -> T {
    struct Restore(&'static str);
    impl Drop for Restore {
        fn drop(&mut self) {
            RANGE_OWNER.set(self.0);
        }
    }
    let _restore = Restore(RANGE_OWNER.replace(owner));
    step()
}

type RangeOwnerTrace = Arc<Mutex<Vec<(&'static str, &'static str)>>>;

fn observe_range(
    trace: RangeOwnerTrace,
    owner: &'static str,
) -> impl Fn(&mut dyn FnMut()) + Send + Sync + 'static {
    move |step| {
        trace.lock().unwrap().push((RANGE_OWNER.get(), owner));
        with_range_owner(owner, step);
    }
}

#[derive(Debug)]
enum ObservedIoAction {
    DropBeforePoll(&'static str),
    Run(&'static str),
}

struct ObservedIoSpawner {
    trace: RangeOwnerTrace,
    jobs: tokio::sync::mpsc::UnboundedSender<oneshot::Sender<ObservedIoAction>>,
}

impl FileIoSpawner for ObservedIoSpawner {
    fn spawn(&self, mut task: FileIoFuture) -> FileResult<FileIoJob> {
        assert_eq!(RANGE_OWNER.get(), "service");
        let (action, next) = oneshot::channel();
        self.jobs.send(action).expect("test retains the dispatcher");
        let trace = self.trace.clone();
        Ok(FileIoJob::new(tokio::spawn(async move {
            match next.await.expect("test directs every admitted job") {
                ObservedIoAction::DropBeforePoll(owner) => {
                    let before = trace.lock().unwrap().len();
                    drop(task);
                    let observed = trace.lock().unwrap()[before..].first().copied();
                    assert_eq!(observed, Some(("outside", owner)));
                    assert_eq!(RANGE_OWNER.get(), "outside");
                }
                ObservedIoAction::Run(owner) => {
                    std::future::poll_fn(|cx| {
                        let before = trace.lock().unwrap().len();
                        let progress = task.as_mut().poll(cx);
                        assert_eq!(&trace.lock().unwrap()[before..], &[("outside", owner)]);
                        assert_eq!(RANGE_OWNER.get(), "outside");
                        progress
                    })
                    .await;
                }
            }
        })))
    }
}

#[tokio::test]
async fn m03a_file_range_keeps_its_owner_across_queue_and_never_polled_exit() {
    #[derive(Default)]
    struct ExitTrace(Mutex<Vec<(&'static str, &'static str)>>);
    struct Hold(Arc<ExitTrace>);
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0
                .0
                .lock()
                .unwrap()
                .push(("retained-drop", RANGE_OWNER.get()));
        }
    }

    let (_dir, file) = fixture();
    let trace = RangeOwnerTrace::default();
    let (jobs, mut originals) = tokio::sync::mpsc::unbounded_channel();
    let one = NonZeroUsize::new(1).unwrap();
    let service = FileRangeService::new_observed(
        one,
        one,
        one,
        Arc::new(ObservedIoSpawner {
            trace: trace.clone(),
            jobs,
        }),
        ConnectorWorkObservation::new(observe_range(trace.clone(), "service")),
    );
    let a = ConnectorWorkObservation::new(observe_range(trace.clone(), "query-a"));
    let b = ConnectorWorkObservation::new(observe_range(trace.clone(), "query-b"));
    let mut first = service
        .bind(scope(1, 1), a, Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("first physical operation");
    let first_job = originals.try_recv().expect("first physical slot");
    let before_queue = trace.lock().unwrap().len();
    let mut second = with_range_owner("query-a", || {
        service
            .bind(scope(2, 1), b, Default::default())
            .start(
                FileRangeClass::Demand,
                file,
                range(4, 4),
                FileCancellation::new(),
            )
            .expect("second operation enters the queue")
    });
    assert_eq!(RANGE_OWNER.get(), "outside");
    assert!(trace.lock().unwrap()[before_queue..].contains(&("query-a", "query-b")));
    assert!(
        originals.try_recv().is_err(),
        "A still owns the only physical slot"
    );

    let exits = Arc::new(ExitTrace::default());
    first.retain_until_exit(Box::new(Hold(exits.clone())));
    second.retain_until_exit(Box::new(Hold(exits.clone())));
    first.request_stop();
    assert!(first.result_ready().await.is_err());
    assert!(futures::poll!(std::pin::pin!(first.drained())).is_pending());
    assert!(exits.0.lock().unwrap().is_empty());

    first_job
        .send(ObservedIoAction::DropBeforePoll("query-a"))
        .expect("drop the admitted job before its first body poll");
    first.drained().await.expect("first physical exit");
    assert_eq!(&*exits.0.lock().unwrap(), &[("retained-drop", "query-a")],);

    originals
        .recv()
        .await
        .expect("second physical slot")
        .send(ObservedIoAction::Run("query-b"))
        .expect("run the queued query");
    assert_eq!(
        second.result_ready().await.expect("second bytes").as_ref(),
        b"efgh"
    );
    second.drained().await.expect("second physical exit");
    assert_eq!(
        exits.0.lock().unwrap().last(),
        Some(&("retained-drop", "query-b"))
    );
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn m03b_range_denial_before_admission_creates_no_io_or_exit_obligation() {
    use novarocks_connector_types::ConnectorErrorKind;

    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let one = NonZeroUsize::new(1).unwrap();
    let service = FileRangeService::new(one, one, one, spawner.clone());
    let original = ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "range Work full");
    let refusal = original.clone();
    let delivery = ConnectorWorkDelivery::new(
        move |_| Err(refusal.clone()),
        |_, step| {
            step();
            Ok(())
        },
    );

    let source = service.bind(scope(1, 1), Default::default(), delivery);
    let error = source
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .err()
        .expect("original Work refusal");
    assert_eq!(ConnectorError::from(&error), original);
    assert_eq!(spawner.started(), 0);
}

#[tokio::test]
async fn m03b_range_denial_on_physical_poll_reports_exact_error_and_drains() {
    use novarocks_connector_types::ConnectorErrorKind;

    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let one = NonZeroUsize::new(1).unwrap();
    let service = FileRangeService::new(one, one, one, spawner.clone());
    let original = ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "range poll Work full",
    );
    let refusal = original.clone();
    let refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::clone(&refused);
    let delivery = ConnectorWorkDelivery::new(
        move |step| {
            if gate.load(Ordering::Acquire) {
                // Let the real producer run, then reject its retained outcome.
                step();
                Err(refusal.clone())
            } else {
                step();
                Ok(())
            }
        },
        |_, step| {
            step();
            Ok(())
        },
    );

    let source = service.bind(scope(1, 1), Default::default(), delivery);
    let mut request = source
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("original slot and job");
    assert_eq!(spawner.started(), 1);
    refused.store(true, Ordering::Release);
    spawner.release(1);
    let error = request
        .result_ready()
        .await
        .expect_err("no unaccepted bytes");
    assert_eq!(ConnectorError::from(&error), original);
    request
        .drained()
        .await
        .expect("original physical exit succeeds");
    service.drain().await.expect("physical slot released");
}

#[tokio::test]
async fn drain_registers_wakeup_before_last_request_exits() {
    let (_dir, file) = fixture();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        GateSpawner::new(),
    );
    service.state.lock().expect("state").requests.insert(
        7,
        RequestState {
            scope: scope(1, 1),
            class: FileRangeClass::Demand,
            paused: false,
            file,
            cancellation: FileCancellation::new(),
            work: RequestWork::Read {
                pending: VecDeque::new(),
                completed: Vec::new(),
                receipt: Default::default(),
                expected_length: 0,
                result: None,
            },
            active: 0,
            failed: false,
            exit: None,
            observation: Default::default(),
            delivery: Default::default(),
            holds: Vec::new(),
        },
    );
    let mut removed = false;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        service.wait_requests_empty(|| {
            if !removed {
                removed = true;
                service.state.lock().expect("state").requests.remove(&7);
                service.changed.notify_waiters();
            }
        }),
    )
    .await
    .expect("last-exit notification cannot be lost")
    .expect("drain wait");
    assert!(removed);
}

#[tokio::test]
async fn dropped_waits_for_the_result_and_the_exit_can_be_resumed() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        spawner.clone(),
    );
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("admitted");

    // A waiter gives up before the segment ran: nothing is lost.
    let gave_up =
        tokio::time::timeout(std::time::Duration::from_millis(20), request.result_ready()).await;
    assert!(gave_up.is_err(), "the gated segment has not run yet");
    let gave_up =
        tokio::time::timeout(std::time::Duration::from_millis(20), request.drained()).await;
    assert!(gave_up.is_err());

    spawner.release(1);
    assert_eq!(
        &request.result_ready().await.expect("the same result")[..],
        b"abcd"
    );
    request.drained().await.expect("the same exit");
    assert_eq!(spawner.started(), 1, "waiting again never re-reads");
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn a_stat_waits_for_the_window_a_read_holds_and_then_reports_the_size() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    let mut read = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("read admitted");
    let mut stat = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .stat_wait(file, FileCancellation::new())
        .await
        .expect("stat admitted");
    assert_eq!(
        spawner.started(),
        1,
        "the stat queues behind the read holding the only slot"
    );

    spawner.release(1);
    read.result_ready().await.expect("read bytes");
    read.drained().await.expect("read exit");
    spawner.release(1);
    assert_eq!(stat.size_ready().await.expect("stat size"), 16);
    stat.drained().await.expect("stat exit");
    assert_eq!(spawner.started(), 2);
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn a_stopped_queued_stat_reports_cancellation_and_exits() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    let mut read = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("read admitted");
    let FileStatStart::Started(mut stat) = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .try_stat(file, FileCancellation::new())
        .expect("stat admission")
    else {
        panic!("room for the stat");
    };
    stat.request_stop();
    let error = stat.size_ready().await.expect_err("stopped");
    assert_eq!(error.kind(), FileErrorKind::Cancelled);
    stat.drained()
        .await
        .expect("a stat that never ran has exited");

    spawner.release(1);
    read.result_ready().await.expect("read bytes");
    read.drained().await.expect("read exit");
    assert_eq!(spawner.started(), 1, "the stopped stat never ran");
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn a_hold_outlives_its_dropped_request_until_the_physical_exit() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    let source = service.bind(scope(1, 1), Default::default(), Default::default());
    let charge = Arc::new(());
    let request = source
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("admitted");
    request.retain_until_exit(Box::new(Arc::clone(&charge)));
    assert_eq!(spawner.started(), 1);

    drop(request);
    assert_eq!(
        Arc::strong_count(&charge),
        2,
        "the stopped read's task can still hold its bytes"
    );
    spawner.release(1);
    service.drain().await.expect("physical requests drained");
    assert_eq!(
        Arc::strong_count(&charge),
        1,
        "the charge is returned by the time the exit is observed"
    );

    // A request that already exited keeps nothing it is handed.
    let source = service.bind(scope(1, 2), Default::default(), Default::default());
    let mut request = source
        .start(
            FileRangeClass::Demand,
            file,
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("admitted");
    spawner.release(1);
    assert_eq!(&request.result_ready().await.expect("read")[..], b"efgh");
    request.drained().await.expect("exit");
    request.retain_until_exit(Box::new(Arc::clone(&charge)));
    assert_eq!(Arc::strong_count(&charge), 1);
    drop(request);
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn cancellation_releases_the_waiter_before_the_physical_slot() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    let stop = FileCancellation::new();
    let source = service.bind(scope(1, 1), Default::default(), Default::default());
    let mut request = source
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            stop.clone(),
        )
        .expect("admitted");
    assert_eq!(spawner.started(), 1);

    stop.cancel();
    assert_eq!(
        request.result_ready().await.expect_err("stopped").kind(),
        FileErrorKind::Cancelled
    );
    match source.try_start(
        FileRangeClass::Demand,
        file.clone(),
        range(4, 4),
        stop.clone(),
    ) {
        Err(error) => assert_eq!(error.kind(), FileErrorKind::Cancelled),
        Ok(_) => panic!("a sealed source admits no request"),
    }
    let refused = source
        .stat_wait(file, stop.clone())
        .await
        .err()
        .expect("a sealed source admits no stat");
    assert_eq!(refused.kind(), FileErrorKind::Cancelled);

    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), request.drained())
            .await
            .is_err(),
        "the stopped read still holds its physical task"
    );
    assert_eq!(service.state.lock().expect("state").active, 1);

    spawner.release(1);
    request.drained().await.expect("request exit");
    {
        let state = service.state.lock().expect("state");
        assert_eq!(state.active, 0, "the window slot is released exactly once");
        assert!(state.source_active.is_empty());
        assert!(state.requests.is_empty());
    }
    assert_eq!(spawner.started(), 1, "a sealed source dispatches nothing");
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn a_request_waiting_for_room_ends_on_cancellation() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        spawner.clone(),
    );
    // Another source holds the only slot and the only queue entry.
    let other = service.bind(scope(1, 2), Default::default(), Default::default());
    let mut running = other
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("running");
    let mut queued = other
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("queued");

    let stop = FileCancellation::new();
    let source = service.bind(scope(1, 1), Default::default(), Default::default());
    let waiting = tokio::spawn({
        let file = file.clone();
        let cancellation = stop.clone();
        async move {
            source
                .start_wait(file, range(8, 4), cancellation)
                .await
                .map(drop)
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while service.demand_waiters.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the waiting request is already the source's operation");

    stop.cancel();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
        .await
        .expect("the seal ends the wait for room")
        .expect("waiting task");
    assert_eq!(
        outcome.expect_err("sealed").kind(),
        FileErrorKind::Cancelled
    );

    spawner.release(2);
    running
        .result_ready()
        .await
        .expect("other source unaffected");
    queued
        .result_ready()
        .await
        .expect("other source unaffected");
    running.drained().await.expect("running exit");
    queued.drained().await.expect("queued exit");
    assert_eq!(spawner.started(), 2, "the refused request never ran");
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn range_target_refusal_precedes_segment_dispatch() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    let delivery = ConnectorWorkDelivery::new(
        |step| {
            step();
            Ok(())
        },
        |layout, _| {
            assert_eq!(layout, Layout::array::<u8>(8).unwrap());
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "original source refused the range backing",
            ))
        },
    );
    let range_source = service.bind(scope(1, 1), Default::default(), delivery);
    let error = range_source
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 8),
            FileCancellation::new(),
        )
        .err()
        .expect("the backing refusal must prevent range dispatch");
    assert_eq!(error.kind(), FileErrorKind::ResourceExhausted);
    assert!(error.delivery_cause().is_some());
    assert_eq!(spawner.started(), 0);
}

#[tokio::test]
async fn each_source_of_a_task_closes_on_its_own() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        spawner.clone(),
    );
    // Two scan nodes of one Task: one query, two sources.
    let first_stop = FileCancellation::new();
    let first = service.bind(scope(1, 1), Default::default(), Default::default());
    let second = service.bind(scope(1, 2), Default::default(), Default::default());
    let mut first_read = first
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            first_stop.clone(),
        )
        .expect("first source read");
    let mut second_read = second
        .start(
            FileRangeClass::Demand,
            file,
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("second source read");
    assert_eq!(spawner.started(), 2);

    first_stop.cancel();
    spawner.release(2);
    assert_eq!(
        first_read
            .result_ready()
            .await
            .expect_err("first source closed")
            .kind(),
        FileErrorKind::Cancelled
    );
    assert_eq!(
        &second_read
            .result_ready()
            .await
            .expect("the other source still reads")[..],
        b"efgh"
    );
    second_read.drained().await.expect("second read exit");
    first_read.drained().await.expect("first read exit");
    service.drain().await.expect("service drain");
}

#[test]
fn runtime_drops_unpolled_read_and_releases_its_physical_slot() {
    let (_dir, file) = fixture();
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let one = NonZeroUsize::new(1).unwrap();
    let service = FileRangeService::new(
        one,
        one,
        one,
        Arc::new(crate::TokioFileIoSpawner::new(io.handle().clone())),
    );
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .unwrap();
    assert_eq!(service.state.lock().unwrap().active, 1);
    drop(io);
    assert_eq!(
        futures::executor::block_on(request.result_ready())
            .unwrap_err()
            .kind(),
        FileErrorKind::Internal
    );
    futures::executor::block_on(request.drained()).unwrap();
    let state = service.state.lock().unwrap();
    assert_eq!(state.active, 0);
    assert!(state.requests.is_empty());
}

#[tokio::test]
async fn prepared_middle_span_dispatches_only_two_missing_segments() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let present = PreparedFileInput::new(&file, 4, BytesMut::from(&b"efgh"[..]))
        .expect("prepared middle span");
    let delivery = ConnectorWorkDelivery::new(
        |step| {
            step();
            Ok(())
        },
        |_, step| {
            step();
            Ok(())
        },
    );
    let mut request = match service
        .bind(scope(1, 1), Default::default(), delivery)
        .try_start_with_present(
            FileRangeClass::Demand,
            file,
            range(0, 12),
            FileCancellation::new(),
            Some(present),
        )
        .expect("range request")
    {
        FileRangeStart::Started(request) => request,
        FileRangeStart::Deferred => panic!("unexpected defer"),
    };
    assert_eq!(request.partial_copy_bytes(), 4);
    assert_eq!(request.missing_bytes(), 8);
    assert_eq!(spawner.started(), 2);
    let middle = {
        let state = service.state.lock().expect("range state");
        let RequestWork::Read { completed, .. } = &state.requests[&request.id].work else {
            panic!("the range must retain its prepared middle segment");
        };
        completed[1]
            .as_ref()
            .expect("prepared middle segment")
            .as_ptr()
    };
    spawner.release(2);
    let result = request.result_ready().await.expect("filled input");
    assert_eq!(result, b"abcdefghijkl"[..]);
    let alias = result.slice(4..8);
    assert_eq!(
        alias.as_ptr(),
        middle,
        "final publication reunites the original backing"
    );
    drop(result);
    assert_eq!(alias, b"efgh"[..]);
    request.drained().await.expect("actual exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn prefetch_result_carries_owned_backing_capacity_and_exact_identity() {
    let (_dir, file) = fixture();
    let external = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let physical = novarocks_connector_api::connector::ConnectorIoBytes::default()
        .child_with_read_sources(Default::default(), external.clone());
    let file = file
        .access()
        .clone()
        .with_physical_read_bytes(Some(&physical))
        .bind(0, file.identity().clone())
        .unwrap();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        Arc::new(crate::TokioFileIoSpawner::new(Handle::current())),
    );
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Prefetch,
            file.clone(),
            range(2, 7),
            FileCancellation::new(),
        )
        .expect("prefetch");
    let mut input = request.prepared_input_ready().await.expect("owned input");
    assert_eq!(external.snapshot(), Some(7));
    assert_eq!(physical.snapshot(), Some(0));
    let mut alias = input.clone();
    alias.accept();
    assert_eq!(physical.snapshot(), Some(0));
    input.accept();
    input.accept();
    assert_eq!(physical.snapshot(), Some(7));
    assert_eq!(external.snapshot(), Some(7));
    assert_eq!(input.range(), 2..9);
    assert_eq!(input.retained_backing_capacity(), 7);
    assert_eq!(input.access_domain(), file.access_domain());
    assert_eq!(input.identity(), file.identity());
    request.drained().await.expect("physical exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn prepared_input_rejects_other_domain_or_file_identity() {
    let (_dir, file) = fixture();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        GateSpawner::new(),
    );
    let same_path = file.identity().path().to_owned();
    let other_domain = FsAccessResolver::new()
        .resolve_location(StorageAccessDomainId::from_bytes([8; 32]), &same_path, None)
        .expect("other access")
        .bind(0, file.identity().clone())
        .expect("other bound file");
    let other_identity = file
        .access()
        .bind(0, FileIdentity::new(&same_path, 15, None))
        .expect("other identity");
    for wrong in [other_domain, other_identity] {
        let present = PreparedFileInput::new(&wrong, 0, BytesMut::from(&b"abcd"[..]))
            .expect("prepared wrong file");
        assert!(
            service
                .bind(scope(1, 1), Default::default(), Default::default())
                .try_start_with_present(
                    FileRangeClass::Demand,
                    file.clone(),
                    range(0, 8),
                    FileCancellation::new(),
                    Some(present),
                )
                .is_err()
        );
    }
}

#[tokio::test]
async fn failed_missing_span_never_publishes_partial_input() {
    let (dir, file) = fixture();
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        Arc::new(crate::TokioFileIoSpawner::new(Handle::current())),
    );
    let present = PreparedFileInput::new(&file, 4, BytesMut::from(&b"efgh"[..]))
        .expect("prepared middle span");
    std::fs::remove_file(dir.path().join("range.parquet")).expect("remove source");
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start_wait_with_present(file, range(0, 12), FileCancellation::new(), Some(present))
        .await
        .expect("accepted request");
    assert!(request.result_ready().await.is_err());
    request.drained().await.expect("actual exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn cancelled_partial_fill_keeps_its_slot_until_physical_exit() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let present = PreparedFileInput::new(&file, 4, BytesMut::from(&b"efgh"[..]))
        .expect("prepared middle span");
    let mut partial = match service
        .bind(scope(1, 1), Default::default(), Default::default())
        .try_start_with_present(
            FileRangeClass::Demand,
            file,
            range(0, 12),
            FileCancellation::new(),
            Some(present),
        )
        .expect("partial request")
    {
        FileRangeStart::Started(request) => request,
        FileRangeStart::Deferred => panic!("unexpected defer"),
    };
    assert_eq!(spawner.started(), 1);
    partial.request_stop();
    assert_eq!(
        partial.result_ready().await.unwrap_err().kind(),
        FileErrorKind::Cancelled
    );
    assert!(futures::poll!(std::pin::pin!(partial.drained())).is_pending());
    {
        let state = service.state.lock().unwrap();
        assert_eq!(state.active, 1);
        assert_eq!(state.source_active[&scope(1, 1)], 1);
        assert!(state.demand.is_empty(), "missing tail was cancelled");
    }
    assert_eq!(spawner.started(), 1);
    spawner.release(1);
    partial.drained().await.expect("physical exit");
    assert!(service.state.lock().unwrap().source_active.is_empty());
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn stopped_range_preserves_the_first_segments_actual_read_bytes() {
    let (_dir, file) = fixture();
    let task_bytes = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let external = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let scan = task_bytes.child_with_read_sources(Default::default(), external.clone());
    let file = file
        .access()
        .clone()
        .with_physical_read_bytes(Some(&scan))
        .bind(0, file.identity().clone())
        .expect("same bound file");
    let present = PreparedFileInput::new(&file, 4, BytesMut::from(&b"efgh"[..]))
        .expect("prepared middle span");
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let mut request = match service
        .bind(scope(1, 1), Default::default(), Default::default())
        .try_start_with_present(
            FileRangeClass::Demand,
            file,
            range(0, 12),
            FileCancellation::new(),
            Some(present),
        )
        .expect("range request")
    {
        FileRangeStart::Started(request) => request,
        FileRangeStart::Deferred => panic!("unexpected defer"),
    };
    assert_eq!(spawner.started(), 1);
    spawner.release(1);
    // The one slot can dispatch another segment only after the first exits.
    while spawner.started() < 2 {
        spawner.dispatched.notified().await;
    }
    assert_eq!(task_bytes.snapshot(), Some(0));
    assert_eq!(external.snapshot(), Some(4));
    request.request_stop();
    assert!(request.result_ready().await.is_err());
    spawner.release(1);
    request.drained().await.expect("physical exit");
    assert_eq!(task_bytes.snapshot(), Some(0));
    assert_eq!(external.snapshot(), Some(4));
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn demand_overtakes_queued_prefetch_and_source_slot_waits_for_exit() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let mut first = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("first");
    assert_eq!(spawner.started(), 1);
    let mut speculative = match service
        .bind(scope(1, 2), Default::default(), Default::default())
        .try_start(
            FileRangeClass::Prefetch,
            file.clone(),
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("prefetch")
    {
        FileRangeStart::Started(request) => request,
        FileRangeStart::Deferred => panic!("unexpected defer"),
    };
    let mut later_demand = service
        .bind(scope(2, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            range(8, 4),
            FileCancellation::new(),
        )
        .expect("demand");
    spawner.release(1);
    assert_eq!(
        first.result_ready().await.expect("first bytes").as_ref(),
        b"abcd"
    );
    first.drained().await.expect("first exit");
    while spawner.started() < 2 {
        spawner.dispatched.notified().await;
    }
    {
        let state = service.state.lock().unwrap();
        assert_eq!(state.source_active[&scope(2, 1)], 1);
        assert_eq!(state.prefetch.front(), Some(&speculative.id));
    }
    assert_eq!(spawner.started(), 2);
    spawner.release(1);
    assert_eq!(
        later_demand
            .result_ready()
            .await
            .expect("demand bytes")
            .as_ref(),
        b"ijkl"
    );
    later_demand.drained().await.expect("demand exit");
    spawner.release(1);
    assert_eq!(
        speculative
            .result_ready()
            .await
            .expect("prefetch bytes")
            .as_ref(),
        b"efgh"
    );
    speculative.drained().await.expect("prefetch exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn queued_prefetch_defers_and_cancelled_active_request_keeps_slot_until_exit() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        spawner.clone(),
    );
    let mut active = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("active");
    let mut waiting = service
        .bind(scope(2, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("waiting");
    assert!(matches!(
        service
            .bind(scope(3, 1), Default::default(), Default::default())
            .try_start(
                FileRangeClass::Prefetch,
                file,
                range(8, 4),
                FileCancellation::new()
            )
            .expect("prefetch attempt"),
        FileRangeStart::Deferred
    ));
    active.request_stop();
    assert_eq!(
        spawner.started(),
        1,
        "cancellation has not released the physical slot"
    );
    spawner.release(1);
    assert_eq!(
        active
            .result_ready()
            .await
            .expect_err("cancelled read")
            .kind(),
        FileErrorKind::Cancelled
    );
    active.drained().await.expect("actual exit");
    for _ in 0..100 {
        if spawner.started() >= 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(spawner.started(), 2);
    spawner.release(1);
    assert_eq!(
        waiting
            .result_ready()
            .await
            .expect("waiting bytes")
            .as_ref(),
        b"efgh"
    );
    waiting.drained().await.expect("waiting exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn demand_rotates_queries_then_sources() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(3).unwrap(),
        spawner.clone(),
    );
    let mut q1s1 = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("first");
    let mut q1s1_next = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("same source");
    let mut q1s2 = service
        .bind(scope(1, 2), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(8, 4),
            FileCancellation::new(),
        )
        .expect("other source");
    let mut q2s1 = service
        .bind(scope(2, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            range(12, 4),
            FileCancellation::new(),
        )
        .expect("other query");
    spawner.release(1);
    assert_eq!(
        q1s1.result_ready().await.expect("first bytes").as_ref(),
        b"abcd"
    );
    q1s1.drained().await.expect("first exit");
    assert_eq!(service.state.lock().unwrap().source_active[&scope(2, 1)], 1);
    spawner.release(1);
    assert_eq!(
        q2s1.result_ready().await.expect("query rotation").as_ref(),
        b"mnop"
    );
    q2s1.drained().await.expect("query exit");
    assert_eq!(service.state.lock().unwrap().source_active[&scope(1, 2)], 1);
    spawner.release(1);
    assert_eq!(
        q1s2.result_ready().await.expect("source rotation").as_ref(),
        b"ijkl"
    );
    q1s2.drained().await.expect("source exit");
    assert_eq!(service.state.lock().unwrap().source_active[&scope(1, 1)], 1);
    spawner.release(1);
    assert_eq!(
        q1s1_next
            .result_ready()
            .await
            .expect("remaining bytes")
            .as_ref(),
        b"efgh"
    );
    q1s1_next.drained().await.expect("remaining exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn waiting_demand_blocks_new_prefetch_until_it_enters_queue() {
    let (_dir, file) = fixture();
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        spawner.clone(),
    );
    let mut first = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("active demand");
    let mut queued = service
        .bind(scope(2, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file.clone(),
            range(4, 4),
            FileCancellation::new(),
        )
        .expect("queued demand");
    let waiting_service = Arc::clone(&service);
    let waiting_file = file.clone();
    let waiting = tokio::spawn(async move {
        waiting_service
            .bind(scope(3, 1), Default::default(), Default::default())
            .start_wait(waiting_file, range(8, 4), FileCancellation::new())
            .await
    });
    for _ in 0..100 {
        if service.demand_waiters.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(service.demand_waiters.load(Ordering::SeqCst), 1);
    assert!(matches!(
        service
            .bind(scope(4, 1), Default::default(), Default::default())
            .try_start(
                FileRangeClass::Prefetch,
                file,
                range(12, 4),
                FileCancellation::new()
            )
            .expect("prefetch attempt"),
        FileRangeStart::Deferred
    ));
    spawner.release(1);
    first.result_ready().await.expect("active result");
    first.drained().await.expect("active exit");
    spawner.release(1);
    queued.result_ready().await.expect("queued result");
    queued.drained().await.expect("queued exit");
    let mut admitted = waiting
        .await
        .expect("waiter task")
        .expect("waiting demand admitted");
    spawner.release(1);
    assert_eq!(
        admitted
            .result_ready()
            .await
            .expect("waiting result")
            .as_ref(),
        b"ijkl"
    );
    admitted.drained().await.expect("waiting exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[test]
fn prefetch_submission_from_scan_cpu_does_not_need_a_caller_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("scan runtime");
    let (_dir, file) = fixture();
    let spawner: Arc<dyn FileIoSpawner> =
        Arc::new(crate::TokioFileIoSpawner::new(runtime.handle().clone()));
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        spawner,
    );
    let mut request = match service
        .bind(scope(1, 1), Default::default(), Default::default())
        .try_start(
            FileRangeClass::Prefetch,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("CPU submit")
    {
        FileRangeStart::Started(request) => request,
        FileRangeStart::Deferred => panic!("free slot should accept prefetch"),
    };
    runtime.block_on(async {
        assert_eq!(
            request.result_ready().await.expect("bytes").as_ref(),
            b"abcd"
        );
        request.drained().await.expect("actual exit");
        service.close_admission();
        service.drain().await.expect("service drain");
    });
}

#[tokio::test]
async fn adjacent_segments_rejoin_into_the_exact_backing() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("large.parquet");
    let mut output = std::fs::File::create(&path).expect("large fixture");
    output
        .set_len((SEGMENT_BYTES + 4) as u64)
        .expect("sparse fixture");
    output.write_all(b"head").expect("first bytes");
    output
        .seek(SeekFrom::Start(SEGMENT_BYTES as u64))
        .expect("tail position");
    output.write_all(b"tail").expect("last bytes");
    drop(output);
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([8; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access");
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), (SEGMENT_BYTES + 4) as u64, None),
        )
        .expect("bound file");
    let spawner: Arc<dyn FileIoSpawner> =
        Arc::new(crate::TokioFileIoSpawner::new(Handle::current()));
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner,
    );
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            FileReadRange::WholeFile,
            FileCancellation::new(),
        )
        .expect("large range");
    let bytes = request.result_ready().await.expect("exact result");
    assert_eq!(bytes.len(), SEGMENT_BYTES + 4);
    assert_eq!(&bytes[..4], b"head");
    assert_eq!(&bytes[SEGMENT_BYTES..], b"tail");
    request.drained().await.expect("segment exits");
    service.close_admission();
    service.drain().await.expect("service drain");
}

#[tokio::test]
async fn paused_prefetch_keeps_ready_segment_and_blocks_queued_segment() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("paused-large.parquet");
    std::fs::File::create(&path)
        .expect("fixture")
        .set_len((SEGMENT_BYTES + 4) as u64)
        .expect("sparse fixture");
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([18; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access");
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), (SEGMENT_BYTES + 4) as u64, None),
        )
        .expect("bound file");
    let spawner = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let mut prefetch = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Prefetch,
            file.clone(),
            FileReadRange::WholeFile,
            FileCancellation::new(),
        )
        .expect("prefetch");
    assert_eq!(spawner.started(), 1);
    let control = prefetch.control();
    control.request_pause();
    spawner.release(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let changed = service.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if service.state.lock().expect("state").active == 0 {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("first segment exits");
    assert_eq!(spawner.started(), 1, "queued segment remains paused");
    let mut demand = service
        .bind(scope(2, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            range(0, 4),
            FileCancellation::new(),
        )
        .expect("demand passes paused prefetch");
    assert_eq!(spawner.started(), 2);
    spawner.release(1);
    assert_eq!(demand.result_ready().await.expect("demand bytes").len(), 4);
    demand.drained().await.expect("demand exit");
    assert_eq!(spawner.started(), 2);
    control.request_resume();
    assert_eq!(spawner.started(), 3);
    spawner.release(1);
    assert_eq!(
        prefetch
            .result_ready()
            .await
            .expect("completed prefetch")
            .len(),
        SEGMENT_BYTES + 4
    );
    prefetch.drained().await.expect("prefetch exit");
    service.close_admission();
    service.drain().await.expect("service drain");
}

struct FailFirstSpawner {
    gate: Arc<Semaphore>,
    count: AtomicUsize,
}

impl FileIoSpawner for FailFirstSpawner {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        let first = self.count.fetch_add(1, Ordering::SeqCst) == 0;
        let gate = Arc::clone(&self.gate);
        Ok(FileIoJob::new(tokio::spawn(async move {
            if first {
                drop(task);
                return;
            }
            gate.acquire_owned().await.expect("gate").forget();
            task.await;
        })))
    }
}

#[tokio::test]
async fn first_segment_error_is_reported_before_held_sibling_exits() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("large.parquet");
    std::fs::File::create(&path)
        .expect("fixture")
        .set_len((SEGMENT_BYTES + 4) as u64)
        .expect("sparse fixture");
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([8; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access");
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), (SEGMENT_BYTES + 4) as u64, None),
        )
        .expect("bound file");
    let spawner = Arc::new(FailFirstSpawner {
        gate: Arc::new(Semaphore::new(0)),
        count: AtomicUsize::new(0),
    });
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let mut request = service
        .bind(scope(1, 1), Default::default(), Default::default())
        .start(
            FileRangeClass::Demand,
            file,
            FileReadRange::WholeFile,
            FileCancellation::new(),
        )
        .expect("large range");
    assert_eq!(
        request
            .result_ready()
            .await
            .expect_err("first error")
            .kind(),
        FileErrorKind::Internal
    );
    assert_eq!(spawner.count.load(Ordering::SeqCst), 2);
    assert_eq!(
        service.state.lock().unwrap().active,
        1,
        "held sibling still owns its physical slot"
    );
    // Closing the source after the error does not end it early: the
    // held sibling is still the source's physical work.
    spawner.gate.add_permits(1);
    request.drained().await.expect("sibling exit");
    service.drain().await.expect("physical requests drained");
    service.close_admission();
    service.drain().await.expect("service drain");
}

/// Runs each admitted job, then keeps its bytes from being reported for a
/// while. Neither the queue before a read nor this pause is read time.
struct SlowReads(std::time::Duration);
impl FileIoSpawner for SlowReads {
    fn spawn(&self, mut task: FileIoFuture) -> FileResult<FileIoJob> {
        let pause = self.0;
        Ok(FileIoJob::new(tokio::spawn(async move {
            tokio::time::sleep(pause).await;
            let mut first = true;
            std::future::poll_fn(move |cx| {
                let polled = task.as_mut().poll(cx);
                if std::mem::take(&mut first) {
                    assert!(polled.is_pending() || polled.is_ready());
                }
                polled
            })
            .await;
        })))
    }
}

#[tokio::test]
async fn read_time_enters_with_the_first_acceptance_of_its_bytes() {
    let (_dir, file) = fixture();
    let task = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let scan = task.child();
    let file = file
        .access()
        .clone()
        .with_physical_read_bytes(Some(&scan))
        .bind(0, file.identity().clone())
        .unwrap();
    let pause = std::time::Duration::from_millis(200);
    let service = FileRangeService::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        Arc::new(SlowReads(pause)),
    );
    let begin = |offset| {
        service
            .bind(scope(1, 1), Default::default(), Default::default())
            .start(
                FileRangeClass::Prefetch,
                file.clone(),
                range(offset, 4),
                FileCancellation::new(),
            )
            .expect("prefetch")
    };
    let mut abandoned = begin(0);
    let unused = abandoned.prepared_input_ready().await.expect("input");
    drop(unused);
    abandoned.drained().await.expect("exit");
    assert_eq!((task.snapshot(), task.read_nanos()), (Some(0), Some(0)));

    let mut request = begin(4);
    let mut input = request.prepared_input_ready().await.expect("input");
    request.drained().await.expect("exit");
    tokio::time::sleep(pause).await;
    assert_eq!(task.read_nanos(), Some(0), "ready input has no reader yet");
    let mut alias = input.clone();
    input.accept();
    let nanos = task.read_nanos().unwrap();
    assert!(nanos > 0);
    assert!(
        u128::from(nanos) < pause.as_nanos(),
        "neither the queue nor the idle input is read time"
    );
    input.accept();
    alias.accept();
    assert_eq!((task.snapshot(), task.read_nanos()), (Some(4), Some(nanos)));
    service.close_admission();
    service.drain().await.expect("service drain");
}
