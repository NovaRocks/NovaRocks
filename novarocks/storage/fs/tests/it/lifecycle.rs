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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0414."
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use novarocks_fs::{
    FileBytesFuture, FileCancellation, FileErrorKind, FileFormat, FileIoFuture, FileIoJob,
    FileIoRuntime, FileIoSpawner, FileProjection, FileResult, FileU64Future, open_file_reader,
};

use crate::common::Fixture;

fn open_error(request: novarocks_fs::FileReadRequest) -> novarocks_fs::FileError {
    match open_file_reader(request) {
        Ok(_) => panic!("expected file reader open to fail"),
        Err(error) => error,
    }
}

struct ControlledIo {
    runtime: tokio::runtime::Runtime,
    cancellation: FileCancellation,
    armed: AtomicBool,
    delay_ms: AtomicU64,
    calls: AtomicU64,
}

impl ControlledIo {
    fn new(cancellation: FileCancellation) -> Arc<Self> {
        Arc::new(Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("test runtime"),
            cancellation,
            armed: AtomicBool::new(false),
            delay_ms: AtomicU64::new(0),
            calls: AtomicU64::new(0),
        })
    }

    fn arm_cancel(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn set_delay(&self, delay: Duration) {
        self.delay_ms
            .store(delay.as_millis() as u64, Ordering::Release);
    }
}

impl FileIoRuntime for ControlledIo {
    fn block_on_bytes(&self, future: FileBytesFuture) -> FileResult<bytes::Bytes> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let delay = self.delay_ms.load(Ordering::Acquire);
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        if self.armed.load(Ordering::Acquire) {
            self.cancellation.cancel();
        }
        self.runtime.block_on(future)
    }

    fn block_on_u64(&self, future: FileU64Future) -> FileResult<u64> {
        self.runtime.block_on(future)
    }
}

impl FileIoSpawner for ControlledIo {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        Ok(FileIoJob::new(self.runtime.spawn(task)))
    }
}

fn install_controlled_io(request: &mut novarocks_fs::FileReadRequest) -> Arc<ControlledIo> {
    let io = ControlledIo::new(request.context.cancellation.clone());
    let runtime: Arc<dyn FileIoRuntime> = io.clone();
    let io_spawner: Arc<dyn FileIoSpawner> = io.clone();
    request.context.runtime = runtime;
    request.context.io_spawner = io_spawner;
    io
}

#[test]
fn cancelled_before_open_returns_cancelled() {
    let fixture = Fixture::parquet();
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.context.cancellation.cancel();
    assert_eq!(open_error(request).kind(), FileErrorKind::Cancelled);
}

#[test]
fn cancellation_during_metadata_io_returns_cancelled() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    let io = install_controlled_io(&mut request);
    io.arm_cancel();
    assert_eq!(open_error(request).kind(), FileErrorKind::Cancelled);
    assert!(io.calls.load(Ordering::Relaxed) > 0);
}

#[test]
fn cancellation_after_open_before_buffered_decode_returns_cancelled() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    let io = install_controlled_io(&mut request);
    let mut reader = open_file_reader(request).expect("open reader");
    // The Parquet session may already hold the next run's input at open.
    // Cancellation must still win before a buffered batch is decoded.
    io.cancellation.cancel();
    assert_eq!(
        reader
            .next_batch()
            .expect_err("cancelled before buffered decode")
            .kind(),
        FileErrorKind::Cancelled
    );
}

#[test]
fn deadline_is_checked_after_remote_io() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.context.deadline = Some(Instant::now() + Duration::from_millis(5));
    let io = install_controlled_io(&mut request);
    io.set_delay(Duration::from_millis(20));
    assert_eq!(open_error(request).kind(), FileErrorKind::DeadlineExceeded);
}

#[test]
fn close_is_idempotent() {
    let fixture = Fixture::parquet();
    let mut reader = open_file_reader(fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    ))
    .expect("open reader");
    reader.close().expect("first close");
    reader.close().expect("second close");
    assert!(reader.next_batch().expect("terminal read").is_none());
}

#[test]
fn terminal_reader_starts_no_new_io() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    let io = install_controlled_io(&mut request);
    let mut reader = open_file_reader(request).expect("open reader");
    reader.close().expect("close");
    let calls = io.calls.load(Ordering::Relaxed);
    assert!(reader.next_batch().expect("terminal read").is_none());
    assert!(
        reader
            .next_batch()
            .expect("repeated terminal read")
            .is_none()
    );
    assert_eq!(io.calls.load(Ordering::Relaxed), calls);
}

use novarocks_connector_api::connector::ConnectorRequestContext;

use novarocks_resource_api::stop::StopSource;

#[tokio::test]
async fn explicit_stop_takes_precedence_over_an_elapsed_file_deadline() {
    let file = FileCancellation::new().with_deadline(Some(Instant::now()));
    file.cancel();
    assert_eq!(file.ended().await.kind(), FileErrorKind::Cancelled);
}
#[test]
fn connector_request_cancellation_and_deadline_reach_file_operations() {
    let upstream = StopSource::new();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        upstream.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request");
    let cancellation = FileCancellation::from_connector_request(&request);
    cancellation.check().expect("active request");

    upstream.request_stop();
    assert_eq!(
        cancellation.check().expect_err("cancelled request").kind(),
        FileErrorKind::Cancelled
    );

    let expired = ConnectorRequestContext::try_new(
        Instant::now() - Duration::from_millis(1),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("expired request");
    assert_eq!(
        FileCancellation::from_connector_request(&expired)
            .check()
            .expect_err("expired request")
            .kind(),
        FileErrorKind::DeadlineExceeded
    );
}

#[tokio::test]
async fn admitted_connector_stop_wakes_file_waiter() {
    let owner = novarocks_resource_api::stop::StopSource::new();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request");
    let cancellation = FileCancellation::from_connector_request(&request);
    drop(request);
    let mut waiter = Box::pin(cancellation.stopped());
    assert!(futures::poll!(&mut waiter).is_pending());
    owner.request_stop();
    waiter.await;
    assert_eq!(
        cancellation
            .check()
            .expect_err("stopped file request")
            .kind(),
        FileErrorKind::Cancelled
    );
}

#[tokio::test]
async fn original_deadline_wakes_file_waiter_without_a_stop_request() {
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_millis(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request");
    let cancellation = FileCancellation::from_connector_request(&request);
    assert_eq!(
        cancellation.ended().await.kind(),
        FileErrorKind::DeadlineExceeded
    );
}

#[tokio::test]
async fn local_file_stop_wakes_waiter_without_stopping_connector_parent() {
    let owner = novarocks_resource_api::stop::StopSource::new();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        owner.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request");
    let cancellation = FileCancellation::from_connector_request(&request);
    let waiter = cancellation.stopped();
    cancellation.cancel();
    waiter.await;
    assert!(!owner.is_stopped());
}

#[test]
fn stopping_one_file_operation_preserves_its_source_and_sibling() {
    let source = FileCancellation::new();
    let first = source.child();
    let second = source.child();
    first.cancel();
    assert!(first.is_cancelled());
    assert!(!source.is_cancelled());
    assert!(!second.is_cancelled());
    source.cancel();
    assert!(second.is_cancelled());
}

#[test]
fn orc_footer_rejects_stopped_reads_and_foreign_prepared_bytes() {
    use crate::common::orc::{bytes, fixture, request};
    use novarocks_fs::{PreparedFileInput, read_orc_footer_async};
    let file = fixture("orders");
    let other = fixture("orders");
    let inspect = |req| file.io.handle().block_on(read_orc_footer_async(req, false));
    let cancelled = request(&file);
    cancelled.context.cancellation.cancel();
    assert_eq!(
        inspect(cancelled).err().unwrap().kind(),
        FileErrorKind::Cancelled
    );
    let mut expired = request(&file);
    expired.context.deadline = Some(Instant::now());
    assert_eq!(
        inspect(expired).err().unwrap().kind(),
        FileErrorKind::DeadlineExceeded
    );
    let mut foreign = request(&file);
    foreign.prepared_input = Some(
        PreparedFileInput::new(
            &other.file,
            0,
            bytes::BytesMut::from(bytes("orders").as_slice()),
        )
        .unwrap(),
    );
    assert_eq!(
        inspect(foreign).err().unwrap().kind(),
        FileErrorKind::Invalid
    );
    let mut prepared = request(&file);
    prepared.prepared_input = Some(
        PreparedFileInput::new(
            &file.file,
            0,
            bytes::BytesMut::from(bytes("orders").as_slice()),
        )
        .unwrap(),
    );
    let read = inspect(prepared).unwrap();
    assert_eq!(read.metrics_snapshot().bytes_read, 0);
    drop(read);
    assert_eq!(inspect(request(&file)).unwrap().row_count(), 4);
}

#[test]
fn orc_later_compressed_block_preserves_the_first_batch_and_fails_the_next() {
    use crate::common::orc::fixture;
    use arrow::array::Float64Array;
    for bad in [true, false] {
        let file = fixture(if bad { "block_bad" } else { "block_good" });
        let req = file.request(FileFormat::Orc, FileProjection::All, 1024, 8192);
        let handle = file.io.handle();
        let mut reader = handle
            .block_on(novarocks_fs::open_file_reader_async(req, None))
            .unwrap();
        let first = handle.block_on(reader.next_batch()).unwrap().unwrap();
        let second = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            handle.block_on(reader.next_batch())
        }));
        if bad {
            match second {
                Ok(Err(error)) => assert_eq!(error.kind(), FileErrorKind::Corrupt),
                Err(_) => eprintln!("SDK panicked in the second DATA block"),
                _ => panic!("corrupt block did not fail the batch"),
            }
            assert_eq!(reader.metrics_snapshot().batches_delivered, 1);
        } else {
            let second = second.unwrap().unwrap().unwrap();
            assert_eq!(second.physical_row_positions.unwrap().value(0), 1024);
            assert_eq!(
                second
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0),
                12.
            );
        }
        reader.close().unwrap();
        assert_eq!(first.batch.num_rows(), 1024);
        assert_eq!(
            first
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(1023),
            11.
        );
    }
}

#[test]
fn orc_open_rejects_parquet_selections_and_checks_stop_before_delivery() {
    use crate::common::{
        between,
        orc::{fixture, request},
    };
    use novarocks_fs::open_file_reader_async;
    let file = fixture("orders");
    let handle = file.io.handle();
    let mut req = request(&file);
    req.row_groups = Some(vec![]);
    assert_eq!(
        handle
            .block_on(open_file_reader_async(req, None))
            .err()
            .unwrap()
            .kind(),
        FileErrorKind::Invalid
    );
    let mut req = request(&file);
    req.predicates = [between(
        0,
        Some(novarocks_connector_types::ConnectorValue::Integer(1)),
        None,
    )]
    .into();
    assert_eq!(
        handle
            .block_on(open_file_reader_async(req, None))
            .err()
            .unwrap()
            .kind(),
        FileErrorKind::Invalid
    );
    let mut req = request(&file);
    req.context.deadline = Some(std::time::Instant::now());
    assert_eq!(
        handle
            .block_on(open_file_reader_async(req, None))
            .err()
            .unwrap()
            .kind(),
        FileErrorKind::DeadlineExceeded
    );
    let mut req = request(&file);
    let stop = req.context.cancellation.clone();
    req.context.turn = Some(Arc::new(move || {
        stop.cancel();
        None
    }));
    let mut reader = handle.block_on(open_file_reader_async(req, None)).unwrap();
    assert_eq!(
        handle.block_on(reader.next_batch()).unwrap_err().kind(),
        FileErrorKind::Cancelled
    );
    assert_eq!(reader.metrics_snapshot().batches_delivered, 0);
}
