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

//! One BE-owned range dispatcher. Queue entries represent requests, while
//! window slots represent physical segments and survive until task exit.

// Design: ADR-0158 (docs/adr/ADR-0158-bounded-parquet-range-preparation.md)
// Design: ADR-0320 (docs/adr/ADR-0320-cancel-scan-reads-without-waiting-for-file-io.md)

use std::alloc::Layout;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use novarocks_connector_api::connector::read_stack::{
    ConnectorWorkDelivery, ConnectorWorkObservation,
};
use novarocks_connector_types::ConnectorRangeScope;
use tokio::sync::{Notify, oneshot};

use crate::{
    BoundFile, FileCancellation, FileError, FileErrorKind, FileIoFuture, FileIoSpawner,
    FileReadRange, FileResult, PreparedFileInput,
};

use crate::file_system_cache::disk::{PageRead, PageSegment};
use crate::read::{ReadReceipt, elapsed_nanos};
pub(crate) const SEGMENT_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FileRangeScope {
    query: (i64, i64, u64),
    source: (i64, i64, i32),
}

impl FileRangeScope {
    /// Preserves the source identity admitted by the connector's owner.
    pub fn from_connector(scope: &ConnectorRangeScope) -> Self {
        let (query_high, query_low, attempt, fragment_high, fragment_low, node_id) = scope.parts();
        Self {
            query: (query_high, query_low, attempt),
            source: (fragment_high, fragment_low, node_id),
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(
        query_high: i64,
        query_low: i64,
        attempt: u64,
        fragment_high: i64,
        fragment_low: i64,
        node_id: i32,
    ) -> FileResult<Self> {
        if query_high == 0 && query_low == 0 {
            return Err(FileError::invalid("range query identity must be nonzero"));
        }
        if attempt == 0 {
            return Err(FileError::invalid("range query attempt must be nonzero"));
        }
        if fragment_high == 0 && fragment_low == 0 {
            return Err(FileError::invalid(
                "range fragment identity must be nonzero",
            ));
        }
        if node_id < 0 {
            return Err(FileError::invalid(
                "range source node id must be nonnegative",
            ));
        }
        Ok(Self {
            query: (query_high, query_low, attempt),
            source: (fragment_high, fragment_low, node_id),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileRangeClass {
    Demand,
    Prefetch,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Accepted range requests move directly to their drivers; boxing would allocate for every admitted range"
)]
pub enum FileRangeStart {
    Started(FileRangeRequest),
    Deferred,
}

pub enum FileStatStart {
    Started(FileStatRequest),
    Deferred,
}

/// One scan's handle on the shared range service.
#[derive(Clone)]
pub struct FileRangeBinding {
    service: Arc<FileRangeService>,
    scope: FileRangeScope,
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
}

struct Admission {
    id: u64,
    cancellation: FileCancellation,
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
}

impl Admission {
    fn prepare<T>(&self, step: impl FnOnce() -> FileResult<T>) -> FileResult<T> {
        self.observation.run(|| self.delivery.run(step))
    }
}

enum Queued<T> {
    Started(T),
    Deferred(Admission),
}

impl std::fmt::Debug for FileRangeBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FileRangeBinding")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

impl FileRangeBinding {
    pub fn scope(&self) -> FileRangeScope {
        self.scope
    }

    pub fn delivery(&self) -> &ConnectorWorkDelivery {
        &self.delivery
    }

    pub fn service(&self) -> &Arc<FileRangeService> {
        &self.service
    }

    /// Admits a read that must start now: a full queue is an error.
    pub fn start(
        &self,
        class: FileRangeClass,
        file: BoundFile,
        range: FileReadRange,
        cancellation: FileCancellation,
    ) -> FileResult<FileRangeRequest> {
        match self.try_start(class, file, range, cancellation)? {
            FileRangeStart::Started(request) => Ok(request),
            FileRangeStart::Deferred => Err(FileError::new(
                FileErrorKind::ResourceExhausted,
                "range request queue is full",
            )),
        }
    }

    pub fn try_start(
        &self,
        class: FileRangeClass,
        file: BoundFile,
        range: FileReadRange,
        cancellation: FileCancellation,
    ) -> FileResult<FileRangeStart> {
        self.try_start_with_present(class, file, range, cancellation, None)
    }

    /// Admits a read now, or reports that it would have to wait for room.
    pub fn try_start_with_present(
        &self,
        class: FileRangeClass,
        file: BoundFile,
        range: FileReadRange,
        cancellation: FileCancellation,
        present: Option<PreparedFileInput>,
    ) -> FileResult<FileRangeStart> {
        let admission = self.admit(&cancellation)?;
        Ok(
            match self.service.queue_read(
                self.scope,
                admission,
                class,
                file,
                range,
                present.as_ref(),
            )? {
                Queued::Started(request) => FileRangeStart::Started(request),
                Queued::Deferred(_) => FileRangeStart::Deferred,
            },
        )
    }

    pub async fn start_wait(
        &self,
        file: BoundFile,
        range: FileReadRange,
        cancellation: FileCancellation,
    ) -> FileResult<FileRangeRequest> {
        self.start_wait_with_present(file, range, cancellation, None)
            .await
    }

    /// Admits a demand read, waiting for queue room. The request is already
    /// the source's operation while it waits, so sealing the source ends the
    /// wait.
    pub async fn start_wait_with_present(
        &self,
        file: BoundFile,
        range: FileReadRange,
        cancellation: FileCancellation,
        present: Option<PreparedFileInput>,
    ) -> FileResult<FileRangeRequest> {
        let _waiter = DemandWaitGuard::new(Arc::clone(&self.service));
        let mut admission = self.admit(&cancellation)?;
        loop {
            let changed = self.service.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.service.queue_read(
                self.scope,
                admission,
                FileRangeClass::Demand,
                file.clone(),
                range,
                present.as_ref(),
            )? {
                Queued::Started(request) => return Ok(request),
                Queued::Deferred(deferred) => {
                    admission = deferred;
                    tokio::select! {
                        _ = &mut changed => {}
                        error = admission.cancellation.ended() => return Err(error),
                    }
                }
            }
        }
    }

    /// Admits one HEAD of `file` as demand work now, or reports that it would
    /// have to wait for room.
    pub fn try_stat(
        &self,
        file: BoundFile,
        cancellation: FileCancellation,
    ) -> FileResult<FileStatStart> {
        let admission = self.admit(&cancellation)?;
        Ok(
            match self
                .service
                .queue_stat(self.scope, admission, file, StatOperation::Size)?
            {
                Queued::Started(request) => FileStatStart::Started(request),
                Queued::Deferred(_) => FileStatStart::Deferred,
            },
        )
    }

    /// Admits one HEAD of `file`, waiting for queue room like a demand read.
    pub async fn stat_wait(
        &self,
        file: BoundFile,
        cancellation: FileCancellation,
    ) -> FileResult<FileStatRequest> {
        self.metadata_wait(file, cancellation, StatOperation::Size)
            .await
    }

    /// Acquire a generation under the same source and process windows as a HEAD.
    pub async fn pin_generation(
        &self,
        file: BoundFile,
        table_uuid: [u8; 16],
        added_snapshot_id: i64,
        cancellation: FileCancellation,
    ) -> FileResult<crate::FileIdentity> {
        self.pin_reference(
            file,
            crate::FileReference::Snapshot(table_uuid, added_snapshot_id),
            cancellation,
        )
        .await
    }

    pub async fn pin_reference(
        &self,
        file: BoundFile,
        reference: crate::FileReference,
        cancellation: FileCancellation,
    ) -> FileResult<crate::FileIdentity> {
        self.pin_wait(file, cancellation, StatOperation::Pin(reference))
            .await
    }

    /// Resolve an unknown metadata length and its read condition in one
    /// admitted operation, without changing the connector's access handle.
    pub async fn bind_metadata(
        &self,
        access: &crate::FsAccessHandle,
        path: &str,
        cancellation: FileCancellation,
    ) -> FileResult<BoundFile> {
        let file = access.bind_location(path, crate::FileIdentity::new(path, 0, None))?;
        let identity = self
            .pin_wait(file, cancellation, StatOperation::Metadata)
            .await?;
        access.bind_location(path, identity)
    }

    async fn pin_wait(
        &self,
        file: BoundFile,
        cancellation: FileCancellation,
        operation: StatOperation,
    ) -> FileResult<crate::FileIdentity> {
        let mut request = self.metadata_wait(file, cancellation, operation).await?;
        match request.metadata_ready().await? {
            StatOutput::Pinned(identity) => Ok(*identity),
            StatOutput::Size(_) => unreachable!("pin request returns a file identity"),
        }
    }

    async fn metadata_wait(
        &self,
        file: BoundFile,
        cancellation: FileCancellation,
        operation: StatOperation,
    ) -> FileResult<FileStatRequest> {
        let _waiter = DemandWaitGuard::new(Arc::clone(&self.service));
        let mut admission = self.admit(&cancellation)?;
        loop {
            let changed = self.service.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self
                .service
                .queue_stat(self.scope, admission, file.clone(), operation)?
            {
                Queued::Started(request) => return Ok(request),
                Queued::Deferred(deferred) => {
                    admission = deferred;
                    tokio::select! {
                        _ = &mut changed => {}
                        error = admission.cancellation.ended() => return Err(error),
                    }
                }
            }
        }
    }

    fn admit(&self, cancellation: &FileCancellation) -> FileResult<Admission> {
        cancellation.check()?;
        Ok(Admission {
            id: self.service.next_request_id()?,
            cancellation: cancellation.child(),
            observation: self.observation.clone(),
            delivery: self.delivery.clone(),
        })
    }
}

/// One HEAD of a bound file, admitted and supervised like a range read: it
/// takes a process and a source window slot, is dispatched fairly with demand
/// reads, and its slot returns only when its task exited. Dropping it stops it.
pub struct FileStatRequest {
    service: Arc<FileRangeService>,
    id: u64,
    cancellation: FileCancellation,
    metadata: Option<oneshot::Receiver<FileResult<StatOutput>>>,
    exit: Option<oneshot::Receiver<FileResult<()>>>,
}

impl Drop for FileStatRequest {
    fn drop(&mut self) {
        self.request_stop();
    }
}

impl FileStatRequest {
    /// The object's current size. Awaited in place: a dropped wait loses
    /// nothing and a later one receives the same answer.
    pub async fn size_ready(&mut self) -> FileResult<u64> {
        match self.metadata_ready().await? {
            StatOutput::Size(size) => Ok(size),
            StatOutput::Pinned(_) => unreachable!("size request returns a size"),
        }
    }

    async fn metadata_ready(&mut self) -> FileResult<StatOutput> {
        let receiver = self
            .metadata
            .as_mut()
            .ok_or_else(|| FileError::invalid("stat result already consumed"))?;
        let outcome = tokio::select! {
            biased;
            outcome = receiver => outcome,
            error = self.cancellation.ended() => return Err(error),
        };
        self.metadata = None;
        outcome
            .map_err(|_| FileError::new(FileErrorKind::Internal, "stat request lost its result"))?
    }

    /// Waits for the stat task to exit; resumable like the result.
    pub async fn drained(&mut self) -> FileResult<()> {
        let receiver = self
            .exit
            .as_mut()
            .ok_or_else(|| FileError::invalid("stat exit already consumed"))?;
        let outcome = receiver.await;
        self.exit = None;
        outcome.map_err(|_| {
            FileError::new(
                FileErrorKind::Internal,
                "stat request lost its exit receipt",
            )
        })?
    }

    pub fn request_stop(&self) {
        self.cancellation.cancel();
        self.service.stop_request(self.id);
    }
}

pub struct FileRangeRequest {
    service: Arc<FileRangeService>,
    id: u64,
    cancellation: FileCancellation,
    file: BoundFile,
    offset: u64,
    partial_copy_bytes: usize,
    missing_bytes: usize,
    result: Option<oneshot::Receiver<FileResult<RangeOutput>>>,
    exit: Option<oneshot::Receiver<FileResult<()>>>,
}

/// A non-owning dispatch gate for one prefetch request. Dropping this handle
/// does not stop the request; only its owning `FileRangeRequest` can do that.
#[derive(Clone)]
pub struct FileRangeControl {
    service: std::sync::Weak<FileRangeService>,
    id: u64,
}

impl FileRangeControl {
    pub fn request_pause(&self) {
        if let Some(service) = self.service.upgrade() {
            service.set_prefetch_paused(self.id, true);
        }
    }

    pub fn request_resume(&self) {
        if let Some(service) = self.service.upgrade() {
            service.set_prefetch_paused(self.id, false);
        }
    }
}

impl Drop for FileRangeRequest {
    fn drop(&mut self) {
        self.request_stop();
    }
}

impl FileRangeRequest {
    pub fn control(&self) -> FileRangeControl {
        FileRangeControl {
            service: Arc::downgrade(&self.service),
            id: self.id,
        }
    }

    pub async fn result_ready(&mut self) -> FileResult<Bytes> {
        let (bytes, receipt) = self.source_ready().await?;
        self.file.accept(self.missing_bytes, receipt);
        Ok(bytes)
    }

    pub(crate) async fn source_ready(&mut self) -> FileResult<(Bytes, ReadReceipt)> {
        self.take_result()
            .await
            .map(|output| (output.bytes, output.receipt))
    }

    pub async fn prepared_input_ready(&mut self) -> FileResult<PreparedFileInput> {
        let output = self.take_result().await?;
        PreparedFileInput::from_completed(
            &self.file,
            self.offset,
            output.bytes,
            output.retained_backing_capacity,
            self.missing_bytes,
            output.receipt,
        )
    }

    pub fn partial_copy_bytes(&self) -> usize {
        self.partial_copy_bytes
    }

    pub fn missing_bytes(&self) -> usize {
        self.missing_bytes
    }

    /// The result receiver is awaited in place: a dropped wait loses
    /// nothing, and a later wait receives the same result.
    async fn take_result(&mut self) -> FileResult<RangeOutput> {
        let receiver = self
            .result
            .as_mut()
            .ok_or_else(|| FileError::invalid("range result already consumed"))?;
        let outcome = tokio::select! {
            biased;
            outcome = receiver => outcome,
            error = self.cancellation.ended() => return Err(error),
        };
        self.result = None;
        outcome
            .map_err(|_| FileError::new(FileErrorKind::Internal, "range request lost its result"))?
    }

    /// Waits for every physical segment of the request to exit. Awaited in
    /// place like the result, so a dropped wait can be resumed.
    pub async fn drained(&mut self) -> FileResult<()> {
        let receiver = self
            .exit
            .as_mut()
            .ok_or_else(|| FileError::invalid("range exit already consumed"))?;
        let outcome = receiver.await;
        self.exit = None;
        outcome.map_err(|_| {
            FileError::new(
                FileErrorKind::Internal,
                "range request lost its exit receipt",
            )
        })?
    }

    pub fn request_stop(&self) {
        self.cancellation.cancel();
        self.service.stop_request(self.id);
    }

    /// Keeps `hold` alive until the request's physical exit, however long
    /// that outlives this handle: a charge a caller took for the request's
    /// bytes stays taken while a task can still hold them. A request that
    /// already exited drops it at once.
    pub fn retain_until_exit(&self, hold: Box<dyn std::any::Any + Send>) {
        self.service.retain_until_exit(self.id, hold);
    }
}

struct RangeOutput {
    receipt: ReadReceipt,
    bytes: Bytes,
    retained_backing_capacity: usize,
}

fn prepare_segments(
    file: &BoundFile,
    offset: u64,
    length: usize,
    present: Option<&PreparedFileInput>,
    delivery: &ConnectorWorkDelivery,
) -> FileResult<(VecDeque<Segment>, Vec<Option<BytesMut>>, usize)> {
    let end = offset + length as u64;
    let overlap = present.and_then(|input| input.overlap(offset..end));
    let layout = Layout::array::<u8>(length).map_err(|_| {
        FileError::new(
            FileErrorKind::ResourceExhausted,
            "range target layout exceeds address space",
        )
    })?;
    let mut target = Vec::new();
    delivery.allocate_exact(layout, || {
        target.try_reserve_exact(length).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "could not allocate the admitted range target",
            )
        })
    })?;
    if target.capacity() != length {
        return Err(FileError::new(
            FileErrorKind::ResourceExhausted,
            "range target capacity exceeds its reserved length",
        ));
    }
    target.resize(length, 0);
    let mut backing = Bytes::from(target).try_into_mut().map_err(|_| {
        FileError::new(
            FileErrorKind::Internal,
            "the original range target was not uniquely owned",
        )
    })?;
    let mut copy_bytes = 0;
    if let (Some(input), Some(overlap)) = (present, overlap.as_ref()) {
        let target_start = (overlap.start - offset) as usize;
        let source_start = (overlap.start - input.range().start) as usize;
        copy_bytes = (overlap.end - overlap.start) as usize;
        backing[target_start..target_start + copy_bytes]
            .copy_from_slice(&input.bytes()[source_start..source_start + copy_bytes]);
    }
    let mut pending = VecDeque::new();
    let mut completed = Vec::new();
    if let Some(probe) = PageRead::prepare(file, offset..end)?
        && copy_bytes != length
    {
        pending.push_back(Segment::Lookup {
            probe: Box::new(probe),
            offset,
            backing,
            present: overlap,
        });
        return Ok((pending, completed, copy_bytes));
    }
    let mut cursor = offset;
    let mut parts: Vec<(Range<u64>, bool)> = Vec::new();
    if let Some(overlap) = overlap {
        if cursor < overlap.start {
            parts.push((cursor..overlap.start, false));
        }
        parts.push((overlap.clone(), true));
        cursor = overlap.end;
    }
    if cursor < end {
        parts.push((cursor..end, false));
    }
    for (part, ready) in parts {
        let mut part_cursor = part.start;
        while part_cursor < part.end {
            let take = ((part.end - part_cursor) as usize).min(SEGMENT_BYTES);
            let bytes = backing.split_to(take);
            let index = completed.len();
            if ready {
                completed.push(Some(bytes));
            } else {
                completed.push(None);
                pending.push_back(Segment::Direct {
                    offset: part_cursor,
                    bytes,
                    index,
                });
            }
            part_cursor += take as u64;
        }
    }
    Ok((pending, completed, copy_bytes))
}

struct Target {
    start: u64,
    index: usize,
    bytes: BytesMut,
}
enum Segment {
    Direct {
        offset: u64,
        bytes: BytesMut,
        index: usize,
    },
    Lookup {
        probe: Box<PageRead>,
        offset: u64,
        backing: BytesMut,
        present: Option<Range<u64>>,
    },
    Pages(PageSegment, Vec<Target>),
}

// Split the admitted backing in file order. Only the new source intersections
// have writers. A fill-only segment still occupies a slot until its source exits.
fn plan_pages(
    probe: PageRead,
    mut cursor: u64,
    mut backing: BytesMut,
    present: Option<Range<u64>>,
    stop: &FileCancellation,
) -> FileResult<UnitOutput> {
    let (work, cached) = probe.lookup(&mut backing, present, SEGMENT_BYTES, stop)?;
    let mut pending = VecDeque::new();
    let mut completed = Vec::new();
    for segment in work {
        let mut targets = Vec::new();
        for range in &segment.targets {
            if range.start > cursor {
                completed.push(Some(backing.split_to((range.start - cursor) as usize)));
            }
            targets.push(Target {
                start: range.start,
                index: completed.len(),
                bytes: backing.split_to((range.end - range.start) as usize),
            });
            completed.push(None);
            cursor = range.end;
        }
        pending.push_back(Segment::Pages(segment, targets));
    }
    if !backing.is_empty() {
        completed.push(Some(backing));
    }
    Ok(UnitOutput::Planned {
        pending,
        completed,
        cached,
    })
}

/// What one request asks of the object store.
enum RequestWork {
    /// Byte ranges read into one final backing, one segment per unit.
    Read {
        pending: VecDeque<Segment>,
        completed: Vec<Option<BytesMut>>,
        receipt: ReadReceipt,
        expected_length: usize,
        result: Option<oneshot::Sender<FileResult<RangeOutput>>>,
    },
    /// One HEAD of the bound file, a single unit.
    Stat {
        pending: bool,
        operation: StatOperation,
        metadata: Option<StatOutput>,
        result: Option<oneshot::Sender<FileResult<StatOutput>>>,
    },
}

impl RequestWork {
    fn has_pending(&self) -> bool {
        match self {
            Self::Read { pending, .. } => !pending.is_empty(),
            Self::Stat { pending, .. } => *pending,
        }
    }

    fn next_unit(&mut self) -> DispatchUnit {
        match self {
            Self::Read { pending, .. } => {
                DispatchUnit::Segment(pending.pop_front().expect("queued segment"))
            }
            Self::Stat {
                pending, operation, ..
            } => {
                *pending = false;
                DispatchUnit::Stat(*operation)
            }
        }
    }

    /// Drops the work not dispatched yet and reports `error` as the result.
    fn fail(&mut self, error: FileError) {
        match self {
            Self::Read {
                pending,
                completed,
                result,
                ..
            } => {
                pending.clear();
                completed.clear();
                send_result(result.take(), Err(error));
            }
            Self::Stat {
                pending, result, ..
            } => {
                *pending = false;
                send_result(result.take(), Err(error));
            }
        }
    }

    fn record(&mut self, output: UnitOutput) {
        match (self, output) {
            (
                Self::Read {
                    pending,
                    completed,
                    receipt,
                    ..
                },
                UnitOutput::Planned {
                    pending: work,
                    completed: parts,
                    cached: count,
                },
            ) => {
                *pending = work;
                *completed = parts;
                receipt.cached = count;
            }
            (Self::Read { completed, .. }, UnitOutput::Parts(parts)) => {
                for target in parts {
                    completed[target.index] = Some(target.bytes);
                }
            }
            (Self::Read { completed, .. }, UnitOutput::Segment { index, bytes }) => {
                completed[index] = Some(bytes);
            }
            (Self::Stat { metadata, .. }, UnitOutput::Stat(stat)) => *metadata = Some(stat),
            _ => unreachable!("a unit reports the work it was dispatched for"),
        }
    }

    /// Every unit reads for itself, so concurrent units add up.
    fn add_read_time(&mut self, nanos: u64) {
        if let Self::Read { receipt, .. } = self {
            receipt.nanos = receipt.nanos.saturating_add(nanos);
        }
    }

    /// Prepares the final backing, then transfers it through the original
    /// result channel.
    fn publish(self, delivery: &ConnectorWorkDelivery) {
        match self {
            Self::Read {
                completed,
                expected_length,
                receipt,
                result: Some(sender),
                ..
            } => {
                let result = delivery.run(|| {
                    let mut segments = completed.into_iter();
                    let mut backing = segments
                        .next()
                        .expect("nonempty range")
                        .expect("completed segment");
                    for segment in segments {
                        backing.unsplit(segment.expect("completed segment"));
                    }
                    if backing.len() != expected_length || backing.capacity() != expected_length {
                        return Err(FileError::new(
                            FileErrorKind::Internal,
                            "range target changed its reserved length or capacity",
                        ));
                    }
                    Ok(RangeOutput {
                        receipt,
                        bytes: backing.freeze(),
                        retained_backing_capacity: expected_length,
                    })
                });
                send_result(Some(sender), result);
            }
            Self::Stat {
                metadata,
                result: Some(sender),
                ..
            } => {
                let result = delivery.run(|| {
                    metadata.ok_or_else(|| {
                        FileError::new(
                            FileErrorKind::Internal,
                            "stat request exited without metadata",
                        )
                    })
                });
                send_result(Some(sender), result);
            }
            Self::Read { result: None, .. } | Self::Stat { result: None, .. } => {}
        }
    }
}

fn send_result<T>(sender: Option<oneshot::Sender<FileResult<T>>>, result: FileResult<T>) {
    let undelivered = match sender {
        Some(sender) => sender.send(result).err(),
        None => Some(result),
    };
    if let Some(Err(error)) = undelivered
        && !matches!(error.kind(), FileErrorKind::Cancelled)
    {
        tracing::debug!(%error, "file request failed after the reader stopped waiting");
    }
}

#[derive(Clone, Copy)]
enum StatOperation {
    Size,
    Metadata,
    Pin(crate::FileReference),
}

enum StatOutput {
    Size(u64),
    Pinned(Box<crate::FileIdentity>),
}

/// One dispatched unit of a request.
enum DispatchUnit {
    Segment(Segment),
    Stat(StatOperation),
}

/// What a dispatched unit produced.
enum UnitOutput {
    Planned {
        pending: VecDeque<Segment>,
        completed: Vec<Option<BytesMut>>,
        cached: usize,
    },
    Parts(Vec<Target>),
    Segment {
        index: usize,
        bytes: BytesMut,
    },
    Stat(StatOutput),
}

struct RequestState {
    scope: FileRangeScope,
    class: FileRangeClass,
    paused: bool,
    file: BoundFile,
    cancellation: FileCancellation,
    work: RequestWork,
    active: usize,
    failed: bool,
    exit: Option<oneshot::Sender<FileResult<()>>>,
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
    /// What callers keep alive until the physical exit; see
    /// [`FileRangeRequest::retain_until_exit`].
    holds: Vec<Box<dyn std::any::Any + Send>>,
}

#[derive(Default)]
struct State {
    closed: bool,
    active: usize,
    source_active: HashMap<FileRangeScope, usize>,
    requests: HashMap<u64, RequestState>,
    demand: VecDeque<u64>,
    prefetch: VecDeque<u64>,
    last_query: Option<(i64, i64, u64)>,
    last_source: HashMap<(i64, i64, u64), (i64, i64, i32)>,
}

struct Dispatch {
    id: u64,
    scope: FileRangeScope,
    file: BoundFile,
    cancellation: FileCancellation,
    unit: DispatchUnit,
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
}

pub struct FileRangeService {
    process_window: usize,
    source_window: usize,
    queue_capacity: usize,
    demand_waiters: AtomicUsize,
    next_id: AtomicU64,
    io_spawner: Arc<dyn FileIoSpawner>,
    state: Mutex<State>,
    changed: Notify,
    observation: ConnectorWorkObservation,
}

type RangeIoBody = Pin<Box<dyn Future<Output = FileResult<UnitOutput>> + Send>>;

struct ObservedFileIo {
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
    body: Option<RangeIoBody>,
    /// Set at the first poll, so waiting to be scheduled is not read time.
    began: Option<Instant>,
    slot: Option<Arc<RangeSlot>>,
}

impl Future for ObservedFileIo {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let began = *this.began.get_or_insert_with(Instant::now);
        let body = this.body.as_mut().expect("live physical range job");
        let result = this.observation.run(|| {
            this.delivery.run(|| match body.as_mut().poll(cx) {
                Poll::Pending => Ok(Poll::Pending),
                Poll::Ready(result) => result.map(Poll::Ready),
            })
        });
        let result = match result {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(value)) => Ok(value),
            Err(error) => Err(error),
        };
        this.slot
            .as_ref()
            .expect("live range slot")
            .record(result, elapsed_nanos(began));
        Poll::Ready(())
    }
}

impl Drop for ObservedFileIo {
    fn drop(&mut self) {
        self.observation.run(|| drop(self.body.take()));
        if let Some(slot) = self.slot.take().and_then(Arc::into_inner) {
            let service = Arc::clone(&slot.service);
            drop(slot);
            service.dispatch();
        }
    }
}

/// The dispatcher borrows the slot through spawn so a synchronous refusal
/// can report its original error after the spawner destroys the supplied work.
struct RangeSlot {
    service: Arc<FileRangeService>,
    id: u64,
    scope: FileRangeScope,
    result: Mutex<Option<(FileResult<UnitOutput>, u64)>>,
}

impl RangeSlot {
    fn record(&self, result: FileResult<UnitOutput>, nanos: u64) {
        *self.result.lock().expect("range result lock") = Some((result, nanos));
    }
}

impl Drop for RangeSlot {
    fn drop(&mut self) {
        let (result, nanos) = self
            .result
            .get_mut()
            .expect("range result lock")
            .take()
            .unwrap_or_else(|| {
                let error =
                    FileError::new(FileErrorKind::Internal, "range I/O ended without a result");
                (Err(error), 0)
            });
        self.service
            .complete_unit(self.id, self.scope, nanos, result);
    }
}

struct DemandWaitGuard(Arc<FileRangeService>);

impl DemandWaitGuard {
    fn new(service: Arc<FileRangeService>) -> Self {
        service.demand_waiters.fetch_add(1, Ordering::SeqCst);
        Self(service)
    }
}

impl Drop for DemandWaitGuard {
    fn drop(&mut self) {
        self.0.demand_waiters.fetch_sub(1, Ordering::SeqCst);
        self.0.dispatch();
    }
}

impl FileRangeService {
    pub fn new(
        process_window: NonZeroUsize,
        source_window: NonZeroUsize,
        queue_capacity: NonZeroUsize,
        io_spawner: Arc<dyn FileIoSpawner>,
    ) -> Arc<Self> {
        Self::new_observed(
            process_window,
            source_window,
            queue_capacity,
            io_spawner,
            ConnectorWorkObservation::default(),
        )
    }
    pub fn new_observed(
        process_window: NonZeroUsize,
        source_window: NonZeroUsize,
        queue_capacity: NonZeroUsize,
        io_spawner: Arc<dyn FileIoSpawner>,
        observation: ConnectorWorkObservation,
    ) -> Arc<Self> {
        Arc::new(Self {
            process_window: process_window.get(),
            source_window: source_window.get(),
            queue_capacity: queue_capacity.get(),
            demand_waiters: AtomicUsize::new(0),
            next_id: AtomicU64::new(0),
            io_spawner,
            state: Mutex::new(State::default()),
            changed: Notify::new(),
            observation,
        })
    }

    /// Binds one execution source to this service; see [`FileRangeBinding`].
    pub fn bind(
        self: &Arc<Self>,
        scope: FileRangeScope,
        observation: ConnectorWorkObservation,
        delivery: ConnectorWorkDelivery,
    ) -> FileRangeBinding {
        FileRangeBinding {
            service: Arc::clone(self),
            scope,
            observation,
            delivery,
        }
    }

    fn next_request_id(&self) -> FileResult<u64> {
        self.next_id
            .try_update(Ordering::AcqRel, Ordering::Acquire, |id| id.checked_add(1))
            .map_err(|_| FileError::new(FileErrorKind::Internal, "range request id exhausted"))
    }

    fn queue_read(
        self: &Arc<Self>,
        scope: FileRangeScope,
        admission: Admission,
        class: FileRangeClass,
        file: BoundFile,
        range: FileReadRange,
        present: Option<&PreparedFileInput>,
    ) -> FileResult<Queued<FileRangeRequest>> {
        if let Some(input) = present {
            input.validate_for(&file)?;
        }
        let (offset, length) = match range {
            FileReadRange::WholeFile => (0, file.identity().file_size()),
            FileReadRange::Bounded { offset, length } => (offset, length),
        };
        if length == 0 {
            return Err(FileError::invalid("range request must be nonempty"));
        }
        if offset
            .checked_add(length)
            .is_none_or(|end| end > file.identity().file_size())
        {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                "range exceeds bound file length",
            ));
        }
        let length = usize::try_from(length).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "range target length exceeds address space",
            )
        })?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| FileError::new(FileErrorKind::Internal, "range service state poisoned"))?;
        if state.closed {
            return Err(FileError::cancelled("range service admission is closed"));
        }
        admission.cancellation.check()?;
        if class == FileRangeClass::Prefetch && self.demand_waiters.load(Ordering::SeqCst) != 0 {
            return Ok(Queued::Deferred(admission));
        }
        if state.demand.len() + state.prefetch.len() >= self.queue_capacity {
            if class == FileRangeClass::Prefetch {
                return Ok(Queued::Deferred(admission));
            }
            if !self.make_demand_room_locked(&mut state) {
                return Ok(Queued::Deferred(admission));
            }
        }
        let (
            (pending, completed, partial_copy_bytes),
            (result_sender, result),
            (exit_sender, exit),
        ) = admission.prepare(|| {
            Ok((
                prepare_segments(&file, offset, length, present, &admission.delivery)?,
                oneshot::channel(),
                oneshot::channel(),
            ))
        })?;
        let Admission {
            id,
            cancellation,
            observation,
            delivery,
        } = admission;
        // The shared index and scheduling queues outlive this operation. The
        // request's backing and result pair above were created in its Work.
        let finish_now = self.observation.run(|| {
            state.requests.insert(
                id,
                RequestState {
                    scope,
                    class,
                    paused: false,
                    file: file.clone(),
                    cancellation: cancellation.clone(),
                    work: RequestWork::Read {
                        pending,
                        completed,
                        receipt: ReadReceipt::default(),
                        expected_length: length,
                        result: Some(result_sender),
                    },
                    active: 0,
                    failed: false,
                    exit: Some(exit_sender),
                    observation,
                    delivery,
                    holds: Vec::new(),
                },
            );
            let finish_now = !state.requests[&id].work.has_pending();
            if !finish_now {
                match class {
                    FileRangeClass::Demand => state.demand.push_back(id),
                    FileRangeClass::Prefetch => state.prefetch.push_back(id),
                };
            }
            finish_now
        });
        if finish_now {
            self.finish_locked(&mut state, id);
        }
        drop(state);
        self.dispatch();
        Ok(Queued::Started(FileRangeRequest {
            service: Arc::clone(self),
            id,
            cancellation,
            file,
            offset,
            partial_copy_bytes,
            missing_bytes: length - partial_copy_bytes,
            result: Some(result),
            exit: Some(exit),
        }))
    }

    fn queue_stat(
        self: &Arc<Self>,
        scope: FileRangeScope,
        admission: Admission,
        file: BoundFile,
        operation: StatOperation,
    ) -> FileResult<Queued<FileStatRequest>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| FileError::new(FileErrorKind::Internal, "range service state poisoned"))?;
        if state.closed {
            return Err(FileError::cancelled("range service admission is closed"));
        }
        admission.cancellation.check()?;
        if !self.make_demand_room_locked(&mut state) {
            return Ok(Queued::Deferred(admission));
        }
        let ((metadata_sender, metadata), (exit_sender, exit)) =
            admission.prepare(|| Ok((oneshot::channel(), oneshot::channel())))?;
        let Admission {
            id,
            cancellation,
            observation,
            delivery,
        } = admission;
        self.observation.run(|| {
            state.requests.insert(
                id,
                RequestState {
                    scope,
                    class: FileRangeClass::Demand,
                    paused: false,
                    file,
                    cancellation: cancellation.clone(),
                    work: RequestWork::Stat {
                        pending: true,
                        operation,
                        metadata: None,
                        result: Some(metadata_sender),
                    },
                    active: 0,
                    failed: false,
                    exit: Some(exit_sender),
                    observation,
                    delivery,
                    holds: Vec::new(),
                },
            );
            state.demand.push_back(id);
        });
        drop(state);
        self.dispatch();
        Ok(Queued::Started(FileStatRequest {
            service: Arc::clone(self),
            id,
            cancellation,
            metadata: Some(metadata),
            exit: Some(exit),
        }))
    }

    /// Makes room for demand work in the shared queue: queued speculation must
    /// not occupy the last demand slot, so queued prefetches yield from the
    /// back. False when the queue holds nothing but demand.
    fn make_demand_room_locked(&self, state: &mut State) -> bool {
        while state.demand.len() + state.prefetch.len() >= self.queue_capacity {
            let Some(evicted) = state.prefetch.pop_back() else {
                return false;
            };
            self.fail_request_locked(
                state,
                evicted,
                FileError::cancelled("queued prefetch yielded to demand"),
            );
        }
        true
    }

    pub fn close_admission(self: &Arc<Self>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.closed = true;
        let ids: Vec<_> = state.requests.keys().copied().collect();
        for id in ids {
            self.fail_request_locked(
                &mut state,
                id,
                FileError::cancelled("range service is closing"),
            );
        }
        state.demand.clear();
        state.prefetch.clear();
        drop(state);
        self.changed.notify_waiters();
    }

    fn stop_request(self: &Arc<Self>, id: u64) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        self.fail_request_locked(
            &mut state,
            id,
            FileError::cancelled("range request stopped"),
        );
        drop(state);
        self.dispatch();
    }

    fn retain_until_exit(&self, id: u64, hold: Box<dyn std::any::Any + Send>) {
        let released = match self.state.lock() {
            Ok(mut state) => match state.requests.get_mut(&id) {
                Some(request) => {
                    request.holds.push(hold);
                    None
                }
                None => Some(hold),
            },
            Err(_) => Some(hold),
        };
        // Outside the lock: a request that already exited holds no bytes.
        drop(released);
    }

    fn set_prefetch_paused(self: &Arc<Self>, id: u64, paused: bool) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let Some(request) = state.requests.get_mut(&id) else {
            return;
        };
        if request.class != FileRangeClass::Prefetch || request.failed || request.paused == paused {
            return;
        }
        // Segment admission is decided under this same lock. A segment that
        // already holds a window slot keeps running; queued segments wait.
        request.paused = paused;
        drop(state);
        if !paused {
            self.dispatch();
        }
    }

    /// Waits until every request released its physical range slots.
    /// It owns nothing, so a dropped wait loses no exit.
    pub async fn drain(&self) -> FileResult<()> {
        self.wait_requests_empty(|| {}).await
    }

    async fn wait_requests_empty(&self, mut before_wait: impl FnMut()) -> FileResult<()> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self
                .state
                .lock()
                .map_err(|_| {
                    FileError::new(FileErrorKind::Internal, "range service state poisoned")
                })?
                .requests
                .is_empty()
            {
                break;
            }
            before_wait();
            notified.await;
        }
        Ok(())
    }

    fn fail_request_locked(&self, state: &mut State, id: u64, error: FileError) {
        state.demand.retain(|queued| *queued != id);
        state.prefetch.retain(|queued| *queued != id);
        self.changed.notify_waiters();
        let Some(request) = state.requests.get_mut(&id) else {
            return;
        };
        request.observation.clone().run(|| {
            if !request.failed {
                request.failed = true;
                request.work.fail(error);
                request.cancellation.cancel();
            } else {
                send_result::<()>(None, Err(error));
            }
        });
        if request.active == 0 {
            self.finish_locked(state, id);
        }
    }

    fn finish_locked(&self, state: &mut State, id: u64) {
        let Some(request) = state.requests.remove(&id) else {
            return;
        };
        let observation = request.observation.clone();
        let exit = observation.run(|| {
            let RequestState {
                work,
                exit,
                delivery,
                holds,
                file,
                cancellation,
                ..
            } = request;
            work.publish(&delivery);
            drop((holds, file, cancellation, delivery));
            exit
        });
        if let Some(sender) = exit {
            let _ = sender.send(Ok(()));
        }
        self.changed.notify_waiters();
    }

    fn dispatch(self: &Arc<Self>) {
        self.observation.run(|| {
            loop {
                let work = {
                    let Ok(mut state) = self.state.lock() else {
                        return;
                    };
                    if state.closed || state.active >= self.process_window {
                        return;
                    }
                    let id = self.choose_locked(&mut state);
                    let Some(id) = id else {
                        return;
                    };
                    let request = state.requests.get_mut(&id).expect("queued range request");
                    let observation = request.observation.clone();
                    let delivery = request.delivery.clone();
                    let captures = observation.run(|| {
                        delivery.run(|| {
                            request.cancellation.check()?;
                            Ok((request.file.clone(), request.cancellation.child()))
                        })
                    });
                    let (file, cancellation) = match captures {
                        Ok(captures) => captures,
                        Err(error) => {
                            self.fail_request_locked(&mut state, id, error);
                            continue;
                        }
                    };
                    let unit = request.work.next_unit();
                    let work = Dispatch {
                        id,
                        scope: request.scope,
                        file,
                        cancellation,
                        unit,
                        observation,
                        delivery,
                    };
                    // Lookup may produce more segments. Retain its queue
                    // position until that decision so a full queue never
                    // has to admit a continuation a second time.
                    let has_more = request.work.has_pending()
                        || matches!(work.unit, DispatchUnit::Segment(Segment::Lookup { .. }));
                    let class = request.class;
                    request.active += 1;
                    state.active += 1;
                    *state.source_active.entry(work.scope).or_default() += 1;
                    if has_more {
                        match class {
                            FileRangeClass::Demand => state.demand.push_back(id),
                            FileRangeClass::Prefetch => state.prefetch.push_back(id),
                        }
                    }
                    work
                };
                self.changed.notify_waiters();
                self.spawn_segment(work);
            }
        });
    }

    fn choose_locked(&self, state: &mut State) -> Option<u64> {
        for class in [FileRangeClass::Demand, FileRangeClass::Prefetch] {
            if class == FileRangeClass::Prefetch && self.demand_waiters.load(Ordering::SeqCst) != 0
            {
                return None;
            }
            let queue = match class {
                FileRangeClass::Demand => &state.demand,
                FileRangeClass::Prefetch => &state.prefetch,
            };
            let mut queries = Vec::new();
            for id in queue {
                let request = &state.requests[id];
                if !request.paused
                    && request.work.has_pending()
                    && state
                        .source_active
                        .get(&request.scope)
                        .copied()
                        .unwrap_or(0)
                        < self.source_window
                    && !queries.contains(&request.scope.query)
                {
                    queries.push(request.scope.query);
                }
            }
            if queries.is_empty() {
                continue;
            }
            let query_index = state
                .last_query
                .and_then(|last| {
                    queries
                        .iter()
                        .position(|query| *query == last)
                        .map(|index| (index + 1) % queries.len())
                })
                .unwrap_or(0);
            let query = queries[query_index];
            let mut sources = Vec::new();
            for id in queue {
                let request = &state.requests[id];
                if !request.paused
                    && request.work.has_pending()
                    && request.scope.query == query
                    && state
                        .source_active
                        .get(&request.scope)
                        .copied()
                        .unwrap_or(0)
                        < self.source_window
                    && !sources.contains(&request.scope.source)
                {
                    sources.push(request.scope.source);
                }
            }
            let source_index = state
                .last_source
                .get(&query)
                .and_then(|last| {
                    sources
                        .iter()
                        .position(|source| source == last)
                        .map(|index| (index + 1) % sources.len())
                })
                .unwrap_or(0);
            let source = sources[source_index];
            let queue = match class {
                FileRangeClass::Demand => &mut state.demand,
                FileRangeClass::Prefetch => &mut state.prefetch,
            };
            let index = queue
                .iter()
                .position(|id| {
                    let request = &state.requests[id];
                    !request.paused
                        && request.work.has_pending()
                        && request.scope.query == query
                        && request.scope.source == source
                })
                .expect("eligible request");
            state.last_query = Some(query);
            state.last_source.insert(query, source);
            return queue.remove(index);
        }
        None
    }

    fn spawn_segment(self: &Arc<Self>, work: Dispatch) {
        let Dispatch {
            id,
            scope,
            file,
            cancellation,
            unit,
            observation,
            delivery,
        } = work;
        let slot = Arc::new(RangeSlot {
            service: Arc::clone(self),
            id,
            scope,
            result: Mutex::new(None),
        });
        let prepared = observation.run(|| {
            delivery.run(|| {
                let body: RangeIoBody = match unit {
                    DispatchUnit::Segment(Segment::Lookup {
                        probe,
                        offset,
                        backing,
                        present,
                    }) => Box::pin(async move {
                        plan_pages(*probe, offset, backing, present, &cancellation)
                    }),
                    DispatchUnit::Segment(Segment::Pages(segment, mut targets)) => {
                        Box::pin(async move {
                            segment
                                .run(&file, &cancellation, |offset, bytes| {
                                    let i = targets
                                        .partition_point(|target| target.start <= offset)
                                        - 1;
                                    let target = &mut targets[i];
                                    let at = (offset - target.start) as usize;
                                    target.bytes[at..at + bytes.len()].copy_from_slice(bytes);
                                })
                                .await?;
                            Ok(UnitOutput::Parts(targets))
                        })
                    }
                    DispatchUnit::Segment(Segment::Direct {
                        offset,
                        mut bytes,
                        index,
                    }) => {
                        let len = bytes.len() as u64;
                        Box::pin(async move {
                            file.read_source_into(
                                FileReadRange::Bounded {
                                    offset,
                                    length: len,
                                },
                                &mut bytes,
                                &cancellation,
                            )
                            .await
                            .map(|()| UnitOutput::Segment { index, bytes })
                        })
                    }
                    DispatchUnit::Stat(operation) => Box::pin(async move {
                        let output = match operation {
                            StatOperation::Size => {
                                StatOutput::Size(file.stat(&cancellation).await?)
                            }
                            StatOperation::Metadata => {
                                let pinned = file
                                    .access()
                                    .bind_metadata(file.identity().path(), &cancellation)
                                    .await?;
                                StatOutput::Pinned(Box::new(pinned.identity().clone()))
                            }
                            StatOperation::Pin(reference) => {
                                let pinned = file.pin_reference(reference, &cancellation).await?;
                                StatOutput::Pinned(Box::new(pinned.identity().clone()))
                            }
                        };
                        Ok(UnitOutput::Stat(output))
                    }),
                };
                let task: FileIoFuture = Box::pin(ObservedFileIo {
                    observation: observation.clone(),
                    delivery: delivery.clone(),
                    body: Some(body),
                    began: None,
                    slot: Some(Arc::clone(&slot)),
                });
                Ok(task)
            })
        });
        match prepared.and_then(|task| self.io_spawner.spawn(task)) {
            Ok(job) => job.detach(),
            Err(error) => slot.record(Err(error), 0),
        }
        drop(Arc::into_inner(slot));
    }

    fn complete_unit(
        &self,
        id: u64,
        scope: FileRangeScope,
        nanos: u64,
        result: FileResult<UnitOutput>,
    ) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.active -= 1;
        let source_active = state
            .source_active
            .get_mut(&scope)
            .expect("active range source");
        *source_active -= 1;
        if *source_active == 0 {
            state.source_active.remove(&scope);
        }
        if let Some(request) = state.requests.get_mut(&id) {
            request.active -= 1;
            match result {
                Ok(output) if !request.failed => {
                    let planned = matches!(output, UnitOutput::Planned { .. });
                    request.observation.run(|| request.work.record(output));
                    request.work.add_read_time(nanos);
                    if planned && !request.work.has_pending() {
                        match request.class {
                            FileRangeClass::Demand => state.demand.retain(|queued| *queued != id),
                            FileRangeClass::Prefetch => {
                                state.prefetch.retain(|queued| *queued != id)
                            }
                        }
                    }
                }
                Ok(output) => request.observation.run(|| drop(output)),
                Err(error) => self.fail_request_locked(&mut state, id, error),
            }
            if state
                .requests
                .get(&id)
                .is_some_and(|request| request.active == 0 && !request.work.has_pending())
            {
                self.finish_locked(&mut state, id);
            }
        }
        drop(state);
        self.changed.notify_waiters();
    }
}

#[cfg(test)]
pub(crate) use tests::GateSpawner;

#[cfg(test)]
mod tests;
