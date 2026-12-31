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

use std::fmt::{Debug, Formatter};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::UInt64Array;
use arrow::record_batch::RecordBatch;
use bytes::{Bytes, BytesMut};
use novarocks_connector_types::StorageAccessDomainId;

use crate::{
    BoundFile, FileCancellation, FileError, FileErrorKind, FileIdentity, FileIoRuntime,
    FileIoSpawner, FileResult, ParquetLeafPredicate,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileFormat {
    Parquet(ParquetInterpretationPolicy),
    Orc,
}

/// Whole-file probe limit shared by demand and speculative Parquet reads.
pub const SMALL_FILE_PROBE_MAX_BYTES: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileReadRange {
    WholeFile,
    Bounded { offset: u64, length: u64 },
}

impl FileReadRange {
    pub fn bounded(offset: u64, length: u64) -> FileResult<Self> {
        if length == 0 {
            return Err(crate::FileError::invalid(
                "bounded file read range length must be greater than zero",
            ));
        }
        offset
            .checked_add(length)
            .ok_or_else(|| crate::FileError::invalid("bounded file read range overflows"))?;
        Ok(Self::Bounded { offset, length })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileProjection {
    All,
    RootNames(Vec<String>),
    RootIndices(Vec<usize>),
    FieldIds(Vec<i32>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReaderSizing {
    pub max_read_rows: NonZeroUsize,
    /// Soft input sizing target for opening the decoder. Zero requests one
    /// row at a time when the projected row width is positive.
    pub max_read_bytes: u64,
}

/// Source-local cooperation with the caller that polls the decoder.
pub type FileReadTurn =
    Arc<dyn Fn() -> Option<futures::future::BoxFuture<'static, ()>> + Send + Sync>;

#[derive(Clone)]
pub struct FileReadContext {
    pub cancellation: FileCancellation,
    pub deadline: Option<Instant>,
    pub runtime: Arc<dyn FileIoRuntime>,
    pub io_spawner: Arc<dyn FileIoSpawner>,
    /// The shared scan I/O an execution-attempt read goes through, bound to
    /// the source the read is for. Without it a read goes straight to the
    /// object store.
    pub range: Option<crate::FileRangeBinding>,
    pub turn: Option<FileReadTurn>,
}

/// One immutable, contiguous backing prepared for an exact authorized file.
/// The retained capacity belongs to the original allocation, even when a
/// decoder later borrows only a slice of its bytes.
/// A clone is a private alias only. Move the original to transfer pending delivery.
pub struct PreparedFileInput {
    location: [u8; 32],
    access_domain: StorageAccessDomainId,
    identity: FileIdentity,
    offset: u64,
    end: u64,
    bytes: Bytes,
    retained_backing_capacity: usize,
    pending: Option<PendingRead>,
}

/// What one completed read reports beside its bytes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReadReceipt {
    /// Bytes served by the shared cache.
    pub(crate) cached: usize,
    /// Summed duration of the reads. Queueing before a read, and the time its
    /// bytes wait for a reader, are excluded.
    pub(crate) nanos: u64,
}

impl ReadReceipt {
    pub(crate) fn since(began: std::time::Instant, cached: usize) -> Self {
        Self {
            cached,
            nanos: elapsed_nanos(began),
        }
    }
}

pub(crate) fn elapsed_nanos(began: std::time::Instant) -> u64 {
    u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

struct PendingRead {
    recorder: Option<novarocks_connector_api::connector::ConnectorIoBytesRecorder>,
    meter: Option<Arc<crate::file_system_cache::disk::DiskCounters>>,
    receipt: ReadReceipt,
    bytes: usize,
}

impl Clone for PreparedFileInput {
    fn clone(&self) -> Self {
        Self {
            location: self.location,
            access_domain: self.access_domain,
            identity: self.identity.clone(),
            offset: self.offset,
            end: self.end,
            bytes: self.bytes.clone(),
            retained_backing_capacity: self.retained_backing_capacity,
            pending: None,
        }
    }
}

impl Debug for PreparedFileInput {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedFileInput")
            .field("access_domain", &self.access_domain)
            .field("identity", &self.identity)
            .field("range", &self.range())
            .field("retained_backing_capacity", &self.retained_backing_capacity)
            .finish_non_exhaustive()
    }
}

impl PreparedFileInput {
    pub fn new(file: &BoundFile, offset: u64, backing: BytesMut) -> FileResult<Self> {
        let capacity = backing.capacity();
        Self::from_completed(
            file,
            offset,
            backing.freeze(),
            capacity,
            0,
            ReadReceipt::default(),
        )
    }

    pub(crate) fn from_completed(
        file: &BoundFile,
        offset: u64,
        bytes: Bytes,
        retained_backing_capacity: usize,
        missing_bytes: usize,
        receipt: ReadReceipt,
    ) -> FileResult<Self> {
        if bytes.is_empty() {
            return Err(FileError::invalid("prepared file input must be nonempty"));
        }
        if retained_backing_capacity < bytes.len() {
            return Err(FileError::invalid(
                "prepared file input capacity is smaller than its bytes",
            ));
        }
        let length = u64::try_from(bytes.len()).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "prepared file input length exceeds address space",
            )
        })?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| FileError::invalid("prepared file input range overflows"))?;
        if end > file.identity().file_size() {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                "prepared file input exceeds bound file length",
            ));
        }
        Ok(Self {
            location: file.location_digest(),
            access_domain: file.access_domain(),
            identity: file.identity().clone(),
            offset,
            end,
            bytes,
            retained_backing_capacity,
            pending: (missing_bytes != 0).then(|| PendingRead {
                recorder: file.recorder().cloned(),
                meter: file.disk_counters().cloned(),
                receipt,
                bytes: missing_bytes,
            }),
        })
    }

    /// Settle only the newly fetched bytes, at first reader consumption.
    pub fn accept(&mut self) {
        if let Some(pending) = self.pending.take() {
            if let Some(recorder) = pending.recorder {
                recorder.record_read(pending.bytes as u64, pending.receipt.nanos);
                if pending.receipt.cached != 0 {
                    recorder.record_cache(pending.receipt.cached as u64);
                }
            }
            if let Some(meter) = pending.meter {
                meter.accept(pending.receipt.cached);
            }
        }
    }

    pub(crate) fn overlap(&self, range: Range<u64>) -> Option<Range<u64>> {
        let start = range.start.max(self.offset);
        let end = range.end.min(self.end);
        (start < end).then_some(start..end)
    }

    pub fn access_domain(&self) -> StorageAccessDomainId {
        self.access_domain
    }

    pub fn identity(&self) -> &FileIdentity {
        &self.identity
    }

    pub fn range(&self) -> Range<u64> {
        self.offset..self.end
    }

    pub fn retained_backing_capacity(&self) -> usize {
        self.retained_backing_capacity
    }

    pub(crate) fn validate_for(&self, file: &BoundFile) -> FileResult<()> {
        if let Some(binding) = file.disk_binding() {
            binding.check_range(&self.range())?;
        }
        if self.access_domain != file.access_domain()
            || self.identity != *file.identity()
            || self.location != file.location_digest()
        {
            return Err(FileError::invalid(
                "prepared file input authorization domain or file identity mismatch",
            ));
        }
        Ok(())
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

impl FileReadContext {
    pub(crate) async fn cooperate(&self) -> FileResult<()> {
        self.check_active()?;
        if let Some(turn) = &self.turn
            && let Some(yielded) = turn()
        {
            yielded.await;
        }
        self.check_active()
    }

    /// The read's stop bounded by its deadline: what every wait of the read
    /// observes.
    pub fn bounded_cancellation(&self) -> FileCancellation {
        self.cancellation.clone().with_deadline(self.deadline)
    }

    pub fn check_active(&self) -> FileResult<()> {
        self.cancellation.check()?;
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(crate::FileError::deadline(
                "file operation deadline exceeded",
            ));
        }
        Ok(())
    }
}

impl Debug for FileReadContext {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileReadContext")
            .field("cancellation", &self.cancellation)
            .field("deadline", &self.deadline)
            .field("range", &self.range)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct FileReadRequest {
    pub file: BoundFile,
    pub format: FileFormat,
    pub range: FileReadRange,
    pub projection: FileProjection,
    pub sizing: ReaderSizing,
    /// Leaf domains every returned row group may still satisfy. They narrow
    /// what is read and never replace the caller's own row check.
    pub predicates: Arc<[ParquetLeafPredicate]>,
    /// The only row groups this read may use, by file ordinal. `None` leaves
    /// the choice to the byte range.
    pub row_groups: Option<Vec<usize>>,
    pub options: FileReaderOptions,
    pub prepared_input: Option<PreparedFileInput>,
    pub context: FileReadContext,
}

/// How a file reader interprets optional Arrow schema metadata in a Parquet footer.
///
/// Table formats select this policy explicitly; it never changes raw physical
/// facts, including field IDs or ordered key/value metadata. Scan-local reuse requires
/// the same interpretation policy.
// Design: ADR-0213 (docs/adr/ADR-0213-iceberg-read-interpretation-and-current-write-authority.md)
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ParquetInterpretationPolicy {
    UseArrowHint,
    SkipArrowHint,
    /// Derive decoder-only byte-array carriers from the standard schema.
    DerivedByteRepresentation {
        preserve_top_level_dictionary: bool,
    },
}

impl ParquetInterpretationPolicy {
    pub(crate) fn arrow_options(self) -> parquet::arrow::arrow_reader::ArrowReaderOptions {
        parquet::arrow::arrow_reader::ArrowReaderOptions::new()
            .with_skip_arrow_metadata(self != Self::UseArrowHint)
    }
}

/// Reader-open policy that remains local to the neutral filesystem boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileReaderOptions {
    pub enable_parquet_reader_page_index: bool,
    pub coalesce_reads: bool,
    pub coalesce_max_bytes: u64,
    pub coalesce_max_gap: u64,
}

impl Default for FileReaderOptions {
    fn default() -> Self {
        Self {
            enable_parquet_reader_page_index: false,
            coalesce_reads: true,
            coalesce_max_bytes: 8 * 1024 * 1024,
            coalesce_max_gap: 1024 * 1024,
        }
    }
}

#[derive(Debug)]
pub struct FileBatch {
    pub batch: RecordBatch,
    pub physical_row_positions: Option<UInt64Array>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FileMetricsSnapshot {
    pub bytes_read: u64,
    pub read_requests: u64,
    pub rows_decoded: u64,
    pub batches_delivered: u64,
    pub io_time_ns: u64,
    pub decode_time_ns: u64,
    pub row_groups_read: u64,
    pub row_groups_pruned: u64,
    /// In-range stripes reached by the reader, including count-only reads.
    pub orc_stripes_considered: u64,
    /// Stripes excluded by statistics before opening any data streams.
    pub orc_stripes_pruned: u64,
    /// Stripes whose projected data streams were opened successfully.
    pub orc_stripes_opened: u64,
    pub delayed_materialization_ranges: u64,
    pub page_index_attempts: u64,
    pub page_index_fallbacks: u64,
    pub page_index_rows_considered: u64,
    pub page_index_rows_pruned: u64,
    pub partial_prefetch_copy_bytes: u64,
}

impl From<FileMetricsSnapshot>
    for novarocks_connector_api::connector::read_stack::PageSourceFileMetrics
{
    fn from(metrics: FileMetricsSnapshot) -> Self {
        Self {
            bytes_read: metrics.bytes_read,
            read_requests: metrics.read_requests,
            rows_decoded: metrics.rows_decoded,
            batches_delivered: metrics.batches_delivered,
            io_time_ns: metrics.io_time_ns,
            decode_time_ns: metrics.decode_time_ns,
            row_groups_read: metrics.row_groups_read,
            row_groups_pruned: metrics.row_groups_pruned,
            orc_stripes_considered: metrics.orc_stripes_considered,
            orc_stripes_pruned: metrics.orc_stripes_pruned,
            orc_stripes_opened: metrics.orc_stripes_opened,
            delayed_materialization_ranges: metrics.delayed_materialization_ranges,
            page_index_attempts: metrics.page_index_attempts,
            page_index_fallbacks: metrics.page_index_fallbacks,
            page_index_rows_considered: metrics.page_index_rows_considered,
            page_index_rows_pruned: metrics.page_index_rows_pruned,
        }
    }
}

pub trait FileBatchReader: Send {
    fn next_batch(&mut self) -> FileResult<Option<FileBatch>>;

    fn close(&mut self) -> FileResult<()>;

    fn metrics_snapshot(&self) -> FileMetricsSnapshot;

    /// Configured decoder batch limit, if the file has rows to decode.
    fn reader_batch_rows(&self) -> Option<usize>;
}
