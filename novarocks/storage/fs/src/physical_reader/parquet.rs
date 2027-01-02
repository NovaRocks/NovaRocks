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

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::UInt64Array;
use arrow::datatypes::SchemaRef;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, RowSelection};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::basic::{SortOrder, Type as ParquetType};
use parquet::file::FOOTER_SIZE;
use parquet::file::metadata::{
    FooterTail, PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder,
    ParquetMetaDataReader, RowGroupMetaData,
};
use parquet::file::statistics::Statistics;

use super::chunk_reader::{BoundChunkReader, ReaderMetrics, SmallFileBuffer};
use super::range_io::{coalesce_ranges, read_decoder_ranges, read_decoder_ranges_async};
use crate::{
    BoundFile, FileBatch, FileBatchReader, FileError, FileErrorKind, FileFormat, FileIdentity,
    FileMetricsSnapshot, FileProjection, FileReadContext, FileReadRange, FileReadRequest,
    FileReaderOptions, FileResult, ParquetInterpretationPolicy, ParquetLeafPredicate,
    PreparedFileInput,
};
use novarocks_connector_types::StorageAccessDomainId;

mod leaf_facts;
mod leaves;
pub use leaves::{
    ParquetLeafBatch, ParquetLeafColumn, ParquetLeafFooter, ParquetLeafOptions, ParquetLeafReader,
    ParquetLeafValues,
};
mod page_index;
mod representation;

use leaf_facts::LeafTranslation;
use page_index::{IndexedFooter, PageIndexLeaves, PageRows, page_rows};

/// Upper bounds for a footer inspection. They cap metadata retained before a
/// connector has chosen any scan units and deliberately do not depend on a
/// connector's own facts budget.
pub const MAX_PARQUET_INSPECTION_ROW_GROUPS: usize = 65_536;
pub const MAX_PARQUET_INSPECTION_PHYSICAL_COLUMNS: usize = 4_096;
pub const MAX_PARQUET_INSPECTION_STATISTIC_CELLS: usize = 1_048_576;
pub const MAX_PARQUET_INSPECTION_STATISTIC_VALUE_BYTES: usize = 64 * 1024;

/// Connector-neutral physical layout of one Parquet row group.
///
/// The descriptor intentionally exposes only facts from the immutable file
/// footer. Table formats decide whether and how those facts become scan work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParquetRowGroupLayout {
    pub ordinal: u32,
    pub compressed_bytes: u64,
    pub row_count: u64,
}

/// A primitive Parquet leaf from the immutable footer schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParquetPhysicalColumn {
    ordinal: u32,
    path: Vec<String>,
    field_id: Option<i32>,
    physical_type: ParquetPhysicalType,
    sort_order: ParquetStatisticsSortOrder,
}

impl ParquetPhysicalColumn {
    pub fn ordinal(&self) -> u32 {
        self.ordinal
    }

    pub fn path(&self) -> &[String] {
        &self.path
    }

    pub fn field_id(&self) -> Option<i32> {
        self.field_id
    }

    pub fn physical_type(&self) -> ParquetPhysicalType {
        self.physical_type
    }

    pub fn sort_order(&self) -> ParquetStatisticsSortOrder {
        self.sort_order
    }
}

/// The primitive physical representation used by a Parquet leaf.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParquetPhysicalType {
    Boolean,
    Int32,
    Int64,
    Int96,
    Float,
    Double,
    ByteArray,
    FixedLenByteArray,
}

/// The ordering declared by the Parquet schema for statistics aggregation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParquetStatisticsSortOrder {
    Signed,
    Unsigned,
    Undefined,
    TotalOrder,
    Int96Timestamp,
}

/// A decoded value from a Parquet footer statistic. This deliberately retains
/// physical values only; connector-specific logical coercion belongs above FS.
#[derive(Clone, Debug, PartialEq)]
pub enum ParquetStatisticsValue {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Int96([u32; 3]),
    Float(f32),
    Double(f64),
    ByteArray(Vec<u8>),
    FixedLenByteArray(Vec<u8>),
}

/// Raw footer statistics for one row-group/physical-column cell.
///
/// `min` and `max` remain absent when the writer did not provide usable
/// values. Exactness and ordering are surfaced separately so consumers cannot
/// silently treat truncated or legacy bounds as exact facts.
#[derive(Clone, Debug, PartialEq)]
pub struct ParquetColumnStatistics {
    null_count: Option<u64>,
    min: Option<ParquetStatisticsValue>,
    max: Option<ParquetStatisticsValue>,
    min_is_exact: bool,
    max_is_exact: bool,
    min_max_deprecated: bool,
    min_max_backwards_compatible: bool,
    sort_order: ParquetStatisticsSortOrder,
}

impl ParquetColumnStatistics {
    pub fn null_count(&self) -> Option<u64> {
        self.null_count
    }

    pub fn min(&self) -> Option<&ParquetStatisticsValue> {
        self.min.as_ref()
    }

    pub fn max(&self) -> Option<&ParquetStatisticsValue> {
        self.max.as_ref()
    }

    pub fn min_is_exact(&self) -> bool {
        self.min_is_exact
    }

    pub fn max_is_exact(&self) -> bool {
        self.max_is_exact
    }

    pub fn min_max_deprecated(&self) -> bool {
        self.min_max_deprecated
    }

    pub fn min_max_backwards_compatible(&self) -> bool {
        self.min_max_backwards_compatible
    }

    pub fn sort_order(&self) -> ParquetStatisticsSortOrder {
        self.sort_order
    }
}

/// Immutable, bounded snapshot of one authorized Parquet footer.
///
/// The private reader metadata keeps the exact footer snapshot alive. Public
/// accessors expose only copied schema/layout/statistics facts and never open
/// data pages or construct a decoder.
#[derive(Clone, Debug)]
pub struct ParquetMetadataInspection {
    footer: Arc<ArrowReaderMetadata>,
    policy: ParquetInterpretationPolicy,
    storage_bytes_read: u64,
    access_domain: StorageAccessDomainId,
    identity: FileIdentity,
    /// The footer with its page indexes, loaded once for every reader of this
    /// inspection that needs them.
    indexed_footer: Arc<tokio::sync::OnceCell<IndexedFooter>>,
    small_file: SmallFileBuffer,
    schema: SchemaRef,
    physical_columns: Vec<ParquetPhysicalColumn>,
    row_groups: Vec<ParquetRowGroupLayout>,
    statistics: Vec<Vec<Option<ParquetColumnStatistics>>>,
    split_layout: Option<Arc<SplitLayout>>,
}

#[derive(Debug)]
struct SplitLayout {
    range: FileReadRange,
    projected_roots: Vec<usize>,
    decoder: representation::DecoderLayout,
}

impl ParquetMetadataInspection {
    /// Freeze this split's layout before late pruning narrows individual
    /// decoder opens. The provider supplies the roots eligible for dictionary
    /// output from its column bindings.
    pub fn with_split_layout(
        mut self,
        range: FileReadRange,
        projection: &FileProjection,
        mut dictionary_roots: Vec<usize>,
    ) -> FileResult<Self> {
        let builder = ParquetPushDecoderBuilder::new_with_metadata(self.footer.as_ref().clone());
        let projected_roots = projection_roots(&builder, projection)?;
        dictionary_roots.sort_unstable();
        dictionary_roots.dedup();
        if !dictionary_roots
            .iter()
            .all(|root| projected_roots.binary_search(root).is_ok())
        {
            return Err(FileError::invalid(
                "Parquet split dictionary roots must belong to its physical projection",
            ));
        }
        let groups = if dictionary_roots.is_empty() {
            Vec::new()
        } else {
            row_groups_in_range(self.footer.metadata(), range)?
        };
        let decoder = representation::decoder_layout(
            &self.footer,
            &projected_roots,
            &groups,
            &dictionary_roots,
            self.policy,
        )?;
        self.split_layout = Some(Arc::new(SplitLayout {
            range,
            projected_roots,
            decoder,
        }));
        Ok(self)
    }

    /// The provider-selected interpretation used by this inspection.
    pub fn interpretation_policy(&self) -> ParquetInterpretationPolicy {
        self.policy
    }

    /// Complete original physical footer, including the schema tree and ordered
    /// key/value pairs. Arrow hints never rewrite these file facts.
    pub fn raw_metadata(&self) -> &Arc<ParquetMetaData> {
        self.footer.metadata()
    }

    /// Storage bytes fetched by this footer inspection, including a small-file
    /// file buffer when the shared range reader used one.
    pub fn storage_bytes_read(&self) -> u64 {
        self.storage_bytes_read
    }

    pub fn access_domain(&self) -> StorageAccessDomainId {
        self.access_domain
    }

    pub fn identity(&self) -> &FileIdentity {
        &self.identity
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn physical_columns(&self) -> &[ParquetPhysicalColumn] {
        &self.physical_columns
    }

    pub fn row_groups(&self) -> &[ParquetRowGroupLayout] {
        &self.row_groups
    }

    /// The row groups of `range` whose statistics admit a row satisfying every
    /// predicate, by file ordinal. This is the choice a reader of the same
    /// range and predicates makes for itself; it reads nothing.
    pub fn candidate_row_groups(
        &self,
        range: FileReadRange,
        predicates: &[ParquetLeafPredicate],
    ) -> FileResult<Vec<u32>> {
        select_row_groups(self.footer.metadata(), range, None, predicates)?
            .into_iter()
            .map(|group| {
                u32::try_from(group.ordinal).map_err(|_| {
                    FileError::new(
                        FileErrorKind::Corrupt,
                        "Parquet row-group ordinal overflows",
                    )
                })
            })
            .collect()
    }

    /// Returns the footer statistics for a physical column in one row group.
    /// Unknown ordinals and cells without a statistics struct both return
    /// `None`; callers must therefore retain their requested identities.
    pub fn column_statistics(
        &self,
        row_group_ordinal: u32,
        physical_column_ordinal: u32,
    ) -> Option<&ParquetColumnStatistics> {
        self.statistics
            .get(usize::try_from(row_group_ordinal).ok()?)?
            .get(usize::try_from(physical_column_ordinal).ok()?)?
            .as_ref()
    }

    /// Internal readers use this only to ensure the inspection owns the same
    /// immutable footer snapshot for its full lifetime.
    #[allow(dead_code)]
    pub(crate) fn footer(&self) -> &ArrowReaderMetadata {
        &self.footer
    }

    /// The footer with the page indexes `leaves` names, loaded for this open
    /// unless a completed load is already shared.
    fn indexed_metadata(
        &self,
        chunk_reader: &BoundChunkReader,
        leaves: &PageIndexLeaves,
    ) -> FileResult<ArrowReaderMetadata> {
        if let Some(indexed) = self.indexed_footer.get() {
            return indexed.metadata_for(leaves);
        }
        let indexed =
            IndexedFooter::load_blocking(&self.footer, chunk_reader, leaves, self.policy)?;
        let metadata = indexed.metadata_for(leaves)?;
        // An awaited load may be under way; it keeps its own copy.
        let _ = self.indexed_footer.set(indexed);
        Ok(metadata)
    }

    /// Awaited [`Self::indexed_metadata`]; concurrent readers share one load.
    async fn indexed_metadata_async(
        &self,
        chunk_reader: &BoundChunkReader,
        leaves: &PageIndexLeaves,
        context: &FileReadContext,
    ) -> FileResult<ArrowReaderMetadata> {
        self.indexed_footer
            .get_or_try_init(|| {
                IndexedFooter::load(&self.footer, chunk_reader, leaves, context, self.policy)
            })
            .await?
            .metadata_for(leaves)
    }

    /// Whether a read of `file` under `policy` may use this footer.
    fn check_reader(
        &self,
        file: &BoundFile,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<()> {
        if self.policy != policy {
            return Err(FileError::invalid(
                "Parquet inspection interpretation policy does not match reader policy",
            ));
        }
        if self.access_domain != file.access_domain() || self.identity != *file.identity() {
            return Err(FileError::invalid(
                "Parquet inspection belongs to a different file identity or access domain",
            ));
        }
        Ok(())
    }
}

fn load_metadata(
    chunk_reader: &BoundChunkReader,
    policy: ParquetInterpretationPolicy,
    operation: &'static str,
) -> FileResult<ArrowReaderMetadata> {
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .parse_and_finish(chunk_reader)
        .map_err(|error| parquet_error(operation, error))?;
    bind_footer(metadata, chunk_reader.file_size(), policy, operation)
}

async fn load_metadata_async(
    chunk_reader: &BoundChunkReader,
    policy: ParquetInterpretationPolicy,
    context: &FileReadContext,
    operation: &'static str,
) -> FileResult<ArrowReaderMetadata> {
    let mut decoder = ParquetMetaDataPushDecoder::try_new(chunk_reader.file_size())
        .map_err(|error| parquet_error(operation, error))?
        .with_page_index_policy(PageIndexPolicy::Skip);
    let metadata = decode_metadata(&mut decoder, chunk_reader, context, operation).await?;
    bind_footer(metadata, chunk_reader.file_size(), policy, operation)
}

// The push decoder and range planner both use ColumnChunkMetaData::byte_range.
// Remove unusable dictionary offsets before either can observe them. Keep the
// ordinary path allocation-free and retain page indexes and all other facts.
fn normalize_chunks(metadata: ParquetMetaData, size: u64) -> FileResult<ParquetMetaData> {
    let mut changed = false;
    for group in metadata.row_groups() {
        for column in group.columns() {
            let data = column.data_page_offset();
            if data < 0
                || column.compressed_size() < 0
                || (group.num_rows() > 0 && (data == 0 || data as u64 >= size))
            {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    "Invalid Parquet column offset or length",
                ));
            }
            changed |= invalid_dictionary(column);
        }
    }
    if !changed {
        return Ok(metadata);
    }
    let mut builder = metadata.into_builder();
    let groups = builder
        .take_row_groups()
        .into_iter()
        .map(|group| {
            if !group.columns().iter().any(invalid_dictionary) {
                return Ok(group);
            }
            let mut group = group.into_builder();
            let columns = group
                .take_columns()
                .into_iter()
                .map(|column| {
                    if invalid_dictionary(&column) {
                        column
                            .into_builder()
                            .set_dictionary_page_offset(None)
                            .build()
                    } else {
                        Ok(column)
                    }
                })
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            group.set_column_metadata(columns).build()
        })
        .collect::<parquet::errors::Result<Vec<_>>>()
        .map_err(|e| parquet_error("normalize Parquet column offsets", e))?;
    Ok(builder.set_row_groups(groups).build())
}

fn invalid_dictionary(column: &parquet::file::metadata::ColumnChunkMetaData) -> bool {
    column
        .dictionary_page_offset()
        .is_some_and(|dict| dict <= 0 || dict >= column.data_page_offset())
}

fn bind_footer(
    metadata: ParquetMetaData,
    size: u64,
    policy: ParquetInterpretationPolicy,
    operation: &'static str,
) -> FileResult<ArrowReaderMetadata> {
    ArrowReaderMetadata::try_new(
        Arc::new(normalize_chunks(metadata, size)?),
        policy
            .arrow_options()
            .with_page_index_policy(PageIndexPolicy::Skip),
    )
    .map_err(|error| parquet_error(operation, error))
}

async fn decode_metadata(
    decoder: &mut ParquetMetaDataPushDecoder,
    chunk_reader: &BoundChunkReader,
    context: &FileReadContext,
    operation: &'static str,
) -> FileResult<ParquetMetaData> {
    loop {
        match decoder
            .try_decode()
            .map_err(|error| parquet_error(operation, error))?
        {
            DecodeResult::Data(metadata) => return Ok(metadata),
            DecodeResult::NeedsData(ranges) => {
                context.check_active()?;
                let mut data = Vec::with_capacity(ranges.len());
                for range in &ranges {
                    let length = usize::try_from(range.end - range.start).map_err(|_| {
                        FileError::new(
                            FileErrorKind::ResourceExhausted,
                            "Parquet metadata range is too large",
                        )
                    })?;
                    data.push(chunk_reader.read_bytes_async(range.start, length).await?);
                }
                decoder
                    .push_ranges(ranges, data)
                    .map_err(|error| parquet_error(operation, error))?;
            }
            DecodeResult::Finished => {
                return Err(FileError::new(
                    FileErrorKind::Internal,
                    format!("{operation}: metadata decoder finished without metadata"),
                ));
            }
        }
    }
}

/// Plan the projected column-chunk ranges of the selected row groups from an
/// inspected footer, without reading anything. A later demand still asks the
/// push decoder for its authoritative ranges; this plan is safe for bounded
/// preparation.
pub fn plan_parquet_input_ranges(
    request: &FileReadRequest,
    inspection: &ParquetMetadataInspection,
) -> FileResult<Vec<FileReadRange>> {
    let FileFormat::Parquet(policy) = request.format else {
        return Err(FileError::invalid(
            "Parquet input planning requires Parquet format",
        ));
    };
    request.context.check_active()?;
    inspection.check_reader(&request.file, policy)?;
    let builder = ParquetPushDecoderBuilder::new_with_metadata(inspection.footer.as_ref().clone());
    let projection = ProjectionMask::roots(
        builder.parquet_schema(),
        projection_roots(&builder, &request.projection)?,
    );
    let parquet = inspection.footer.metadata();
    let mut ranges = Vec::new();
    for group in select_row_groups(
        parquet,
        request.range,
        request.row_groups.as_deref(),
        &request.predicates,
    )? {
        request.context.check_active()?;
        for (leaf, column) in parquet
            .row_group(group.ordinal)
            .columns()
            .iter()
            .enumerate()
        {
            if !projection.leaf_included(leaf) {
                continue;
            }
            let (start, length) = column.byte_range();
            let end = start.checked_add(length).ok_or_else(|| {
                FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet column byte range overflows",
                )
            })?;
            if start < end {
                ranges.push(start..end);
            }
        }
    }
    coalesce_ranges(
        &ranges,
        request.file.identity().file_size(),
        request.options,
    )?
    .into_iter()
    .map(|group| FileReadRange::bounded(group.range.start, group.range.end - group.range.start))
    .collect()
}

/// Read and freeze the Parquet footer for this scan.
pub fn inspect_parquet_metadata(
    file: BoundFile,
    context: FileReadContext,
    policy: ParquetInterpretationPolicy,
) -> FileResult<ParquetMetadataInspection> {
    inspect_parquet_metadata_inner(file, context, None, policy)
}

/// Awaited [`inspect_parquet_metadata`] for a caller that must not block: the
/// footer's ranges are awaited through the chunk reader, which reads through
/// the source's range service.
pub async fn inspect_parquet_metadata_async(
    file: BoundFile,
    context: FileReadContext,
    policy: ParquetInterpretationPolicy,
) -> FileResult<ParquetMetadataInspection> {
    let inspection = InspectionReader::try_new(file, context, None, policy)?;
    let metadata = load_metadata_async(
        &inspection.chunk_reader,
        policy,
        &inspection.context,
        "inspect Parquet metadata",
    )
    .await?;
    inspection.finish(metadata)
}

/// Determine the complete footer suffix from an authorized prepared tail.
/// The caller can request this range with `try_start_with_present` so only the
/// missing prefix reaches storage, then parse it on scan CPU.
pub fn parquet_footer_range(
    file: &BoundFile,
    tail: &PreparedFileInput,
) -> FileResult<FileReadRange> {
    tail.validate_for(file)?;
    let file_size = file.identity().file_size();
    let tail_range = tail.range();
    if file_size < FOOTER_SIZE as u64
        || tail_range.end != file_size
        || tail_range.start > file_size - FOOTER_SIZE as u64
    {
        return Err(FileError::new(
            FileErrorKind::Corrupt,
            "prepared Parquet tail does not cover the file footer",
        ));
    }
    let footer = &tail.bytes()[tail.bytes().len() - FOOTER_SIZE..];
    let footer: &[u8; FOOTER_SIZE] = footer.try_into().expect("exact footer slice");
    let footer = FooterTail::try_new(footer)
        .map_err(|error| parquet_error("decode prepared Parquet footer", error))?;
    if footer.is_encrypted_footer() {
        return Err(FileError::unsupported(
            "encrypted Parquet footer is not supported by prepared inspection",
        ));
    }
    let suffix_length = footer
        .metadata_length()
        .checked_add(FOOTER_SIZE)
        .ok_or_else(|| FileError::new(FileErrorKind::Corrupt, "Parquet footer length overflows"))?;
    let suffix_length = u64::try_from(suffix_length).map_err(|_| {
        FileError::new(
            FileErrorKind::Corrupt,
            "Parquet footer length exceeds address space",
        )
    })?;
    if suffix_length > file_size {
        return Err(FileError::new(
            FileErrorKind::Corrupt,
            "Parquet footer length exceeds bound file length",
        ));
    }
    FileReadRange::bounded(file_size - suffix_length, suffix_length)
}

/// Parse prepared footer bytes without another object request.
pub fn inspect_parquet_metadata_from_prepared(
    file: BoundFile,
    prepared: PreparedFileInput,
    context: FileReadContext,
    policy: ParquetInterpretationPolicy,
) -> FileResult<ParquetMetadataInspection> {
    let required = parquet_footer_range(&file, &prepared)?;
    let FileReadRange::Bounded { offset, .. } = required else {
        unreachable!("footer range is bounded")
    };
    if prepared.range().start > offset {
        return Err(FileError::invalid(
            "prepared Parquet input does not cover the complete footer",
        ));
    }
    let mut context = context;
    context.range = None;
    inspect_parquet_metadata_inner(file, context, Some(prepared), policy)
}

fn inspect_parquet_metadata_inner(
    file: BoundFile,
    context: FileReadContext,
    prepared: Option<PreparedFileInput>,
    policy: ParquetInterpretationPolicy,
) -> FileResult<ParquetMetadataInspection> {
    let inspection = InspectionReader::try_new(file, context, prepared, policy)?;
    let metadata = load_metadata(&inspection.chunk_reader, policy, "inspect Parquet metadata")?;
    inspection.finish(metadata)
}

/// One footer inspection before and after its metadata is in hand; only
/// obtaining the metadata differs between the blocking and awaited paths.
struct InspectionReader {
    chunk_reader: BoundChunkReader,
    context: FileReadContext,
    access_domain: StorageAccessDomainId,
    identity: FileIdentity,
    policy: ParquetInterpretationPolicy,
}

impl InspectionReader {
    fn try_new(
        file: BoundFile,
        context: FileReadContext,
        prepared: Option<PreparedFileInput>,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<Self> {
        context.check_active()?;
        let access_domain = file.access_domain();
        let identity = file.identity().clone();
        let chunk_reader =
            BoundChunkReader::new(file, context.clone(), Arc::new(ReaderMetrics::default()))
                .with_prepared_input(prepared)?;
        Ok(Self {
            chunk_reader,
            context,
            access_domain,
            identity,
            policy,
        })
    }

    fn finish(self, metadata: ArrowReaderMetadata) -> FileResult<ParquetMetadataInspection> {
        let InspectionReader {
            chunk_reader,
            context,
            access_domain,
            identity,
            policy,
        } = self;
        finish_inspection(
            metadata,
            &chunk_reader,
            &context,
            access_domain,
            identity,
            policy,
        )
    }
}

fn finish_inspection(
    metadata: ArrowReaderMetadata,
    chunk_reader: &BoundChunkReader,
    context: &FileReadContext,
    access_domain: StorageAccessDomainId,
    identity: FileIdentity,
    policy: ParquetInterpretationPolicy,
) -> FileResult<ParquetMetadataInspection> {
    context.check_active()?;
    let parquet = metadata.metadata();
    if parquet.num_row_groups() > MAX_PARQUET_INSPECTION_ROW_GROUPS {
        return Err(FileError::new(
            FileErrorKind::ResourceExhausted,
            format!(
                "Parquet row-group count {} exceeds inspection bound {MAX_PARQUET_INSPECTION_ROW_GROUPS}",
                parquet.num_row_groups()
            ),
        ));
    }
    let schema_descriptor = parquet.file_metadata().schema_descr();
    if schema_descriptor.num_columns() > MAX_PARQUET_INSPECTION_PHYSICAL_COLUMNS {
        return Err(FileError::new(
            FileErrorKind::ResourceExhausted,
            format!(
                "Parquet physical-column count {} exceeds inspection bound {MAX_PARQUET_INSPECTION_PHYSICAL_COLUMNS}",
                schema_descriptor.num_columns()
            ),
        ));
    }
    let statistic_cells = parquet
        .num_row_groups()
        .checked_mul(schema_descriptor.num_columns())
        .ok_or_else(|| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "Parquet statistic-cell count overflows inspection accounting",
            )
        })?;
    if statistic_cells > MAX_PARQUET_INSPECTION_STATISTIC_CELLS {
        return Err(FileError::new(
            FileErrorKind::ResourceExhausted,
            format!(
                "Parquet statistic-cell count {statistic_cells} exceeds inspection bound {MAX_PARQUET_INSPECTION_STATISTIC_CELLS}",
            ),
        ));
    }

    let physical_columns = schema_descriptor
        .columns()
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            let ordinal = u32::try_from(ordinal).map_err(|_| {
                FileError::new(
                    FileErrorKind::ResourceExhausted,
                    "Parquet physical-column ordinal does not fit u32",
                )
            })?;
            let basic = column.self_type().get_basic_info();
            Ok(ParquetPhysicalColumn {
                ordinal,
                path: column.path().parts().to_vec(),
                field_id: basic.has_id().then(|| basic.id()),
                physical_type: parquet_physical_type(column.physical_type()),
                sort_order: parquet_sort_order(column.sort_order()),
            })
        })
        .collect::<FileResult<Vec<_>>>()?;
    let row_groups = parquet
        .row_groups()
        .iter()
        .enumerate()
        .map(|(ordinal, row_group)| {
            context.check_active()?;
            let ordinal = u32::try_from(ordinal).map_err(|_| {
                FileError::new(
                    FileErrorKind::ResourceExhausted,
                    "Parquet row-group ordinal does not fit u32",
                )
            })?;
            let compressed_bytes = u64::try_from(row_group.compressed_size()).map_err(|_| {
                FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet row-group compressed size is negative",
                )
            })?;
            let row_count = u64::try_from(row_group.num_rows()).map_err(|_| {
                FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet row-group row count is negative",
                )
            })?;
            Ok(ParquetRowGroupLayout {
                ordinal,
                compressed_bytes,
                row_count,
            })
        })
        .collect::<FileResult<Vec<_>>>()?;
    let statistics = parquet
        .row_groups()
        .iter()
        .map(|row_group| {
            context.check_active()?;
            if row_group.columns().len() != physical_columns.len() {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet row group physical-column count disagrees with footer schema",
                ));
            }
            row_group
                .columns()
                .iter()
                .zip(&physical_columns)
                .map(|(column, physical)| {
                    context.check_active()?;
                    let descriptor = column.column_descr();
                    if descriptor.path().parts() != physical.path() {
                        return Err(FileError::new(
                            FileErrorKind::Corrupt,
                            "Parquet row group physical-column path disagrees with footer schema",
                        ));
                    }
                    column
                        .statistics()
                        .map(|statistics| {
                            extract_parquet_column_statistics(statistics, physical.sort_order())
                        })
                        .transpose()
                })
                .collect::<FileResult<Vec<_>>>()
        })
        .collect::<FileResult<Vec<_>>>()?;
    let schema = metadata.schema().clone();
    Ok(ParquetMetadataInspection {
        footer: Arc::new(metadata),
        policy,
        storage_bytes_read: chunk_reader.storage_bytes_read(),
        access_domain,
        identity,
        indexed_footer: Arc::default(),
        small_file: chunk_reader.small_file_buffer(),
        schema,
        physical_columns,
        row_groups,
        statistics,
        split_layout: None,
    })
}

pub(crate) struct ParquetPhysicalReader {
    decoder: Option<ParquetPushDecoder>,
    pub(super) decoder_file_schema: Option<SchemaRef>,
    batch_rows: Option<usize>,
    chunk_reader: BoundChunkReader,
    options: FileReaderOptions,
    positions: VecDeque<PositionSpan>,
    context: crate::FileReadContext,
    metrics: Arc<ReaderMetrics>,
    closed: bool,
}

#[derive(Clone, Copy, Debug)]
struct PositionSpan {
    next: u64,
    remaining: usize,
}

/// The state one open keeps from its first read to its reader, so every
/// request it issues lands in one set of counters.
struct ReaderOpen {
    chunk_reader: BoundChunkReader,
    metrics: Arc<ReaderMetrics>,
    policy: ParquetInterpretationPolicy,
}

/// What one open reads, decided from the footer alone.
struct OpenPlan {
    projected_roots: Vec<usize>,
    projected_leaves: Vec<usize>,
    groups: Vec<SelectedRowGroup>,
    /// Whether some selected group still has pages worth telling apart.
    judges_pages: bool,
    /// The indexes to load for that, when the file has them.
    indexes: Option<PageIndexLeaves>,
}

impl ReaderOpen {
    fn try_new(
        request: &FileReadRequest,
        policy: ParquetInterpretationPolicy,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<Self> {
        request.context.check_active()?;
        if let Some(inspection) = inspection {
            inspection.check_reader(&request.file, policy)?;
        }
        let metrics = Arc::new(ReaderMetrics::default());
        let chunk_reader = BoundChunkReader::new(
            request.file.clone(),
            request.context.clone(),
            Arc::clone(&metrics),
        )
        .with_prepared_input(request.prepared_input.clone())?;
        let chunk_reader = if let Some(inspection) = inspection {
            chunk_reader.with_small_file_buffer(Arc::clone(&inspection.small_file))
        } else {
            chunk_reader
        };
        Ok(Self {
            chunk_reader,
            metrics,
            policy,
        })
    }

    fn load_footer(&self) -> FileResult<ArrowReaderMetadata> {
        load_metadata(&self.chunk_reader, self.policy, "open Parquet metadata")
    }

    async fn load_footer_async(
        &self,
        context: &FileReadContext,
    ) -> FileResult<ArrowReaderMetadata> {
        load_metadata_async(
            &self.chunk_reader,
            self.policy,
            context,
            "open Parquet metadata",
        )
        .await
    }

    // Selection uses the first physical column in the original footer,
    // independent of which columns the Arrow or raw leaf decoder reads.
    fn selected_groups(
        &self,
        request: &FileReadRequest,
        metadata: &ParquetMetaData,
    ) -> FileResult<Vec<SelectedRowGroup>> {
        let groups = select_row_groups(
            metadata,
            request.range,
            request.row_groups.as_deref(),
            &request.predicates,
        )?;
        self.metrics
            .record_row_group_selection(metadata.num_row_groups(), groups.len());
        Ok(groups)
    }

    /// Choose the row groups first: whether any page index is worth reading
    /// depends on what they leave undecided.
    fn plan(
        &self,
        request: &FileReadRequest,
        footer: &ArrowReaderMetadata,
    ) -> FileResult<OpenPlan> {
        request.context.check_active()?;
        let metadata = footer.metadata();
        let builder = ParquetPushDecoderBuilder::new_with_metadata(footer.clone());
        let projected_roots = projection_roots(&builder, &request.projection)?;
        let schema = metadata.file_metadata().schema_descr();
        let projected_leaves = (0..schema.num_columns())
            .filter(|&leaf| {
                projected_roots
                    .binary_search(&schema.get_column_root_idx(leaf))
                    .is_ok()
            })
            .collect::<Vec<_>>();
        let groups = self.selected_groups(request, metadata)?;
        let judges_pages = request.options.enable_parquet_reader_page_index
            && groups.iter().any(|group| !group.page_predicates.is_empty());
        let indexes = judges_pages
            .then(|| {
                PageIndexLeaves::wanted(
                    metadata,
                    &groups,
                    &request.predicates,
                    projected_leaves.iter().copied(),
                )
            })
            .flatten();
        Ok(OpenPlan {
            projected_roots,
            projected_leaves,
            groups,
            judges_pages,
            indexes,
        })
    }

    fn open(
        self,
        request: FileReadRequest,
        footer: ArrowReaderMetadata,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<ParquetPhysicalReader> {
        let plan = self.plan(&request, &footer)?;
        let metadata = match (&plan.indexes, inspection) {
            (None, _) => footer,
            (Some(leaves), Some(inspection)) => {
                inspection.indexed_metadata(&self.chunk_reader, leaves)?
            }
            (Some(leaves), None) => {
                IndexedFooter::load_blocking(&footer, &self.chunk_reader, leaves, self.policy)?
                    .metadata_for(leaves)?
            }
        };
        self.finish(request, plan, metadata, inspection)
    }

    /// Awaited [`Self::open`].
    async fn open_async(
        self,
        request: FileReadRequest,
        footer: ArrowReaderMetadata,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<ParquetPhysicalReader> {
        let plan = self.plan(&request, &footer)?;
        let metadata = match (&plan.indexes, inspection) {
            (None, _) => footer,
            (Some(leaves), Some(inspection)) => {
                inspection
                    .indexed_metadata_async(&self.chunk_reader, leaves, &request.context)
                    .await?
            }
            (Some(leaves), None) => IndexedFooter::load(
                &footer,
                &self.chunk_reader,
                leaves,
                &request.context,
                self.policy,
            )
            .await?
            .metadata_for(leaves)?,
        };
        self.finish(request, plan, metadata, inspection)
    }

    fn finish(
        self,
        request: FileReadRequest,
        plan: OpenPlan,
        arrow_metadata: ArrowReaderMetadata,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<ParquetPhysicalReader> {
        request.context.check_active()?;
        let split_layout = inspection.and_then(|inspection| inspection.split_layout.as_deref());
        let OpenPlan {
            projected_roots,
            projected_leaves,
            groups,
            judges_pages,
            ..
        } = plan;
        if split_layout.is_some_and(|layout| {
            layout.range != request.range || layout.projected_roots != projected_roots
        }) {
            return Err(FileError::invalid(
                "Parquet split layout does not match the reader range or projection",
            ));
        }
        let metadata = arrow_metadata.metadata().clone();
        let pages = judges_pages
            .then(|| page_rows(&metadata, &groups, &request.predicates, &projected_leaves))
            .transpose()?;
        if let Some(pages) = &pages {
            self.metrics.record_page_index(
                pages.fallback,
                pages.rows_considered,
                pages.rows_pruned,
            );
        }
        let row_groups = groups.iter().map(|group| group.ordinal).collect::<Vec<_>>();
        let RowsToRead {
            row_groups,
            selection,
            positions,
        } = rows_to_read(&metadata, &row_groups, pages.as_ref())?;
        let (decoder, decoder_file_schema, batch_rows) = if row_groups.is_empty() {
            (None, None, None)
        } else {
            let one_open;
            let layout = match split_layout {
                Some(layout) => &layout.decoder,
                None => {
                    let groups = if matches!(
                        self.policy,
                        ParquetInterpretationPolicy::DerivedByteRepresentation {
                            preserve_top_level_dictionary: true,
                        }
                    ) {
                        row_groups_in_range(&metadata, request.range)?
                    } else {
                        Vec::new()
                    };
                    one_open = representation::decoder_layout(
                        &arrow_metadata,
                        &projected_roots,
                        &groups,
                        &projected_roots,
                        self.policy,
                    )?;
                    &one_open
                }
            };
            let estimated_rows = layout.batch_rows(&metadata, &row_groups, request.sizing);
            let arrow_metadata = layout.bind(arrow_metadata, self.policy)?;
            let file_rows = usize::try_from(metadata.file_metadata().num_rows()).map_err(|_| {
                FileError::new(FileErrorKind::Corrupt, "invalid Parquet file row count")
            })?;
            let batch_rows = estimated_rows.min(file_rows);
            if batch_rows == 0 {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet file declares no rows for a nonempty selection",
                ));
            }
            let decoder_file_schema = Arc::clone(arrow_metadata.schema());
            let decoder = build_projected_reader(
                arrow_metadata,
                &projected_roots,
                batch_rows,
                &row_groups,
                selection,
            )?;
            (Some(decoder), Some(decoder_file_schema), Some(batch_rows))
        };

        Ok(ParquetPhysicalReader {
            closed: decoder.is_none(),
            decoder,
            decoder_file_schema,
            batch_rows,
            chunk_reader: self.chunk_reader,
            options: request.options,
            positions,
            context: request.context,
            metrics: self.metrics,
        })
    }
}

/// A read whose footer is in hand and whose projection and predicates are not
/// chosen yet, for a caller that binds them by the file's own schema.
///
/// The opened reader continues this read: its counters include the footer, and
/// a small file fetched whole for the footer is not fetched again.
pub struct ParquetFooterRead {
    request: FileReadRequest,
    open: ReaderOpen,
    footer: ArrowReaderMetadata,
}

impl ParquetFooterRead {
    pub(crate) async fn try_new(
        request: FileReadRequest,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<Self> {
        let open = ReaderOpen::try_new(&request, policy, None)?;
        let footer = open.load_footer_async(&request.context).await?;
        Ok(Self {
            request,
            open,
            footer,
        })
    }

    /// The full schema before projection or decoder-specific byte layouts.
    pub fn schema(&self) -> &SchemaRef {
        self.footer.schema()
    }

    pub fn metadata(&self) -> &Arc<ParquetMetaData> {
        self.footer.metadata()
    }

    pub(crate) async fn open(
        self,
        projection: FileProjection,
        predicates: Arc<[ParquetLeafPredicate]>,
    ) -> FileResult<ParquetPhysicalReader> {
        let request = FileReadRequest {
            projection,
            predicates,
            ..self.request
        };
        self.open.open_async(request, self.footer, None).await
    }
}

impl ParquetPhysicalReader {
    pub(crate) fn try_new(
        request: FileReadRequest,
        policy: ParquetInterpretationPolicy,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<Self> {
        let open = ReaderOpen::try_new(&request, policy, inspection)?;
        let footer = match inspection {
            Some(inspection) => inspection.footer.as_ref().clone(),
            None => open.load_footer()?,
        };
        open.open(request, footer, inspection)
    }

    /// Awaited [`Self::try_new`]: footer and page-index ranges are awaited
    /// through the chunk reader.
    pub(crate) async fn try_new_async(
        request: FileReadRequest,
        policy: ParquetInterpretationPolicy,
        inspection: Option<&ParquetMetadataInspection>,
    ) -> FileResult<Self> {
        let open = ReaderOpen::try_new(&request, policy, inspection)?;
        let footer = match inspection {
            Some(inspection) => inspection.footer.as_ref().clone(),
            None => open.load_footer_async(&request.context).await?,
        };
        open.open_async(request, footer, inspection).await
    }

    fn take_positions(&mut self, count: usize) -> FileResult<UInt64Array> {
        let mut output = Vec::with_capacity(count);
        while output.len() < count {
            let Some(span) = self.positions.front_mut() else {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet decoder produced more rows than selected row-group metadata",
                ));
            };
            let take = span.remaining.min(count - output.len());
            output.extend(span.next..span.next + take as u64);
            span.next += take as u64;
            span.remaining -= take;
            if span.remaining == 0 {
                self.positions.pop_front();
            }
        }
        Ok(UInt64Array::from(output))
    }
}

impl ParquetPhysicalReader {
    /// Awaited [`FileBatchReader::next_batch`]: the decoder's input requests
    /// are awaited through the chunk reader, and the decoder itself runs on
    /// the calling task.
    pub(crate) async fn next_batch_async(&mut self) -> FileResult<Option<FileBatch>> {
        if self.closed {
            return Ok(None);
        }
        self.context.check_active()?;
        let began = Instant::now();
        let next = loop {
            self.context.cooperate().await?;
            let decoder = self
                .decoder
                .as_mut()
                .expect("Parquet decoder must exist before close");
            match decoder
                .try_decode()
                .map_err(|error| format_error("decode Parquet batch", error))?
            {
                DecodeResult::Data(batch) => break Some(batch),
                DecodeResult::Finished => break None,
                DecodeResult::NeedsData(ranges) => {
                    if ranges.is_empty() {
                        return Err(FileError::new(
                            FileErrorKind::Corrupt,
                            "Parquet decoder requested no data while waiting for input",
                        ));
                    }
                    self.context.check_active()?;
                    let data = read_decoder_ranges_async(&self.chunk_reader, &ranges, self.options)
                        .await?;
                    self.decoder
                        .as_mut()
                        .expect("Parquet decoder must exist before close")
                        .push_ranges(ranges, data)
                        .map_err(|error| format_error("push Parquet input", error))?;
                }
            }
        };
        self.deliver(next, began)
    }

    fn deliver(
        &mut self,
        next: Option<arrow::record_batch::RecordBatch>,
        began: Instant,
    ) -> FileResult<Option<FileBatch>> {
        self.context.check_active()?;
        let Some(batch) = next else {
            self.close()?;
            return Ok(None);
        };
        let positions = self.take_positions(batch.num_rows())?;
        self.metrics
            .record_decode(batch.num_rows(), began.elapsed().as_nanos());
        self.metrics.record_delivery();
        Ok(Some(FileBatch {
            batch,
            physical_row_positions: Some(positions),
        }))
    }
}

impl FileBatchReader for ParquetPhysicalReader {
    fn next_batch(&mut self) -> FileResult<Option<FileBatch>> {
        if self.closed {
            return Ok(None);
        }
        self.context.check_active()?;
        let began = Instant::now();
        let next = loop {
            let decoder = self
                .decoder
                .as_mut()
                .expect("Parquet decoder must exist before close");
            match decoder
                .try_decode()
                .map_err(|error| format_error("decode Parquet batch", error))?
            {
                DecodeResult::Data(batch) => break Some(batch),
                DecodeResult::Finished => break None,
                DecodeResult::NeedsData(ranges) => {
                    if ranges.is_empty() {
                        return Err(FileError::new(
                            FileErrorKind::Corrupt,
                            "Parquet decoder requested no data while waiting for input",
                        ));
                    }
                    self.context.check_active()?;
                    let data = read_decoder_ranges(&self.chunk_reader, &ranges, self.options)?;
                    decoder
                        .push_ranges(ranges, data)
                        .map_err(|error| format_error("push Parquet input", error))?;
                }
            }
        };
        self.deliver(next, began)
    }

    fn close(&mut self) -> FileResult<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.decoder = None;
        self.positions.clear();
        Ok(())
    }

    fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.metrics.snapshot()
    }

    fn reader_batch_rows(&self) -> Option<usize> {
        self.batch_rows
    }
}

impl Drop for ParquetPhysicalReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn projection_roots(
    builder: &ParquetPushDecoderBuilder,
    projection: &FileProjection,
) -> FileResult<Vec<usize>> {
    let parquet_schema = builder.parquet_schema();
    let arrow_schema = builder.schema();
    let mut roots = match projection {
        FileProjection::All => (0..arrow_schema.fields().len()).collect(),
        FileProjection::RootNames(names) => {
            let by_name = arrow_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| (field.name().as_str(), index))
                .collect::<HashMap<_, _>>();
            let available_names = arrow_schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            names
                .iter()
                .map(|name| {
                    by_name.get(name.as_str()).copied().ok_or_else(|| {
                        FileError::invalid(format!(
                            "Parquet projection column does not exist: {name}; available root columns: {available_names:?}"
                        ))
                    })
                })
                .collect::<FileResult<Vec<_>>>()?
        }
        FileProjection::RootIndices(indices) => {
            for index in indices {
                if *index >= arrow_schema.fields().len() {
                    return Err(FileError::invalid(format!(
                        "Parquet root projection index out of bounds: {index}"
                    )));
                }
            }
            indices.clone()
        }
        FileProjection::FieldIds(field_ids) => {
            let wanted = field_ids.iter().copied().collect::<HashSet<_>>();
            let mut found = HashSet::new();
            let mut roots = Vec::new();
            for (index, field) in parquet_schema.root_schema().get_fields().iter().enumerate() {
                let info = field.get_basic_info();
                if info.has_id() && wanted.contains(&info.id()) {
                    roots.push(index);
                    found.insert(info.id());
                }
            }
            if found.len() != wanted.len() {
                let mut missing = wanted.difference(&found).copied().collect::<Vec<_>>();
                missing.sort_unstable();
                return Err(FileError::invalid(format!(
                    "Parquet field-ID projection contains unknown IDs: {missing:?}"
                )));
            }
            roots
        }
    };
    roots.sort_unstable();
    roots.dedup();
    Ok(roots)
}

fn build_projected_reader(
    metadata: ArrowReaderMetadata,
    projected_roots: &[usize],
    batch_size: usize,
    row_groups: &[usize],
    selection: Option<RowSelection>,
) -> FileResult<ParquetPushDecoder> {
    let mut builder = ParquetPushDecoderBuilder::new_with_metadata(metadata);
    let projection =
        ProjectionMask::roots(builder.parquet_schema(), projected_roots.iter().copied());
    builder = builder
        .with_projection(projection)
        .with_batch_size(batch_size)
        .with_row_groups(row_groups.to_vec());
    if let Some(selection) = selection {
        builder = builder.with_row_selection(selection);
    }
    builder
        .build()
        .map_err(|error| parquet_error("build Parquet reader", error))
}

/// A row group that may hold a matching row.
#[derive(Debug)]
struct SelectedRowGroup {
    ordinal: usize,
    /// The predicates this group's own statistics do not already satisfy for
    /// every row, by their position in the request: only these can still tell
    /// one page from another.
    page_predicates: Vec<usize>,
}

fn select_row_groups(
    metadata: &ParquetMetaData,
    range: FileReadRange,
    explicit: Option<&[usize]>,
    predicates: &[ParquetLeafPredicate],
) -> FileResult<Vec<SelectedRowGroup>> {
    let explicit = explicit.map(|groups| groups.iter().copied().collect::<HashSet<_>>());
    let translations = predicates
        .iter()
        .map(|predicate| LeafTranslation::new(metadata, predicate))
        .collect::<FileResult<Vec<_>>>()?;
    let mut selected = Vec::new();
    'groups: for (ordinal, row_group) in metadata.row_groups().iter().enumerate() {
        if explicit
            .as_ref()
            .is_some_and(|groups| !groups.contains(&ordinal))
            || row_group.num_rows() == 0
            || !row_group_in_range(row_group, range)?
        {
            continue;
        }
        let mut page_predicates = Vec::new();
        for (index, (predicate, translation)) in predicates.iter().zip(&translations).enumerate() {
            let judgement = translation
                .row_group(row_group, predicate.leaf())?
                .judge(predicate)?;
            if !judgement.overlaps {
                continue 'groups;
            }
            if !judgement.covers && translation.judges_pages() {
                page_predicates.push(index);
            }
        }
        selected.push(SelectedRowGroup {
            ordinal,
            page_predicates,
        });
    }
    Ok(selected)
}

/// The row groups a byte range owns, before any predicate.
fn row_groups_in_range(metadata: &ParquetMetaData, range: FileReadRange) -> FileResult<Vec<usize>> {
    let mut groups = Vec::new();
    for (ordinal, group) in metadata.row_groups().iter().enumerate() {
        if group.num_rows() != 0 && row_group_in_range(group, range)? {
            groups.push(ordinal);
        }
    }
    Ok(groups)
}

fn row_group_in_range(group: &RowGroupMetaData, range: FileReadRange) -> FileResult<bool> {
    let FileReadRange::Bounded { offset, length } = range else {
        return Ok(true);
    };
    let start = row_group_start_offset(group)?;
    Ok(start >= offset && start - offset < length)
}

fn row_group_start_offset(group: &RowGroupMetaData) -> FileResult<u64> {
    let first = group.columns().first().ok_or_else(|| {
        FileError::new(
            FileErrorKind::Corrupt,
            "Parquet row group has no physical column for split ownership",
        )
    })?;
    // The original first leaf, independent of projection. Its dictionary was
    // normalized when the footer was bound.
    Ok(first.byte_range().0)
}

#[cfg(test)]
mod split_tests;

/// The row groups a decoder is given, with the rows it keeps of each.
struct RowsToRead {
    row_groups: Vec<usize>,
    /// Relative to the listed row groups laid end to end; `None` keeps all.
    selection: Option<RowSelection>,
    /// The same rows by their position in the file.
    positions: VecDeque<PositionSpan>,
}

fn rows_to_read(
    metadata: &ParquetMetaData,
    selected: &[usize],
    pages: Option<&PageRows>,
) -> FileResult<RowsToRead> {
    let first_rows = row_group_first_rows(metadata)?;
    let mut row_groups = Vec::with_capacity(selected.len());
    let mut selected_ranges = Vec::new();
    let mut positions = VecDeque::new();
    let mut listed_rows = 0usize;
    for &row_group in selected {
        let rows = row_count(metadata, row_group)?;
        let kept = pages
            .and_then(|pages| pages.kept.get(&row_group))
            .cloned()
            .unwrap_or_else(|| std::iter::once(0..rows).collect());
        if kept.is_empty() {
            continue;
        }
        row_groups.push(row_group);
        for range in kept {
            selected_ranges.push(listed_rows + range.start..listed_rows + range.end);
            positions.push_back(PositionSpan {
                next: first_rows[row_group] + range.start as u64,
                remaining: range.len(),
            });
        }
        listed_rows = listed_rows.checked_add(rows).ok_or_else(|| {
            FileError::new(FileErrorKind::Corrupt, "Parquet row selection overflow")
        })?;
    }
    let selection = pages
        .is_some_and(|pages| !pages.kept.is_empty())
        .then(|| RowSelection::from_consecutive_ranges(selected_ranges.into_iter(), listed_rows));
    Ok(RowsToRead {
        row_groups,
        selection,
        positions,
    })
}

fn row_count(metadata: &ParquetMetaData, row_group: usize) -> FileResult<usize> {
    usize::try_from(metadata.row_group(row_group).num_rows()).map_err(|_| {
        FileError::new(
            FileErrorKind::Corrupt,
            format!("Parquet row group {row_group} has a negative or overflowing row count"),
        )
    })
}

fn row_group_first_rows(metadata: &ParquetMetaData) -> FileResult<Vec<u64>> {
    let mut first_rows = Vec::with_capacity(metadata.num_row_groups());
    let mut first_row = 0u64;
    for row_group in 0..metadata.num_row_groups() {
        first_rows.push(first_row);
        first_row = first_row
            .checked_add(row_count(metadata, row_group)? as u64)
            .ok_or_else(|| FileError::new(FileErrorKind::Corrupt, "Parquet row count overflow"))?;
    }
    Ok(first_rows)
}

/// Decode the primitive values published in a Parquet statistics footer.
/// Logical interpretation is intentionally left to connector owners.
fn extract_parquet_column_statistics(
    statistics: &Statistics,
    sort_order: ParquetStatisticsSortOrder,
) -> FileResult<ParquetColumnStatistics> {
    let (min, max) = parquet_statistics_values(statistics)?;
    Ok(ParquetColumnStatistics {
        null_count: statistics.null_count_opt(),
        min,
        max,
        min_is_exact: statistics.min_is_exact(),
        max_is_exact: statistics.max_is_exact(),
        min_max_deprecated: statistics.is_min_max_deprecated(),
        min_max_backwards_compatible: statistics.is_min_max_backwards_compatible(),
        sort_order,
    })
}

fn parquet_statistics_values(
    statistics: &Statistics,
) -> FileResult<(
    Option<ParquetStatisticsValue>,
    Option<ParquetStatisticsValue>,
)> {
    let values = match statistics {
        Statistics::Boolean(value) => (
            value
                .min_opt()
                .copied()
                .map(ParquetStatisticsValue::Boolean),
            value
                .max_opt()
                .copied()
                .map(ParquetStatisticsValue::Boolean),
        ),
        Statistics::Int32(value) => (
            value.min_opt().copied().map(ParquetStatisticsValue::Int32),
            value.max_opt().copied().map(ParquetStatisticsValue::Int32),
        ),
        Statistics::Int64(value) => (
            value.min_opt().copied().map(ParquetStatisticsValue::Int64),
            value.max_opt().copied().map(ParquetStatisticsValue::Int64),
        ),
        Statistics::Int96(value) => (
            value.min_opt().map(|value| {
                ParquetStatisticsValue::Int96(value.data().try_into().expect("INT96 has 3 words"))
            }),
            value.max_opt().map(|value| {
                ParquetStatisticsValue::Int96(value.data().try_into().expect("INT96 has 3 words"))
            }),
        ),
        Statistics::Float(value) => (
            value.min_opt().copied().map(ParquetStatisticsValue::Float),
            value.max_opt().copied().map(ParquetStatisticsValue::Float),
        ),
        Statistics::Double(value) => (
            value.min_opt().copied().map(ParquetStatisticsValue::Double),
            value.max_opt().copied().map(ParquetStatisticsValue::Double),
        ),
        Statistics::ByteArray(value) => (
            value
                .min_opt()
                .map(|value| ParquetStatisticsValue::ByteArray(value.data().to_vec())),
            value
                .max_opt()
                .map(|value| ParquetStatisticsValue::ByteArray(value.data().to_vec())),
        ),
        Statistics::FixedLenByteArray(value) => (
            value
                .min_opt()
                .map(|value| ParquetStatisticsValue::FixedLenByteArray(value.data().to_vec())),
            value
                .max_opt()
                .map(|value| ParquetStatisticsValue::FixedLenByteArray(value.data().to_vec())),
        ),
    };
    for value in [&values.0, &values.1].into_iter().flatten() {
        if let Some(length) = parquet_statistics_value_len(value)
            && length > MAX_PARQUET_INSPECTION_STATISTIC_VALUE_BYTES
        {
            return Err(FileError::new(
                FileErrorKind::ResourceExhausted,
                format!(
                    "Parquet statistic value length {length} exceeds inspection bound {MAX_PARQUET_INSPECTION_STATISTIC_VALUE_BYTES}",
                ),
            ));
        }
    }
    Ok(values)
}

fn parquet_statistics_value_len(value: &ParquetStatisticsValue) -> Option<usize> {
    match value {
        ParquetStatisticsValue::ByteArray(value)
        | ParquetStatisticsValue::FixedLenByteArray(value) => Some(value.len()),
        _ => None,
    }
}

fn parquet_physical_type(value: ParquetType) -> ParquetPhysicalType {
    match value {
        ParquetType::BOOLEAN => ParquetPhysicalType::Boolean,
        ParquetType::INT32 => ParquetPhysicalType::Int32,
        ParquetType::INT64 => ParquetPhysicalType::Int64,
        ParquetType::INT96 => ParquetPhysicalType::Int96,
        ParquetType::FLOAT => ParquetPhysicalType::Float,
        ParquetType::DOUBLE => ParquetPhysicalType::Double,
        ParquetType::BYTE_ARRAY => ParquetPhysicalType::ByteArray,
        ParquetType::FIXED_LEN_BYTE_ARRAY => ParquetPhysicalType::FixedLenByteArray,
    }
}

fn parquet_sort_order(value: SortOrder) -> ParquetStatisticsSortOrder {
    match value {
        SortOrder::SIGNED => ParquetStatisticsSortOrder::Signed,
        SortOrder::UNSIGNED => ParquetStatisticsSortOrder::Unsigned,
        SortOrder::UNDEFINED => ParquetStatisticsSortOrder::Undefined,
        SortOrder::TOTAL_ORDER => ParquetStatisticsSortOrder::TotalOrder,
        SortOrder::INT96_TIMESTAMP => ParquetStatisticsSortOrder::Int96Timestamp,
    }
}

fn parquet_error(operation: &'static str, error: parquet::errors::ParquetError) -> FileError {
    let message = error.to_string();
    let kind = if message.contains("Cancelled:") {
        FileErrorKind::Cancelled
    } else if message.contains("DeadlineExceeded:") {
        FileErrorKind::DeadlineExceeded
    } else {
        FileErrorKind::Corrupt
    };
    FileError::with_source(kind, format!("{operation} failed"), error)
}

fn format_error(
    operation: &'static str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> FileError {
    let message = error.to_string();
    let kind = if message.contains("Cancelled:") {
        FileErrorKind::Cancelled
    } else if message.contains("DeadlineExceeded:") {
        FileErrorKind::DeadlineExceeded
    } else {
        FileErrorKind::Corrupt
    };
    FileError::with_source(kind, format!("{operation} failed"), error)
}
