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

//! One split, one page stream.
//!
//! A split's reader state owns its cursor, its reader and its buffers; the
//! page stream (see [`stream`]) moves it through awaited steps. Nothing here
//! is process-global and nothing survives an attempt: a replacement attempt
//! builds a new stream over the same frozen split rather than resuming this
//! one.
//!
//! Two invariants shape the reader:
//!
//! * a row position is file-level, absolute, and zero-based -- byte-range
//!   selection narrows which row groups are read, never how rows are numbered;
//! * the scan's ordered columns are the output prefix, and whatever the delete
//!   filter needs is appended as a hidden suffix that is dropped again once the
//!   deletes and the remaining predicate have run over the complete page.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, UInt64Array,
};
use arrow::datatypes::{Field, Schema as ArrowSchema};
use novarocks_connector_api::connector::read_stack::DynamicFilter;
use novarocks_connector_api::connector::read_stack::{
    BoundsMatch, ColumnValueBounds, ConnectorPreparationControl, ConnectorPreparationProgress,
    ConnectorSplit, ConnectorTurn, PageSourceFileMetrics, PageSourceMetrics, SourcePage,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, StorageAccessDomainId};
use novarocks_connector_types::{ConnectorValue, ConnectorValueType, Domain, TupleDomain};
use novarocks_fs::{
    BoundFile, FileIdentity, FileProjection, FileReadContext, FileReadRange, FileReadRequest,
    FileReaderOptions, FsAccessHandle, ParquetLeafPredicate, ParquetMetadataInspection,
    ParquetPhysicalType, ParquetStatisticsSortOrder, ParquetStatisticsValue, PreparedFileInput,
    ReaderSizing, plan_parquet_input_ranges,
};

use crate::access_binding::IcebergReadBinding;
use crate::file_reader::map_file_error;
use crate::iceberg::spec::{
    FormatVersion, Literal, NameMapping, PartitionSpec, PrimitiveType, Schema, Struct, Type,
};

use super::change_window::{
    IcebergChangeWindowHandle, TableChangesFunctionHandle, TableChangesSplit,
};
use super::column_handle::{IcebergColumnHandle, corrupt, invalid, parse_type, unsupported};
use super::delete_manager::{DeleteEvaluationMode, DeleteManager, SplitDeleteFilter};
use super::preparation::{PlannedInput, PreparedRangeCandidate, SuccessorPreparationGroup};

type FooterCache = HashMap<
    (
        StorageAccessDomainId,
        FileIdentity,
        novarocks_fs::ParquetInterpretationPolicy,
    ),
    ParquetMetadataInspection,
>;
type FooterCacheGuard<'a> = std::sync::MutexGuard<'a, FooterCache>;

mod layout;
mod orc;
mod stream;
use super::delete_manager::VerifiedDeletes;
use layout::ScanLayout;
pub(super) use stream::create_verified_stream;
pub use stream::{
    IcebergDataPageStream, IcebergPartitionOnlyPageStream, create_iceberg_page_stream,
};
pub(crate) use stream::{MaterializedPageStream, MaterializedPages};

pub(super) type IcebergDynamicFilter = dyn DynamicFilter<IcebergColumnHandle>;

use super::runtime::IcebergReadProjection;
use super::schema_binding::{
    IcebergColumnSource, IcebergSchemaBinding, IcebergSchemaBindingRequest, IcebergSplitFacts,
    bind_decoder_columns, bind_scan_columns,
};
use super::split::{IcebergFileFormat, IcebergSplit, ParquetFileDecryptionData};
use super::table_handle::IcebergTableHandle;

/// Where the live dynamic filter is consulted.
///
/// The three checkpoints are the only moments at which pruning could still
/// save work: once the footer is known, once before the split's first row
/// group is decoded, and once before every row group that has not been read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DynamicFilterCheckpoint {
    Footer,
    FirstRowGroup,
    NextRowGroup,
}

/// What the dynamic-filter seam decided about one row group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DynamicFilterVerdict {
    ReadEverything,
    /// The filter proved this row group cannot hold a matching row.
    SkipRowGroup,
}

/// What one live dynamic filter looked like when the page source was built.
///
/// One reading of the live filter, taken fresh at each checkpoint rather than
/// once at open, so a filter that arrives mid-split is seen by the row groups
/// that have not been read yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DynamicFilterObservation {
    covered_columns: usize,
    constrains_anything: bool,
    complete: bool,
}

impl DynamicFilterObservation {
    pub fn observe(filter: &IcebergDynamicFilter) -> Self {
        let snapshot = filter.snapshot();
        Self {
            covered_columns: filter.columns_covered().len(),
            constrains_anything: !snapshot.current_predicate().is_all(),
            complete: snapshot.is_complete(),
        }
    }

    /// The unconstrained observation, matching `CompleteAllDynamicFilter`.
    pub const fn complete_all() -> Self {
        Self {
            covered_columns: 0,
            constrains_anything: false,
            complete: true,
        }
    }

    pub const fn covered_columns(&self) -> usize {
        self.covered_columns
    }

    /// Whether the filter had narrowed anything at all when it was observed.
    pub const fn constrains_anything(&self) -> bool {
        self.constrains_anything
    }

    pub const fn is_complete(&self) -> bool {
        self.complete
    }
}

/// The live filter this split consults, plus the scheduling identity a
/// row-group decision is attributed to.
///
/// The filter is a shared handle rather than a snapshot so it can be re-read;
/// the sequence id is the split's position in its task attempt, which is the
/// only scheduling identity there is.
#[derive(Clone)]
pub struct LiveDynamicFilter {
    filter: Arc<IcebergDynamicFilter>,
    scheduled_split_sequence_id: u64,
}

impl LiveDynamicFilter {
    pub fn new(filter: Arc<IcebergDynamicFilter>, scheduled_split_sequence_id: u64) -> Self {
        Self {
            filter,
            scheduled_split_sequence_id,
        }
    }

    pub const fn scheduled_split_sequence_id(&self) -> u64 {
        self.scheduled_split_sequence_id
    }

    /// Read the filter as it stands right now.
    pub fn observe(&self) -> DynamicFilterObservation {
        DynamicFilterObservation::observe(self.filter.as_ref())
    }

    /// Whether the filter can still tighten.
    ///
    /// A complete filter lets the whole surviving remainder of a split be read
    /// through one reader; an incomplete one is re-read before every row group
    /// that has not been read yet, so a filter arriving mid-split still prunes
    /// the rest.
    pub fn is_complete(&self) -> bool {
        self.filter.is_complete()
    }

    /// The scan's dynamic-filter columns that this file can actually answer
    /// for, resolved once against the immutable footer.
    ///
    /// A covered column with no primitive leaf in this file, or whose Iceberg
    /// and Parquet types have no agreed comparison, is simply absent: it can
    /// never contribute a prune, and asking about it once per row group would
    /// cost work for an answer that is always `Unknown`.
    fn resolve_columns(&self, footer: &ParquetMetadataInspection) -> Vec<DynamicFilterColumn> {
        self.filter
            .columns_covered()
            .iter()
            .filter_map(|column| DynamicFilterColumn::resolve(column, footer))
            .collect()
    }

    /// Name one row group of this split without inventing an identity for it.
    ///
    /// The scheduled-split sequence id is the split's position in its task
    /// attempt, and the ordinal is the row group's position in the file; both
    /// are facts the task already owns, so no membership digest is involved.
    const fn row_group(&self, row_group_ordinal: u32) -> DynamicFilterRowGroupId {
        DynamicFilterRowGroupId {
            scheduled_split_sequence_id: self.scheduled_split_sequence_id,
            row_group_ordinal,
        }
    }
}

/// Names one judged row group of one scheduled split.
///
/// This mirrors `novarocks_execution::runtime_filter::row_group_domain::
/// RuntimeFilterRowGroupId`; a connector must not depend on the execution
/// crate, so the pair is restated here rather than imported.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DynamicFilterRowGroupId {
    pub scheduled_split_sequence_id: u64,
    pub row_group_ordinal: u32,
}

/// One covered column bound to a primitive leaf of this Parquet file.
#[derive(Clone, Debug)]
struct DynamicFilterColumn {
    column: IcebergColumnHandle,
    /// The footer's physical-column ordinal for this Iceberg field id.
    physical_ordinal: u32,
    /// How a raw footer statistic becomes a comparable connector value.
    value_kind: StatisticsValueKind,
}

impl DynamicFilterColumn {
    fn resolve(column: &IcebergColumnHandle, footer: &ParquetMetadataInspection) -> Option<Self> {
        let handle = column.clone();
        // A nested field has no single primitive leaf statistic to read, and
        // inferring one from an ancestor would be a guess.
        if !handle.is_base_column() {
            return None;
        }
        let iceberg_type = parse_type(handle.type_json(), "type_json").ok()?;
        let field_id = handle.base_field_id();
        let physical = footer
            .physical_columns()
            .iter()
            .find(|physical| physical.field_id() == Some(field_id))?;
        let value_kind = StatisticsValueKind::resolve(&iceberg_type, physical.physical_type())?;
        Some(Self {
            column: column.clone(),
            physical_ordinal: physical.ordinal(),
            value_kind,
        })
    }
}

/// The exactly one conversion from a raw footer statistic to a connector value
/// that this column's Iceberg type and Parquet physical type agree on.
///
/// The set is deliberately the set the runtime-filter artifact can compare. A
/// type outside it produces no bounds at all rather than a coerced value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StatisticsValueKind {
    Boolean,
    Integer,
    BigInt,
    Date,
    TimestampMicros,
    TimestampNanos,
    Varchar,
}

impl StatisticsValueKind {
    fn resolve(iceberg_type: &Type, physical: ParquetPhysicalType) -> Option<Self> {
        // Both sides must agree: the Iceberg type says what the value means and
        // the Parquet physical type says how it is stored. A disagreement is a
        // file this page source will not guess about.
        match (iceberg_type, physical) {
            (Type::Primitive(PrimitiveType::Boolean), ParquetPhysicalType::Boolean) => {
                Some(Self::Boolean)
            }
            (Type::Primitive(PrimitiveType::Int), ParquetPhysicalType::Int32) => {
                Some(Self::Integer)
            }
            (Type::Primitive(PrimitiveType::Long), ParquetPhysicalType::Int64) => {
                Some(Self::BigInt)
            }
            (Type::Primitive(PrimitiveType::Date), ParquetPhysicalType::Int32) => Some(Self::Date),
            (Type::Primitive(PrimitiveType::Timestamp), ParquetPhysicalType::Int64) => {
                Some(Self::TimestampMicros)
            }
            (Type::Primitive(PrimitiveType::TimestampNs), ParquetPhysicalType::Int64) => {
                Some(Self::TimestampNanos)
            }
            (Type::Primitive(PrimitiveType::String), ParquetPhysicalType::ByteArray) => {
                Some(Self::Varchar)
            }
            // Every other pairing -- a nested type, a float or decimal, a zoned
            // timestamp, a raw byte payload, or a physical type that disagrees
            // with the Iceberg type -- has no comparison the artifact accepts.
            _ => None,
        }
    }

    /// Convert one raw footer statistic, or refuse it.
    fn value(self, raw: &ParquetStatisticsValue) -> Option<ConnectorValue> {
        match (self, raw) {
            (Self::Boolean, ParquetStatisticsValue::Boolean(value)) => {
                Some(ConnectorValue::Boolean(*value))
            }
            (Self::Integer, ParquetStatisticsValue::Int32(value)) => {
                Some(ConnectorValue::Integer(*value))
            }
            (Self::BigInt, ParquetStatisticsValue::Int64(value)) => {
                Some(ConnectorValue::BigInt(*value))
            }
            (Self::Date, ParquetStatisticsValue::Int32(value)) => {
                Some(ConnectorValue::Date(*value))
            }
            (Self::TimestampMicros, ParquetStatisticsValue::Int64(value)) => {
                Some(ConnectorValue::TimestampMicros(*value))
            }
            (Self::TimestampNanos, ParquetStatisticsValue::Int64(value)) => {
                Some(ConnectorValue::TimestampNanos(*value))
            }
            (Self::Varchar, ParquetStatisticsValue::ByteArray(bytes)) => {
                // A string bound that is not valid UTF-8 is not comparable as a
                // string, so it yields nothing instead of a lossy conversion.
                std::str::from_utf8(bytes)
                    .ok()
                    .map(|value| ConnectorValue::Varchar(Arc::from(value)))
            }
            // The footer disagrees with the physical type this column resolved
            // to, which is a file fact this page source will not reinterpret.
            _ => None,
        }
    }
}

/// Read one column's bounds for one row group out of the immutable footer.
///
/// Nothing here leaves the backend: the footer was already read for this split,
/// and the statistics are read locally to ask the filter a local question.
fn row_group_bounds(
    footer: &ParquetMetadataInspection,
    row_group_ordinal: u32,
    column: &DynamicFilterColumn,
) -> ColumnValueBounds {
    let row_count = footer
        .row_groups()
        .iter()
        .find(|layout| layout.ordinal == row_group_ordinal)
        .map(|layout| layout.row_count);
    let Some(statistics) = footer.column_statistics(row_group_ordinal, column.physical_ordinal)
    else {
        return ColumnValueBounds {
            value_count: row_count,
            ..ColumnValueBounds::default()
        };
    };
    // A truncated, deprecated, or unknown-sort-order bound cannot prove
    // anything, so it is reported as inexact rather than dropped: the row-group
    // size and null count are still useful facts.
    let bounds_are_exact = statistics.min_is_exact()
        && statistics.max_is_exact()
        && !statistics.min_max_deprecated()
        && !matches!(
            statistics.sort_order(),
            ParquetStatisticsSortOrder::Undefined
        );
    ColumnValueBounds {
        min: statistics
            .min()
            .and_then(|value| column.value_kind.value(value)),
        max: statistics
            .max()
            .and_then(|value| column.value_kind.value(value)),
        null_count: statistics.null_count(),
        value_count: row_count,
        bounds_are_exact,
    }
}

impl std::fmt::Debug for LiveDynamicFilter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LiveDynamicFilter")
            .field(
                "scheduled_split_sequence_id",
                &self.scheduled_split_sequence_id,
            )
            .finish_non_exhaustive()
    }
}

/// The single seam where a live backend dynamic filter prunes this split.
///
/// It is deliberately the only place any dynamic-filter decision is made. The
/// filter is re-read here rather than at open, so a filter that arrives
/// mid-split still prunes the row groups that follow.
///
/// The backend's runtime-filter artifact is a predicate oracle, not an
/// enumerable domain (ADR-0043), so the question asked is "could this row
/// group's bounds match", never "what does the filter contain". A row group is
/// skipped only when some column proves it cannot match; `Possible` and
/// `Unknown` both keep it, because a wrong prune silently returns fewer rows
/// while a wrong keep only costs work.
fn consult_dynamic_filter(
    live: &LiveDynamicFilter,
    row_group_ordinal: u32,
    columns: &[DynamicFilterColumn],
    footer: &ParquetMetadataInspection,
) -> DynamicFilterVerdict {
    let _observation = live.observe();
    for column in columns {
        let bounds = row_group_bounds(footer, row_group_ordinal, column);
        match live.filter.bounds_may_match(&column.column, &bounds) {
            BoundsMatch::Impossible => return DynamicFilterVerdict::SkipRowGroup,
            BoundsMatch::Possible | BoundsMatch::Unknown => {}
        }
    }
    DynamicFilterVerdict::ReadEverything
}

/// Report one pruned row group by identity only.
///
/// The marker carries the scheduled-split sequence, the row-group ordinal, and
/// the checkpoint that decided. It never carries a bound, a value, or anything
/// else derived from the filter's key material.
#[cfg(novarocks_dev_controls)]
fn emit_row_group_pruned_marker(
    binding: &IcebergReadBinding,
    row_group: DynamicFilterRowGroupId,
    checkpoint: DynamicFilterCheckpoint,
) {
    let Some(slot) = binding.test_observation() else {
        return;
    };
    let Some(scope) = binding
        .request_context()
        .and_then(|context| context.range_scope())
    else {
        return;
    };
    let checkpoint = match checkpoint {
        DynamicFilterCheckpoint::Footer => "footer",
        DynamicFilterCheckpoint::FirstRowGroup => "first_row_group",
        DynamicFilterCheckpoint::NextRowGroup => "next_row_group",
    };
    slot.reader(scope, || {
        println!(
            "{} scheduled_split_sequence_id={} row_group_ordinal={} checkpoint={checkpoint}",
            novarocks_observation_markers::RUNTIME_FILTER_ROW_GROUP_PRUNED,
            row_group.scheduled_split_sequence_id,
            row_group.row_group_ordinal
        );
    });
}

/// The half-open absolute row-position window a split actually read.
///
/// It adapts the reader's per-batch positions into the `[start, end)` form the
/// Iceberg reader reasons in. It is private on purpose: neither the SPI nor the
/// wire carries a row-position window, and publishing one would invite a
/// scheduler to treat it as split identity.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ReaderPageSourceWithRowPositions {
    start_row_position: Option<u64>,
    end_row_position: Option<u64>,
}

impl ReaderPageSourceWithRowPositions {
    const fn end_row_position(&self) -> Option<u64> {
        self.end_row_position
    }

    /// Fold one batch's absolute positions into the window.
    fn observe(&mut self, positions: &UInt64Array, path: &str) -> Result<(), ConnectorError> {
        if positions.is_empty() {
            return Ok(());
        }
        if positions.null_count() != 0 {
            return Err(corrupt(format!(
                "iceberg data file {path} produced a null absolute row position"
            )));
        }
        let first = positions.value(0);
        let last = positions.value(positions.len() - 1);
        if last < first {
            return Err(corrupt(format!(
                "iceberg data file {path} produced absolute row positions out of order"
            )));
        }
        if let Some(previous_end) = self.end_row_position
            && first < previous_end
        {
            return Err(corrupt(format!(
                "iceberg data file {path} revisited absolute row position {first}"
            )));
        }
        if self.start_row_position.is_none() {
            self.start_row_position = Some(first);
        }
        self.end_row_position = Some(last.saturating_add(1));
        Ok(())
    }
}

/// A live data-file reference survives manifest rewrites. A path, size or
/// the query's selected snapshot alone cannot identify its contents.
type LiveFile = ([u8; 16], i64);
type PinnedFiles = HashMap<
    (StorageAccessDomainId, FileIdentity, LiveFile),
    futures::future::Shared<
        futures::future::BoxFuture<'static, Result<FileIdentity, ConnectorError>>,
    >,
>;

pub(super) fn live_file(
    domains: &super::delete_manager::DeleteDomainBindings,
    split: &IcebergSplit,
) -> Option<LiveFile> {
    use super::delete_manager::DeleteDomainBindings;
    let (DeleteDomainBindings::Single(domain) | DeleteDomainBindings::Window { to: domain, .. }) =
        domains;
    Some((
        *domain.endpoint().table_uuid().as_bytes(),
        split.added_snapshot_id()?,
    ))
}

/// One immutable Parquet footer per exact file identity and access domain,
/// shared by the splits of a scan.
///
/// The cache lives on the connector, which lives for one fragment instance and
/// scan node. Splits of the same file therefore read the footer once, and
/// nothing survives the connector.
#[derive(Debug, Default)]
pub struct ParquetFooterCache {
    entries: Mutex<FooterCache>,
    pins: Mutex<PinnedFiles>,
}

impl ParquetFooterCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Only the immutable identity is shared within the scan. Each reader
    /// binds its own request and authority, including after promotion.
    pub(super) async fn bind_data(
        &self,
        binding: &IcebergReadBinding,
        context: &FileReadContext,
        path: &str,
        size: u64,
        live: Option<LiveFile>,
    ) -> Result<BoundFile, ConnectorError> {
        let access = binding
            .resolve_reader_access([path], context, live.is_some())
            .await?;
        let raw = FileIdentity::new(path, size, None);
        let file = access
            .bind_location(path, raw.clone())
            .map_err(map_file_error)?;
        let Some((uuid, added)) = live.filter(|_| binding.disk_enabled()) else {
            return Ok(file);
        };
        // A speculative reader may stop polling at any yield. Any other
        // split can drive the same HEAD to completion, without waiting for
        // the preparation window to advance or sharing the first reader's access.
        use futures::FutureExt;
        let cancellation = context.bounded_cancellation();
        let pin = self
            .pins
            .lock()
            .map_err(|_| invalid("iceberg file pin lock failed"))?
            .entry((file.access_domain(), raw, (uuid, added)))
            .or_insert_with(|| {
                let range = context.range.clone();
                let stop = cancellation.clone();
                async move {
                    if let Some(range) = range {
                        range.pin_generation(file, uuid, added, stop).await
                    } else {
                        file.pin_generation(uuid, added, &stop)
                            .await
                            .map(|file| file.identity().clone())
                    }
                    .map_err(map_file_error)
                }
                .boxed()
                .shared()
            })
            .clone();
        let identity = tokio::select! {
            result = pin => result?,
            error = cancellation.ended() => return Err(map_file_error(error)),
        };
        context.check_active().map_err(map_file_error)?;
        access.bind_location(path, identity).map_err(map_file_error)
    }

    /// Read one data file's footer, or hand back the copy this scan already has.
    ///
    /// Splits of one file may read it at the same time. All of them get the
    /// copy that was stored first, because page indexes are loaded once per
    /// copy.
    pub async fn footer_async(
        &self,
        access: &FsAccessHandle,
        context: &FileReadContext,
        path: &str,
        file_size: u64,
        policy: novarocks_fs::ParquetInterpretationPolicy,
    ) -> Result<ParquetMetadataInspection, ConnectorError> {
        let file = access
            .bind_location(path, FileIdentity::new(path, file_size, None))
            .map_err(map_file_error)?;
        self.bound_footer(file, context, policy).await
    }

    async fn bound_footer(
        &self,
        file: BoundFile,
        context: &FileReadContext,
        policy: novarocks_fs::ParquetInterpretationPolicy,
    ) -> Result<ParquetMetadataInspection, ConnectorError> {
        context.check_active().map_err(map_file_error)?;
        let key = (file.access_domain(), file.identity().clone(), policy);
        if let Some(cached) = self.lock()?.get(&key) {
            return Ok(cached.clone());
        }
        let inspection =
            novarocks_fs::inspect_parquet_metadata_async(file, context.clone(), policy)
                .await
                .map_err(map_file_error)?;
        Ok(self.lock()?.entry(key).or_insert(inspection).clone())
    }

    /// Publish an identity-bound footer parsed from B-accounted preparation.
    /// A later demanded reader reuses this exact snapshot through the normal
    /// file/domain lookup rather than issuing a second footer request.
    pub fn remember(&self, inspection: ParquetMetadataInspection) -> Result<(), ConnectorError> {
        let key = (
            inspection.access_domain(),
            inspection.identity().clone(),
            inspection.interpretation_policy(),
        );
        self.lock()?.entry(key).or_insert(inspection);
        Ok(())
    }

    /// How many distinct footers this scan has read.
    pub fn len(&self) -> Result<usize, ConnectorError> {
        Ok(self.lock()?.len())
    }

    pub fn is_empty(&self) -> Result<bool, ConnectorError> {
        Ok(self.lock()?.is_empty())
    }

    fn lock(&self) -> Result<FooterCacheGuard<'_>, ConnectorError> {
        self.entries.lock().map_err(|error| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("iceberg parquet footer cache lock: {error}"),
            )
        })
    }
}

/// The relation-level facts one page source reads a data file against.
///
/// A data scan and a change window are different relations with different
/// handles, and neither handle converts into the other -- a change window has
/// no snapshot, no pushdown predicate, and no table location. What a reader
/// actually needs from either is a set of frozen facts, so they are named here
/// directly instead of forcing one relation to impersonate the other.
#[derive(Clone, Debug)]
pub struct IcebergReadRelation {
    table_version: Option<FormatVersion>,
    read_projection: IcebergReadProjection,
    table_schema: Arc<Schema>,
    partition_spec: PartitionSpec,
    name_mapping: Option<Arc<NameMapping>>,
    effective_predicate: TupleDomain<IcebergColumnHandle>,
    scalar_integer_domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    delete_domains: super::delete_manager::DeleteDomainBindings,
}

impl IcebergReadRelation {
    pub(super) fn live_file(&self, split: &IcebergSplit) -> Option<LiveFile> {
        live_file(&self.delete_domains, split)
    }

    pub(super) async fn prepare_deletes(
        &self,
        split: &IcebergSplit,
        context: &FileReadContext,
    ) -> Result<VerifiedDeletes, ConnectorError> {
        VerifiedDeletes::prepare(
            split,
            &self.table_schema,
            &self.delete_domains,
            &DeleteEvaluationMode::ExcludeDeleted,
            Some(context),
        )
        .await
    }

    /// The facts a data scan of one split reads against.
    pub fn of_table(
        handle: &IcebergTableHandle,
        partition_spec_id: i32,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            table_version: Some(match handle.format_version() {
                1 => FormatVersion::V1,
                2 => FormatVersion::V2,
                3 => FormatVersion::V3,
                _ => return Err(invalid("unknown Iceberg table format version")),
            }),
            read_projection: IcebergReadProjection::for_table(handle),
            table_schema: Arc::new(handle.parse_table_schema()?),
            partition_spec: handle.parse_partition_spec(partition_spec_id)?,
            name_mapping: parse_name_mapping(handle.name_mapping_json())?,
            effective_predicate: handle.effective_predicate()?,
            scalar_integer_domains: handle.scalar_integer_domains().clone(),
            delete_domains: super::delete_manager::DeleteDomainBindings::Single(Arc::clone(
                handle.read_domain().ok_or_else(|| {
                    invalid("iceberg data reader requires its pinned read domain")
                })?,
            )),
        })
    }

    /// The facts a change-window split reads against.
    ///
    /// A change window pushes no predicate down: its rows are the difference
    /// of two pinned endpoints, and a filter the enumeration never saw could
    /// only remove rows the difference owns.
    pub fn of_change_window(
        handle: &IcebergChangeWindowHandle,
        partition_spec_id: i32,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            table_version: None,
            read_projection: IcebergReadProjection::for_state_owner(handle.aggregate_state_owner()),
            table_schema: Arc::new(handle.parse_table_schema()?),
            partition_spec: handle.parse_partition_spec(partition_spec_id)?,
            name_mapping: parse_name_mapping(handle.name_mapping_json())?,
            effective_predicate: TupleDomain::all(),
            scalar_integer_domains: handle
                .columns()
                .iter()
                .filter_map(|column| {
                    column
                        .scalar_integer_domain()
                        .map(|domain| (column.base_field_id(), domain))
                })
                .collect(),
            delete_domains: super::delete_manager::DeleteDomainBindings::Window {
                from: Arc::clone(handle.from_read_domain()),
                to: Arc::clone(handle.to_read_domain()),
            },
        })
    }

    /// Read one complete endpoint against its independently pinned owner.
    pub fn of_change_window_endpoint(
        handle: &IcebergChangeWindowHandle,
        partition_spec_id: i32,
        from: bool,
    ) -> Result<Self, ConnectorError> {
        let mut relation = Self::of_change_window(handle, partition_spec_id)?;
        relation.delete_domains =
            super::delete_manager::DeleteDomainBindings::Single(Arc::clone(if from {
                handle.from_read_domain()
            } else {
                handle.to_read_domain()
            }));
        Ok(relation)
    }

    pub fn table_schema(&self) -> &Arc<Schema> {
        &self.table_schema
    }

    /// Decode a split's partition values with the types this relation pinned.
    /// A file visible at both endpoints of a window is read as of the upper one.
    fn partition_values(&self, split: &IcebergSplit) -> Result<Struct, ConnectorError> {
        use super::delete_manager::DeleteDomainBindings;
        let (DeleteDomainBindings::Single(domain)
        | DeleteDomainBindings::Window { to: domain, .. }) = &self.delete_domains;
        let partition_type = domain
            .endpoint()
            .partition_type(self.partition_spec.spec_id())
            .map_err(|error| corrupt(format!("iceberg pinned partition type: {error}")))?;
        crate::delete_semantics::decode_partition_data_json_with_type(
            &self.partition_spec,
            &partition_type,
            split.partition_data_json(),
        )
        .map_err(|error| corrupt(format!("iceberg split partition data: {error}")))
    }
}

/// Everything one split's page stream needs, all of it already frozen or
/// process-local.
pub struct IcebergPageSourceRequest<'a> {
    pub relation: &'a IcebergReadRelation,
    pub split: &'a IcebergSplit,
    /// The scan's ordered output columns; they become the page's prefix.
    pub columns: &'a [IcebergColumnHandle],
    pub delete_manager: Arc<DeleteManager>,
    /// How the split's delete state is spent. An ordinary scan excludes
    /// deleted rows; a change window's reverse side selects them.
    pub delete_mode: DeleteEvaluationMode,
    pub footers: Arc<ParquetFooterCache>,
    pub access_binding: IcebergReadBinding,
    pub context: FileReadContext,
    pub budget: ReaderSizing,
    pub reader_options: FileReaderOptions,
    pub parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
    /// Names this split within its task attempt; the only scheduling identity.
    pub scheduled_split_sequence_id: u64,
    pub dynamic_filter: Arc<IcebergDynamicFilter>,
    /// Opaque data input prepared for this exact bound file. The active reader
    /// still chooses the authoritative decode ranges and fills any misses.
    pub prepared_input: Option<PreparedFileInput>,
    pub pending_preparation_control: Option<Arc<dyn ConnectorPreparationControl>>,
    pub(crate) output_projection: Option<super::output::OutputProjection>,
}

pub(super) struct TableChangesPageSourceRequest<'a> {
    pub(super) handle: &'a TableChangesFunctionHandle,
    pub(super) split: &'a TableChangesSplit,
    pub(super) columns: &'a [IcebergColumnHandle],
    pub(super) footers: Arc<ParquetFooterCache>,
    pub(super) access_binding: IcebergReadBinding,
    pub(super) context: FileReadContext,
    pub(super) budget: ReaderSizing,
    pub(super) reader_options: FileReaderOptions,
    pub(super) parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
    pub(super) scheduled_split_sequence_id: u64,
}

pub(super) fn create_table_changes_page_stream(
    request: TableChangesPageSourceRequest<'_>,
    turn: &ConnectorTurn,
) -> Result<novarocks_connector_api::connector::read_stack::OwnedConnectorPageStream, ConnectorError>
{
    let split = request.split;
    if request.handle.read_identity() != split.read_identity() {
        return Err(invalid(
            "iceberg table_changes split belongs to a different read window",
        ));
    }
    request.context.check_active().map_err(map_file_error)?;
    admit_parquet_format(split.file_format())?;
    reject_encryption_material(split.decryption_data(), split.path())?;
    let table_schema: Arc<Schema> = Arc::new(
        crate::metadata_json::from_str(request.handle.table_schema_json())
            .map_err(|error| corrupt(format!("iceberg table_changes end schema: {error}")))?,
    );
    let (partition_spec, partition_values) = event_partition(split, &table_schema)?;
    let name_mapping = parse_name_mapping(request.handle.name_mapping_json())?;
    let file = DataFileRange::of_event(split);
    let (columns, output_projection) =
        super::output::table_changes_projection(request.columns, split)?;
    let read_projection = IcebergReadProjection::Sql;
    if file.is_whole_file()
        && let Some(source) = partition_constants_source(
            &file,
            &columns,
            PartitionOnlyLayout {
                table_version: None,
                schema: &table_schema,
                spec: &partition_spec,
                values: &partition_values,
                read_projection,
            },
            request.context.clone(),
            Some(output_projection.clone()),
        )?
    {
        return Ok(stream::partition_only_page_stream(source, turn, None));
    }
    stream::data_page_stream(
        DataSplitRequest {
            file,
            snapshot: None,
            read_projection,
            name_mapping,
            columns,
            footers: request.footers,
            access_binding: request.access_binding,
            context: request.context,
            budget: request.budget,
            reader_options: request.reader_options,
            parquet_policy: request.parquet_policy,
            scheduled_split_sequence_id: request.scheduled_split_sequence_id,
            dynamic_filter: Arc::new(
                novarocks_connector_api::connector::read_stack::CompleteAllDynamicFilter::new(
                    Default::default(),
                ),
            ),
            prepared_input: None,
            pending_preparation_control: None,
            output_projection: Some(output_projection),
        },
        AdmittedSplit {
            table_version: None,
            verified: None,
            table_schema,
            partition_spec,
            partition_values,
            effective_predicate: TupleDomain::all(),
        },
        turn,
    )
}

fn event_partition(
    split: &TableChangesSplit,
    table_schema: &Schema,
) -> Result<(PartitionSpec, Struct), ConnectorError> {
    let writer_schema: Schema = crate::metadata_json::from_str(split.manifest_schema_json())
        .map_err(|error| corrupt(format!("iceberg event manifest schema: {error}")))?;
    let spec: PartitionSpec = crate::metadata_json::from_str(split.manifest_partition_spec_json())
        .map_err(|error| corrupt(format!("iceberg event manifest partition spec: {error}")))?;
    if spec.spec_id() != split.partition_spec_id() {
        return Err(corrupt(
            "iceberg event partition spec ID differs from its manifest",
        ));
    }
    let values = crate::delete_semantics::decode_partition_data_json(
        &spec,
        &writer_schema,
        split.partition_data_json(),
    )
    .map_err(|error| corrupt(format!("iceberg event manifest partition tuple: {error}")))?;
    // The original tuple has already been checked against its writer schema.
    // Identity values can supply surviving columns under the same field ID.
    let promoted = spec
        .fields()
        .iter()
        .zip(values.iter())
        .map(|(field, value)| {
            let value = value.cloned();
            match (value, table_schema.field_by_id(field.source_id)) {
                (Some(Literal::Primitive(value)), Some(target))
                    if field.transform == crate::iceberg::spec::Transform::Identity =>
                {
                    let Type::Primitive(target) = target.field_type.as_ref() else {
                        return Some(Literal::Primitive(value));
                    };
                    Some(Literal::Primitive(
                        crate::manifest::partition_types::resolved_partition_primitive(
                            &value, target,
                        )
                        .into_owned(),
                    ))
                }
                (value, _) => value,
            }
        })
        .collect();
    Ok((spec, promoted))
}

/// A split's facts once its format, encryption material and partition spec
/// are admitted. Admission reads nothing.
struct AdmittedSplit {
    table_version: Option<FormatVersion>,
    verified: Option<VerifiedDeletes>,
    table_schema: Arc<Schema>,
    partition_spec: PartitionSpec,
    partition_values: Struct,
    effective_predicate: TupleDomain<IcebergColumnHandle>,
}

fn admit_split(request: &IcebergPageSourceRequest<'_>) -> Result<AdmittedSplit, ConnectorError> {
    let split = request.split;
    if split.file_format() == IcebergFileFormat::Orc
        && request.relation.table_version.is_some()
        && request.relation.read_projection == IcebergReadProjection::Sql
        && request.delete_mode == DeleteEvaluationMode::ExcludeDeleted
    {
        orc::admit(request)?;
    } else {
        admit_parquet_format(split.file_format())?;
    }
    reject_encryption_material(
        split.decryption_data(),
        &format!("iceberg data file {}", split.path()),
    )?;

    for column in request.columns {
        let declaration = request
            .relation
            .scalar_integer_domains
            .get(&column.base_field_id())
            .copied();
        if column.scalar_integer_domain() != declaration {
            return Err(invalid(
                "Iceberg scan column declaration differs from its frozen relation",
            ));
        }
    }
    let table_schema = Arc::clone(&request.relation.table_schema);
    let partition_spec = request.relation.partition_spec.clone();
    if partition_spec.spec_id() != split.partition_spec_id() {
        return Err(invalid(format!(
            "iceberg data file {} was planned under partition spec {} but is read against spec {}",
            split.path(),
            split.partition_spec_id(),
            partition_spec.spec_id()
        )));
    }
    let partition_values = request.relation.partition_values(split)?;
    Ok(AdmittedSplit {
        table_version: request.relation.table_version,
        verified: None,
        table_schema,
        partition_spec,
        partition_values,
        effective_predicate: request.relation.effective_predicate.clone(),
    })
}

/// The fast path that needs no byte of the data file, when the split has one.
fn partition_only_source(
    request: &IcebergPageSourceRequest<'_>,
    admitted: &AdmittedSplit,
) -> Result<Option<IcebergPartitionOnlyPageSource>, ConnectorError> {
    // The fast path answers "every row of this file", which is only the right
    // answer when deletes hide rows. A mode that *selects* rows -- the change
    // window's reverse side, or reverse equality projection -- would get every
    // row of the file back with the right shape and the wrong contents.
    if request.delete_mode != DeleteEvaluationMode::ExcludeDeleted {
        return Ok(None);
    }
    try_partition_only_page_source(
        request.split,
        request.columns,
        request.relation,
        &admitted.partition_values,
        request.context.clone(),
        request.output_projection.clone(),
    )
}

/// Everything one data split's reader is built from, owned so that a page
/// stream can build it in its first poll.
#[derive(Clone)]
struct DataFileRange {
    event_generation: Option<LiveFile>,
    path: Arc<str>,
    start: i64,
    length: i64,
    file_size: i64,
    file_record_count: i64,
    retained_bytes: u64,
}

impl DataFileRange {
    fn of_split(split: &IcebergSplit) -> Self {
        Self {
            event_generation: None,
            path: split.path_arc(),
            start: split.start(),
            length: split.length(),
            file_size: split.file_size(),
            file_record_count: split.file_record_count(),
            retained_bytes: split.retained_size_in_bytes(),
        }
    }

    fn of_event(split: &TableChangesSplit) -> Self {
        Self {
            event_generation: split
                .added_snapshot_id()
                .map(|id| (*split.read_identity().table_uuid().as_bytes(), id)),
            path: split.path_arc(),
            start: split.start(),
            length: split.length(),
            file_size: split.file_size(),
            file_record_count: split.file_record_count(),
            retained_bytes: split.retained_size_in_bytes(),
        }
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn is_whole_file(&self) -> bool {
        self.start == 0 && self.length == self.file_size
    }

    fn read_range(&self) -> Result<FileReadRange, ConnectorError> {
        file_read_range(self.start, self.length, self.is_whole_file())
    }
}

struct SnapshotDataRead {
    split: IcebergSplit,
    manager: Arc<DeleteManager>,
    domains: super::delete_manager::DeleteDomainBindings,
    mode: DeleteEvaluationMode,
}

struct DataSplitRequest {
    file: DataFileRange,
    snapshot: Option<SnapshotDataRead>,
    read_projection: IcebergReadProjection,
    name_mapping: Option<Arc<NameMapping>>,
    columns: Vec<IcebergColumnHandle>,
    footers: Arc<ParquetFooterCache>,
    access_binding: IcebergReadBinding,
    context: FileReadContext,
    budget: ReaderSizing,
    reader_options: FileReaderOptions,
    parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
    scheduled_split_sequence_id: u64,
    dynamic_filter: Arc<IcebergDynamicFilter>,
    prepared_input: Option<PreparedFileInput>,
    pending_preparation_control: Option<Arc<dyn ConnectorPreparationControl>>,
    output_projection: Option<super::output::OutputProjection>,
}

impl DataSplitRequest {
    fn of(request: IcebergPageSourceRequest<'_>) -> Self {
        Self {
            file: DataFileRange::of_split(request.split),
            snapshot: Some(SnapshotDataRead {
                split: request.split.clone(),
                manager: request.delete_manager,
                domains: request.relation.delete_domains.clone(),
                mode: request.delete_mode,
            }),
            read_projection: request.relation.read_projection,
            name_mapping: request.relation.name_mapping.clone(),
            columns: request.columns.to_vec(),
            footers: request.footers,
            access_binding: request.access_binding,
            context: request.context,
            budget: request.budget,
            reader_options: request.reader_options,
            parquet_policy: request.parquet_policy,
            scheduled_split_sequence_id: request.scheduled_split_sequence_id,
            dynamic_filter: request.dynamic_filter,
            prepared_input: request.prepared_input,
            pending_preparation_control: request.pending_preparation_control,
            output_projection: request.output_projection,
        }
    }

    /// The prepared input's backing capacity, held from creation until the
    /// split's reader is closed.
    fn prepared_retained_capacity(&self) -> u64 {
        self.prepared_input
            .as_ref()
            .map_or(0, |input| input.retained_backing_capacity() as u64)
    }

    /// What the split retains before a reader is open; the page source built
    /// from it reports the same.
    fn retained_base_bytes(&self) -> u64 {
        self.file
            .retained_bytes
            .saturating_add(self.prepared_retained_capacity())
    }

    fn into_source(
        self,
        admitted: AdmittedSplit,
        delete_filter: Option<SplitDeleteFilter>,
        successor_control: Arc<SuccessorPreparationGroup>,
    ) -> IcebergDataPageSource {
        let hidden_columns = delete_filter
            .as_ref()
            .map_or(&[][..], SplitDeleteFilter::required_hidden_columns);
        let prepared_retained_capacity = self.prepared_retained_capacity();
        IcebergDataPageSource {
            table_version: admitted.table_version,
            partition_path: None,
            modified_micros: None,
            snapshot: self.snapshot,
            table_schema: admitted.table_schema,
            read_projection: self.read_projection,
            name_mapping: self.name_mapping,
            partition_spec: admitted.partition_spec,
            partition_values: admitted.partition_values,
            layout: ScanLayout::new(self.columns, hidden_columns),
            delete_filter,
            effective_predicate: admitted.effective_predicate,
            access_binding: self.access_binding,
            context: self.context,
            footers: self.footers,
            budget: self.budget,
            reader_options: self.reader_options,
            parquet_policy: self.parquet_policy,
            dynamic_filter: LiveDynamicFilter::new(
                self.dynamic_filter,
                self.scheduled_split_sequence_id,
            ),
            prepared_retained_capacity,
            prepared_input: self.prepared_input,
            successor_preparation: None,
            successor_control,
            footer: None,
            dynamic_filter_columns: Vec::new(),
            pruned_row_groups: Vec::new(),
            state: ReaderState::NotOpened,
            row_window: ReaderPageSourceWithRowPositions::default(),
            retired_bytes: 0,
            completed_bytes: 0,
            retired_file_metrics: Default::default(),
            file_metrics: Default::default(),
            delivered_rows: Arc::default(),
            first_file_batch: None,
            pending_output: None,
            output_projection: self.output_projection,
            retained_bytes: self.file.retained_bytes,
            file: self.file,
            finished: false,
        }
    }
}

pub(super) struct PreparedInputRequest<'a> {
    pub(super) verified: &'a VerifiedDeletes,
    pub(super) relation: &'a IcebergReadRelation,
    pub(super) split: &'a IcebergSplit,
    pub(super) columns: &'a [IcebergColumnHandle],
    pub(super) delete_mode: &'a DeleteEvaluationMode,
    pub(super) footer: &'a ParquetMetadataInspection,
    pub(super) file: BoundFile,
    pub(super) context: FileReadContext,
    pub(super) budget: ReaderSizing,
    pub(super) reader_options: FileReaderOptions,
    pub(super) parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
}

/// What a split reads of its file, decided once when its columns are bound.
///
/// Every open of the split and its successor preparation share it, so none of
/// them binds the columns or judges the static condition again.
struct SplitReadPlan {
    // Successor preparation must retain the same authorized, pinned source.
    file: BoundFile,
    projection: FileProjection,
    predicates: Arc<[ParquetLeafPredicate]>,
    /// Row groups of the split's range that the static condition leaves.
    candidates: Vec<u32>,
}

impl SplitReadPlan {
    fn new(
        file: BoundFile,
        binding: &IcebergSchemaBinding,
        predicate: &TupleDomain<IcebergColumnHandle>,
        footer: &ParquetMetadataInspection,
        range: FileReadRange,
    ) -> Result<Self, ConnectorError> {
        let parquet = footer.raw_metadata().file_metadata().schema_descr();
        let predicates = binding.leaf_predicates(predicate, parquet);
        let candidates = footer
            .candidate_row_groups(range, &predicates)
            .map_err(map_file_error)?;
        Ok(Self {
            file,
            projection: FileProjection::RootIndices(binding.root_projection().to_vec()),
            predicates: predicates.into(),
            candidates,
        })
    }
}

/// How a split's file is reached and read, as input planning needs it.
struct SplitInputPlanner {
    range: FileReadRange,
    budget: ReaderSizing,
    reader_options: FileReaderOptions,
    parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
}

impl SplitInputPlanner {
    /// The first contiguous range a reader of `row_groups` fetches.
    fn first_range(
        &self,
        footer: &ParquetMetadataInspection,
        read: &SplitReadPlan,
        row_groups: &[u32],
        context: FileReadContext,
    ) -> Result<Option<PlannedInput>, ConnectorError> {
        // A small file is retained whole when its footer is read. A second
        // speculative range would duplicate that work.
        if row_groups.is_empty()
            || read.file.identity().file_size() <= novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES
        {
            return Ok(None);
        }
        let file = read.file.clone();
        // The live filter can still change what is read, so plan whole column
        // ranges and leave exact pages to the reader that opens.
        let request = FileReadRequest {
            file: file.clone(),
            format: novarocks_fs::FileFormat::Parquet(self.parquet_policy),
            range: self.range,
            projection: read.projection.clone(),
            sizing: self.budget,
            predicates: Arc::new([]),
            row_groups: Some(row_groups.iter().map(|&ordinal| ordinal as usize).collect()),
            options: self.reader_options,
            prepared_input: None,
            context,
        };
        let ranges = plan_parquet_input_ranges(&request, footer).map_err(map_file_error)?;
        Ok(ranges
            .into_iter()
            .next()
            .map(|range| PlannedInput { file, range }))
    }
}

/// Plan the first physical input range of a split from an already prepared
/// footer on the scan CPU. This path performs no metadata network request.
/// Delete closure classification determines projection only; it does not load
/// delete artifacts. The live filter is intentionally rechecked at promotion.
pub(super) fn plan_iceberg_prepared_input(
    request: PreparedInputRequest<'_>,
) -> Result<Option<PlannedInput>, ConnectorError> {
    let PreparedInputRequest {
        verified,
        relation,
        split,
        columns,
        delete_mode,
        footer,
        file,
        context,
        budget,
        reader_options,
        parquet_policy,
    } = request;
    admit_parquet_format(split.file_format())?;
    reject_encryption_material(
        split.decryption_data(),
        &format!("iceberg data file {}", split.path()),
    )?;

    if relation.partition_spec.spec_id() != split.partition_spec_id() {
        return Err(invalid(format!(
            "iceberg data file {} was planned under partition spec {} but is read against spec {}",
            split.path(),
            split.partition_spec_id(),
            relation.partition_spec.spec_id()
        )));
    }
    let partition_values = relation.partition_values(split)?;
    if *delete_mode == DeleteEvaluationMode::ExcludeDeleted
        && try_partition_only_page_source(
            split,
            columns,
            relation,
            &partition_values,
            context.clone(),
            None,
        )?
        .is_some()
    {
        return Ok(None);
    }
    let layout = ScanLayout::new(columns.to_vec(), &verified.hidden);
    let binding = bind_scan_columns(IcebergSchemaBindingRequest {
        table_version: relation.table_version,
        table_schema: &relation.table_schema,
        file_schema: footer.schema(),
        name_mapping: relation.name_mapping.clone(),
        partition_spec: Some(&relation.partition_spec),
        partition_values: Some(&partition_values),
        columns: layout.handles(),
    })?;
    let range = file_read_range(split.start(), split.length(), split.is_whole_file())?;
    let read = SplitReadPlan::new(file, &binding, &relation.effective_predicate, footer, range)?;
    let planner = SplitInputPlanner {
        range,
        budget,
        reader_options,
        parquet_policy,
    };
    planner.first_range(footer, &read, &read.candidates, context)
}

fn file_read_range(
    start: i64,
    length: i64,
    whole_file: bool,
) -> Result<FileReadRange, ConnectorError> {
    if whole_file {
        return Ok(FileReadRange::WholeFile);
    }
    let start = u64::try_from(start)
        .map_err(|_| corrupt("iceberg split start offset is negative".to_owned()))?;
    let length = u64::try_from(length)
        .map_err(|_| corrupt("iceberg split length is negative".to_owned()))?;
    FileReadRange::bounded(start, length).map_err(map_file_error)
}

/// Change feeds and prepared byte plans are specific to Parquet.
fn admit_parquet_format(format: IcebergFileFormat) -> Result<(), ConnectorError> {
    match format {
        IcebergFileFormat::Parquet => Ok(()),
        IcebergFileFormat::Orc => Err(unsupported(
            "iceberg ORC data files are not readable by this page source",
        )),
        IcebergFileFormat::Avro => Err(unsupported(
            "iceberg AVRO data files are not readable by this page source",
        )),
        IcebergFileFormat::Puffin => Err(invalid(
            "an iceberg data split is never in the puffin delete-artifact format",
        )),
    }
}

/// Modular encryption is contracted but not implemented.
///
/// The rejection names the file and nothing else: key metadata and AAD
/// prefixes never reach a message, a log, or a `Debug` rendering.
fn reject_encryption_material(
    material: Option<&ParquetFileDecryptionData>,
    what: &str,
) -> Result<(), ConnectorError> {
    let Some(material) = material else {
        return Ok(());
    };
    if material.key_metadata().is_empty() && material.aad_prefix().is_empty() {
        return Ok(());
    }
    Err(unsupported(format!(
        "{what} carries parquet decryption material, which this read stack does not implement"
    )))
}

fn parse_name_mapping(json: Option<&str>) -> Result<Option<Arc<NameMapping>>, ConnectorError> {
    let Some(json) = json else {
        return Ok(None);
    };
    let mapping = crate::schema_mapping::parse_name_mapping(json)
        .map_err(|error| invalid(format!("iceberg name mapping json is invalid: {error}")))?;
    Ok(Some(Arc::new(mapping)))
}

// ---------------------------------------------------------------------------
// Partition-only fast path
// ---------------------------------------------------------------------------

/// Build the partition-only page source when every precondition holds.
///
/// The path is legal only when the split covers the whole file, has no
/// deletes, has an unconstrained effective predicate, and every requested
/// column is an identity partition column. All four facts are frozen, so the
/// data file is never opened and the record count comes straight from the
/// manifest.
fn try_partition_only_page_source(
    split: &IcebergSplit,
    columns: &[IcebergColumnHandle],
    relation: &IcebergReadRelation,
    partition_values: &Struct,
    context: FileReadContext,
    output_projection: Option<super::output::OutputProjection>,
) -> Result<Option<IcebergPartitionOnlyPageSource>, ConnectorError> {
    if !split.is_whole_file()
        || !split.deletes().is_empty()
        || !relation.effective_predicate.is_all()
    {
        return Ok(None);
    }
    partition_constants_source(
        &DataFileRange::of_split(split),
        columns,
        PartitionOnlyLayout {
            table_version: relation.table_version,
            schema: &relation.table_schema,
            spec: &relation.partition_spec,
            values: partition_values,
            read_projection: relation.read_projection,
        },
        context,
        output_projection,
    )
}

struct PartitionOnlyLayout<'a> {
    table_version: Option<FormatVersion>,
    schema: &'a Schema,
    spec: &'a PartitionSpec,
    values: &'a Struct,
    read_projection: IcebergReadProjection,
}

fn partition_constants_source(
    file: &DataFileRange,
    columns: &[IcebergColumnHandle],
    layout: PartitionOnlyLayout<'_>,
    context: FileReadContext,
    output_projection: Option<super::output::OutputProjection>,
) -> Result<Option<IcebergPartitionOnlyPageSource>, ConnectorError> {
    let binding = bind_scan_columns(IcebergSchemaBindingRequest {
        table_version: layout.table_version,
        table_schema: layout.schema,
        // An empty file schema forces every column onto a non-physical source,
        // so a column that would need the file cannot slip into this path.
        file_schema: &Arc::new(ArrowSchema::empty()),
        name_mapping: None,
        partition_spec: Some(layout.spec),
        partition_values: Some(layout.values),
        columns,
    });
    // A binding failure here only proves the fast path does not apply. The
    // ordinary reader re-binds against the real footer and raises the same
    // error properly if it is a genuine one.
    let Ok(binding) = binding else {
        return Ok(None);
    };
    let mut constants = Vec::with_capacity(binding.columns().len());
    for column in binding.columns() {
        match column.source() {
            IcebergColumnSource::IdentityPartitionConstant(value) => {
                let array = constant_column(value.as_ref(), column.target(), 1)?;
                let target =
                    output_carrier(column.target(), layout.read_projection, layout.schema)?;
                constants.push((array, target));
            }
            IcebergColumnSource::Physical { .. }
            | IcebergColumnSource::MutationSpecId(_)
            | IcebergColumnSource::MutationPartition(_)
            | IcebergColumnSource::InitialDefault(_)
            | IcebergColumnSource::TypedNull
            | IcebergColumnSource::Metadata(_)
            | IcebergColumnSource::StoredRowLineage(_) => return Ok(None),
        }
    }
    let total_rows = u64::try_from(file.file_record_count).map_err(|_| {
        corrupt(format!(
            "iceberg data file {} declares a negative record count",
            file.path()
        ))
    })?;
    Ok(Some(IcebergPartitionOnlyPageSource {
        constants,
        read_projection: layout.read_projection,
        total_rows,
        emitted_rows: 0,
        context,
        temporal_output: super::output::temporal_output(
            binding.columns(),
            output_projection.as_ref(),
        )?,
        output_projection,
        retained_bytes: file.retained_bytes,
    }))
}

/// A split that needs no byte of its data file: its pages are constants.
pub struct IcebergPartitionOnlyPageSource {
    constants: Vec<(ArrayRef, arrow::datatypes::DataType)>,
    read_projection: IcebergReadProjection,
    total_rows: u64,
    emitted_rows: u64,
    context: FileReadContext,
    temporal_output: Arc<[Option<super::output::TemporalOutputColumn>]>,
    output_projection: Option<super::output::OutputProjection>,
    retained_bytes: u64,
}

impl IcebergPartitionOnlyPageSource {
    fn next_page(&mut self) -> Result<Option<SourcePage>, ConnectorError> {
        if self.is_exhausted() {
            return Ok(None);
        }
        let remaining = self.total_rows - self.emitted_rows;
        use novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY;
        use novarocks_value_arrays::measure::{OutputColumn, OutputRows};
        let rows = remaining.min(u64::from(ENGINE_OUTPUT_POLICY.max_rows.get())) as usize;
        let columns = self
            .constants
            .iter()
            .map(|(array, target)| {
                let column = OutputColumn::constant(array, target);
                if self.read_projection.projects_fixed_as_binary() {
                    column.with_fixed_binary_projection()
                } else {
                    column
                }
            })
            .collect::<Vec<_>>();
        let projected = self
            .output_projection
            .as_ref()
            .map(|projection| projection.project(&columns))
            .transpose()?;
        let projected = projected.as_deref().unwrap_or(&columns);
        let mut pending = super::output::OutputCursor::new(
            projected,
            OutputRows::Contiguous(0..rows),
            &self.context,
        )?
        .with_temporal(&self.temporal_output, projected)?;
        let page = pending.next_page(&self.context)?;
        if let Some(page) = &page {
            self.emitted_rows += page.position_count() as u64;
        }
        Ok(page)
    }

    fn is_exhausted(&self) -> bool {
        self.emitted_rows >= self.total_rows
    }

    fn metrics(&self) -> PageSourceMetrics {
        PageSourceMetrics {
            completed_bytes: 0,
            completed_positions: self.emitted_rows,
            read_time_nanos: 0,
            ..Default::default()
        }
    }

    fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }
}

fn constant_column(
    value: Option<&Literal>,
    field: &Field,
    rows: usize,
) -> Result<ArrayRef, ConnectorError> {
    match value {
        None => Ok(arrow::array::new_null_array(field.data_type(), rows)),
        Some(literal) => {
            crate::default_value::literal_to_constant_array(literal, field.data_type(), rows)
                .map_err(|error| {
                    corrupt(format!(
                        "iceberg identity partition constant for {}: {error}",
                        field.name()
                    ))
                })
        }
    }
}

fn runtime_page_schema(schema: &ArrowSchema, columns: &[ArrayRef]) -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new_with_metadata(
        schema
            .fields()
            .iter()
            .zip(columns)
            .map(|(field, column)| {
                Arc::new(
                    Field::new(
                        field.name(),
                        column.data_type().clone(),
                        field.is_nullable() || column.null_count() > 0,
                    )
                    .with_metadata(field.metadata().clone()),
                )
            })
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

// ---------------------------------------------------------------------------
// The data split
// ---------------------------------------------------------------------------

/// The physical reader of one run, awaited by the split's page stream.
type SplitReader = Box<novarocks_fs::AsyncFileBatchReader>;

struct ParquetRuns {
    plan: RowGroupPlan,
    read: Arc<SplitReadPlan>,
}

enum ReaderState {
    NotOpened,
    Open {
        /// Absent between two runs of the plan, while the next surviving row
        /// groups are still being chosen.
        reader: Option<SplitReader>,
        parquet: Option<ParquetRuns>,
        binding: Box<IcebergSchemaBinding>,
        page_schema: Arc<ArrowSchema>,
        output_targets: Vec<arrow::datatypes::DataType>,
        temporal_output: Arc<[Option<super::output::TemporalOutputColumn>]>,
        checks: Vec<PredicateCheck>,
        positions_required: bool,
    },
    Drained,
}

/// Which row groups are still ahead of the reader, and how they may be chosen.
///
/// A whole-file split owns every footer row group, so it can name each one the
/// static condition leaves and re-ask the filter before reading it. A byte-bounded split cannot: the reader
/// selects row groups by byte offset and the public footer facts carry no
/// row-group offset, so the surviving set is chosen once and handed to the
/// reader, which intersects it with the range.
enum RowGroupPlan {
    PerRowGroup {
        /// Ascending row-group ordinals, from the next one to consider.
        remaining: std::collections::VecDeque<u32>,
        first_pending: bool,
    },
    WholeRange {
        /// Ordinals that survived the one consultation this split can make.
        surviving: Option<Vec<u32>>,
        pending: bool,
    },
}

impl RowGroupPlan {
    /// Whether every row group this split owns has been read or skipped.
    fn is_exhausted(&self) -> bool {
        match self {
            Self::PerRowGroup { remaining, .. } => remaining.is_empty(),
            Self::WholeRange { pending, .. } => !*pending,
        }
    }
}

/// The row groups the plan offers for the next reader.
enum NextCandidates {
    /// Already judged; `None` means "whatever the byte range selects".
    WholeRange(Option<Vec<u32>>),
    /// Still to be judged, ascending.
    PerRowGroup(Vec<u32>),
}

/// One column domain the page source still has to prove per row.
struct PredicateCheck {
    channel: usize,
    domain: Domain,
}

/// The per-split reader state a page stream moves through its steps.
pub struct IcebergDataPageSource {
    partition_path: Option<String>,
    modified_micros: Option<i64>,
    table_version: Option<FormatVersion>,
    output_projection: Option<super::output::OutputProjection>,
    pending_output: Option<super::output::OutputCursor>,
    file: DataFileRange,
    table_schema: Arc<Schema>,
    read_projection: IcebergReadProjection,
    name_mapping: Option<Arc<NameMapping>>,
    partition_spec: PartitionSpec,
    partition_values: Struct,
    layout: ScanLayout,
    delete_filter: Option<SplitDeleteFilter>,
    snapshot: Option<SnapshotDataRead>,
    effective_predicate: TupleDomain<IcebergColumnHandle>,
    access_binding: IcebergReadBinding,
    context: FileReadContext,
    footers: Arc<ParquetFooterCache>,
    budget: ReaderSizing,
    reader_options: FileReaderOptions,
    parquet_policy: novarocks_fs::ParquetInterpretationPolicy,
    dynamic_filter: LiveDynamicFilter,
    prepared_input: Option<PreparedFileInput>,
    prepared_retained_capacity: u64,
    /// At most the next ordered row group of the active source. Its control
    /// does not own or cancel the active reader's demand operation.
    successor_preparation: Option<(u32, PreparedRangeCandidate)>,
    successor_control: Arc<SuccessorPreparationGroup>,
    /// The immutable footer, kept for the life of the split so a row group can
    /// be judged without reading it again.
    footer: Option<ParquetMetadataInspection>,
    /// The scan's dynamic-filter columns this file can answer for. Empty means
    /// no prune is possible for this split, however the filter evolves.
    dynamic_filter_columns: Vec<DynamicFilterColumn>,
    /// The row groups this split proved it need not read, in decision order.
    pruned_row_groups: Vec<DynamicFilterRowGroupId>,
    state: ReaderState,
    row_window: ReaderPageSourceWithRowPositions,
    /// Bytes read by readers this split has already closed. The open reader's
    /// own counter is added on top, so a plan that opens one reader per row
    /// group still reports one monotonic total.
    retired_bytes: u64,
    completed_bytes: u64,
    /// File counters from readers already retired by this split.
    retired_file_metrics: novarocks_fs::FileMetricsSnapshot,
    /// Monotonic total including the currently open reader.
    file_metrics: novarocks_fs::FileMetricsSnapshot,
    /// Rows of delivered file batches. The stream reads it while a step that
    /// owns this source is still running.
    delivered_rows: Arc<std::sync::atomic::AtomicU64>,
    first_file_batch: Option<novarocks_connector_api::connector::read_stack::FileReaderFirstBatch>,
    retained_bytes: u64,
    finished: bool,
}

impl IcebergDataPageSource {
    /// Resolves the file's access, reads its footer and binds the split to
    /// it.
    async fn open(&mut self) -> Result<(), ConnectorError> {
        let live = self
            .snapshot
            .as_ref()
            .and_then(|s| live_file(&s.domains, &s.split))
            .or(self.file.event_generation);
        let file = self
            .footers
            .bind_data(
                &self.access_binding,
                &self.context,
                self.file.path(),
                self.file_size()?,
                live,
            )
            .await?;
        self.read_file_metadata(&file).await?;
        if self
            .snapshot
            .as_ref()
            .is_some_and(|s| s.split.file_format() == IcebergFileFormat::Orc)
        {
            return self.open_orc(file).await;
        }
        let footer = self
            .footers
            .bound_footer(file.clone(), &self.context, self.parquet_policy)
            .await?;
        self.open_with_footer(file, footer)
    }

    async fn read_file_metadata(&mut self, file: &BoundFile) -> Result<(), ConnectorError> {
        use super::delete_manager::DeleteDomainBindings;
        use super::schema_binding::IcebergMetadataColumn;
        let requested = |role: IcebergMetadataColumn| {
            self.layout
                .handles()
                .iter()
                .any(|column| column.base_field_id() == role.field_id())
        };
        if requested(IcebergMetadataColumn::PartitionPath) {
            let snapshot = self
                .snapshot
                .as_ref()
                .ok_or_else(|| invalid("Partition path requires an Iceberg data split"))?;
            let (DeleteDomainBindings::Single(domain)
            | DeleteDomainBindings::Window { to: domain, .. }) = &snapshot.domains;
            let types = domain
                .endpoint()
                .partition_type(self.partition_spec.spec_id())
                .map_err(|error| corrupt(format!("iceberg pinned partition type: {error}")))?;
            let mut path = String::new();
            for ((field, ty), value) in self
                .partition_spec
                .fields()
                .iter()
                .zip(types.fields())
                .zip(self.partition_values.fields())
            {
                if !path.is_empty() {
                    path.push('/');
                }
                let value = field
                    .transform
                    .to_human_string(&ty.field_type, value.as_ref());
                path.push_str(
                    &url::form_urlencoded::Serializer::new(String::new())
                        .append_pair(&field.name, &value)
                        .finish(),
                );
            }
            self.partition_path = Some(path);
        }
        if requested(IcebergMetadataColumn::FileModifiedTime) {
            let millis = file
                .modification_time_ms(&self.context.bounded_cancellation())
                .await
                .map_err(map_file_error)?;
            self.modified_micros = Some(
                millis
                    .checked_mul(1000)
                    .ok_or_else(|| corrupt("File modification time exceeds timestamp range"))?,
            );
        }
        Ok(())
    }

    fn file_size(&self) -> Result<u64, ConnectorError> {
        u64::try_from(self.file.file_size).map_err(|_| {
            corrupt(format!(
                "iceberg data file {} declares a negative size",
                self.file.path()
            ))
        })
    }

    /// Judges and binds the split against its footer; no I/O.
    fn open_with_footer(
        &mut self,
        file: BoundFile,
        footer: ParquetMetadataInspection,
    ) -> Result<(), ConnectorError> {
        let checks = self.layout.predicate_checks(&self.effective_predicate)?;
        self.dynamic_filter_columns = self.dynamic_filter.resolve_columns(&footer);
        // The footer checkpoint judges the whole split at once. A split whose
        // every row group is proven impossible is finished without opening any
        // reader at all.
        let (surviving, pruned) = self.surviving_row_groups(&footer);
        if surviving.is_empty() && !footer.row_groups().is_empty() {
            self.record_pruned(&pruned, DynamicFilterCheckpoint::Footer);
            self.footer = Some(footer);
            self.finished = true;
            self.state = ReaderState::Drained;
            return Ok(());
        }

        let binding = bind_scan_columns(IcebergSchemaBindingRequest {
            table_version: self.table_version,
            table_schema: &self.table_schema,
            file_schema: footer.schema(),
            name_mapping: self.name_mapping.clone(),
            partition_spec: Some(&self.partition_spec),
            partition_values: Some(&self.partition_values),
            columns: self.layout.handles(),
        })?;
        let footer = footer
            .with_split_layout(
                self.file.read_range()?,
                &FileProjection::RootIndices(binding.root_projection().to_vec()),
                binding.dictionary_roots(self.layout.prefix_len(), self.read_projection),
            )
            .map_err(map_file_error)?;

        let read = Arc::new(SplitReadPlan::new(
            file,
            &binding,
            &self.effective_predicate,
            &footer,
            self.file.read_range()?,
        )?);

        // A whole-file split owns every footer row group by ordinal, so it can
        // re-ask the filter before each candidate it has not read. A byte-bounded
        // split cannot name its own row groups -- the reader selects them by
        // byte offset and the footer facts published here carry no offset --
        // so it consults once and hands the surviving set to the reader.
        let plan = if self.file.is_whole_file() {
            if read.candidates.is_empty() {
                // No reader will open to count what the condition excluded.
                self.file_metrics.row_groups_pruned = footer.row_groups().len() as u64;
            }
            RowGroupPlan::PerRowGroup {
                remaining: read.candidates.iter().copied().collect(),
                first_pending: true,
            }
        } else {
            // This is the one decision a byte-bounded split can make, so it is
            // also the one that is recorded.
            self.record_pruned(&pruned, DynamicFilterCheckpoint::Footer);
            RowGroupPlan::WholeRange {
                surviving: (surviving.len() != footer.row_groups().len()).then_some(surviving),
                pending: true,
            }
        };

        self.footer = Some(footer);
        let positions_required = self.positions_required(&binding);
        self.install_scan(
            binding,
            checks,
            positions_required,
            None,
            Some(ParquetRuns { plan, read }),
        )
    }

    fn positions_required(&self, binding: &IcebergSchemaBinding) -> bool {
        // A bounded split is defined by a row range, so its rows can only be
        // named by their file-level absolute positions. Deletes and row
        // lineage need them for the same reason.
        !self.file.is_whole_file()
            || self
                .delete_filter
                .as_ref()
                .is_some_and(|filter| !filter.is_empty())
            || binding.requires_row_positions()
    }

    fn install_scan(
        &mut self,
        binding: IcebergSchemaBinding,
        checks: Vec<PredicateCheck>,
        positions_required: bool,
        reader: Option<SplitReader>,
        parquet: Option<ParquetRuns>,
    ) -> Result<(), ConnectorError> {
        let page_schema = Arc::new(ArrowSchema::new(
            binding
                .columns()
                .iter()
                .map(|column| Arc::clone(column.target()))
                .collect::<Vec<_>>(),
        ));
        let (scan, _) = self.layout.split(binding.columns());
        let output_targets = scan
            .iter()
            .map(|column| {
                output_carrier(
                    column.target(),
                    self.read_projection
                        .for_column(column.handle().base_field_id()),
                    &self.table_schema,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let temporal_output =
            super::output::temporal_output(scan, self.output_projection.as_ref())?;

        self.state = ReaderState::Open {
            reader,
            parquet,
            binding: Box::new(binding),
            page_schema,
            output_targets,
            temporal_output,
            checks,
            positions_required,
        };
        Ok(())
    }

    /// Judge every row group of this split once, keeping the two sides apart.
    ///
    /// The caller decides whether this consultation is the one that gets
    /// recorded: a whole-file split re-asks per row group and records there,
    /// so recording here as well would report one prune twice.
    fn surviving_row_groups(&self, footer: &ParquetMetadataInspection) -> (Vec<u32>, Vec<u32>) {
        let mut surviving = Vec::with_capacity(footer.row_groups().len());
        let mut pruned = Vec::new();
        for layout in footer.row_groups() {
            match consult_dynamic_filter(
                &self.dynamic_filter,
                layout.ordinal,
                &self.dynamic_filter_columns,
                footer,
            ) {
                DynamicFilterVerdict::ReadEverything => surviving.push(layout.ordinal),
                DynamicFilterVerdict::SkipRowGroup => pruned.push(layout.ordinal),
            }
        }
        (surviving, pruned)
    }

    /// Log and report the row groups this split proved it need not read.
    fn record_pruned(&mut self, ordinals: &[u32], _checkpoint: DynamicFilterCheckpoint) {
        for ordinal in ordinals {
            let row_group = self.dynamic_filter.row_group(*ordinal);
            #[cfg(novarocks_dev_controls)]
            emit_row_group_pruned_marker(&self.access_binding, row_group, _checkpoint);
            self.pruned_row_groups.push(row_group);
        }
    }

    /// Open the reader for the next run of row groups this split must read.
    ///
    /// Returns `false` once the plan is exhausted. Every row group is judged
    /// against the filter as it stands at this moment, which is what lets a
    /// filter that arrived mid-split prune the row groups that follow.
    async fn open_next_run(&mut self) -> Result<bool, ConnectorError> {
        let Some(row_groups) = self.next_run()? else {
            return Ok(false);
        };
        let reader = self.open_reader(row_groups).await?;
        self.install_reader(reader)
    }

    fn install_reader(&mut self, reader: SplitReader) -> Result<bool, ConnectorError> {
        let ReaderState::Open {
            reader: slot,
            binding,
            ..
        } = &mut self.state
        else {
            return Ok(false);
        };
        if let Some(file_schema) = reader.decoder_file_schema() {
            let decoder_binding = bind_decoder_columns(IcebergSchemaBindingRequest {
                table_version: self.table_version,
                table_schema: &self.table_schema,
                file_schema,
                name_mapping: self.name_mapping.clone(),
                partition_spec: Some(&self.partition_spec),
                partition_values: Some(&self.partition_values),
                columns: self.layout.handles(),
            })?;
            if decoder_binding.root_projection() != binding.root_projection() {
                return Err(corrupt(format!(
                    "iceberg data file {} changed its bound Parquet root projection",
                    self.file.path()
                )));
            }
            **binding = decoder_binding;
        }
        *slot = Some(reader);
        Ok(true)
    }

    /// Chooses the next run's row groups against the filter as it stands now,
    /// and takes over the successor's prepared input when the run reads it.
    /// `None` once the plan is exhausted; `Some(None)` reads whatever the
    /// byte range selects.
    fn next_run(&mut self) -> Result<Option<Option<Vec<u32>>>, ConnectorError> {
        let Some(footer) = self.footer.clone() else {
            return Ok(None);
        };
        // Read the plan out first: judging a row group needs the filter and the
        // pruned-row-group log, which cannot be borrowed while the plan is.
        let Some((candidates, checkpoint)) = self.take_next_candidates() else {
            return Ok(None);
        };

        let row_groups = match candidates {
            NextCandidates::WholeRange(surviving) => surviving,
            NextCandidates::PerRowGroup(candidates) => {
                // A filter that can still tighten is re-asked before every row
                // group that has not been read, so one run is one row group. A
                // filter that cannot tighten answers the whole remainder now.
                let stop_after_first = !self.dynamic_filter.is_complete();
                let mut run = Vec::new();
                let mut rest = std::collections::VecDeque::new();
                let mut pruned = Vec::new();
                for ordinal in candidates {
                    if !run.is_empty() && stop_after_first {
                        rest.push_back(ordinal);
                        continue;
                    }
                    match consult_dynamic_filter(
                        &self.dynamic_filter,
                        ordinal,
                        &self.dynamic_filter_columns,
                        &footer,
                    ) {
                        DynamicFilterVerdict::ReadEverything => run.push(ordinal),
                        DynamicFilterVerdict::SkipRowGroup => pruned.push(ordinal),
                    }
                }
                self.restore_remaining(rest);
                self.record_pruned(&pruned, checkpoint);
                if run.is_empty() {
                    return Ok(None);
                }
                // Reading every row group of the file is what this split did
                // before any filter existed, so it is expressed the same way.
                (run.len() != footer.row_groups().len()).then_some(run)
            }
        };

        if let Some((ordinal, mut candidate)) = self.successor_preparation.take() {
            let selected = row_groups
                .as_ref()
                .is_none_or(|groups| groups.contains(&ordinal));
            if selected && let Some(input) = candidate.take_ready()? {
                self.prepared_input = Some(input);
            }
            drop(candidate);
        }
        Ok(Some(row_groups))
    }

    /// Take the row groups the plan offers next, marking that offer consumed.
    fn take_next_candidates(&mut self) -> Option<(NextCandidates, DynamicFilterCheckpoint)> {
        let ReaderState::Open {
            parquet: Some(ParquetRuns { plan, .. }),
            ..
        } = &mut self.state
        else {
            return None;
        };
        match plan {
            RowGroupPlan::WholeRange { surviving, pending } => {
                if !*pending {
                    return None;
                }
                *pending = false;
                Some((
                    NextCandidates::WholeRange(surviving.clone()),
                    DynamicFilterCheckpoint::FirstRowGroup,
                ))
            }
            RowGroupPlan::PerRowGroup {
                remaining,
                first_pending,
            } => {
                if remaining.is_empty() {
                    return None;
                }
                let checkpoint = if *first_pending {
                    *first_pending = false;
                    DynamicFilterCheckpoint::FirstRowGroup
                } else {
                    DynamicFilterCheckpoint::NextRowGroup
                };
                let candidates = remaining.iter().copied().collect();
                remaining.clear();
                Some((NextCandidates::PerRowGroup(candidates), checkpoint))
            }
        }
    }

    /// Give the plan back the row groups this run did not claim.
    fn restore_remaining(&mut self, rest: std::collections::VecDeque<u32>) {
        if let ReaderState::Open {
            parquet:
                Some(ParquetRuns {
                    plan: RowGroupPlan::PerRowGroup { remaining, .. },
                    ..
                }),
            ..
        } = &mut self.state
        {
            *remaining = rest;
        }
    }

    /// Open one Parquet reader over an explicit row-group selection.
    ///
    /// `None` means "whatever the range selects", which is byte for byte what
    /// this split did before any filter existed.
    async fn open_reader(
        &mut self,
        row_groups: Option<Vec<u32>>,
    ) -> Result<SplitReader, ConnectorError> {
        let shared = self
            .footer
            .as_ref()
            .is_some_and(|footer| footer.identity().generation().is_some());
        let access = self
            .access_binding
            .resolve_reader_access([self.file.path()], &self.context, shared)
            .await?;
        let request = self.reader_request(&access, row_groups)?;
        novarocks_fs::open_file_reader_async(request, self.footer.as_ref())
            .await
            .map(Box::new)
            .map_err(map_file_error)
    }

    /// The physical read request of one run; no I/O.
    fn reader_request(
        &mut self,
        access: &FsAccessHandle,
        row_groups: Option<Vec<u32>>,
    ) -> Result<FileReadRequest, ConnectorError> {
        let file_size = self.file_size()?;
        let ReaderState::Open {
            parquet: Some(ParquetRuns { read, .. }),
            ..
        } = &self.state
        else {
            return Err(invalid(
                "iceberg page source opened a reader before binding its columns",
            ));
        };
        let (projection, predicates) = (read.projection.clone(), Arc::clone(&read.predicates));
        let range = self.file.read_range()?;
        let file = access
            .bind_location(
                self.file.path(),
                self.footer
                    .as_ref()
                    .ok_or_else(|| invalid("iceberg reader opened without a footer"))?
                    .identity()
                    .clone(),
            )
            .map_err(map_file_error)?;
        Ok(FileReadRequest {
            file,
            format: novarocks_fs::FileFormat::Parquet(self.parquet_policy),
            range,
            projection,
            sizing: self.budget,
            predicates,
            row_groups: row_groups.map(|ordinals| {
                ordinals
                    .into_iter()
                    .map(|ordinal| ordinal as usize)
                    .collect()
            }),
            options: self.reader_options,
            prepared_input: self.input_for_next_open(file_size),
            context: self.context.clone(),
        })
    }

    /// The prepared bytes the next reader starts from. A small file is held
    /// whole, and every later reader of the split reads from the same bytes.
    fn input_for_next_open(&mut self, file_size: u64) -> Option<PreparedFileInput> {
        if let Some(input) = self.prepared_input.as_mut() {
            input.accept();
        }
        match &self.prepared_input {
            Some(input) if input.range() == (0..file_size) => Some(input.clone()),
            _ => self.prepared_input.take(),
        }
    }

    /// The row groups this split proved it need not read.
    pub fn pruned_row_groups(&self) -> &[DynamicFilterRowGroupId] {
        &self.pruned_row_groups
    }
}

impl IcebergDataPageSource {
    /// Advances the preparation of the next ordered row group within the
    /// supplied capacity, without moving the decode cursor.
    fn advance_successor_preparation(
        &mut self,
        remaining_input_bytes: u64,
        remaining_candidates: usize,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        if self.snapshot.is_none() || self.finished {
            return Ok(ConnectorPreparationProgress::Deferred);
        }
        let next = match &self.state {
            ReaderState::Open {
                reader: Some(_),
                parquet:
                    Some(ParquetRuns {
                        plan: RowGroupPlan::PerRowGroup { remaining, .. },
                        read,
                    }),
                ..
            } => remaining
                .front()
                .map(|&ordinal| (ordinal, Arc::clone(read))),
            _ => None,
        };
        let Some((next_ordinal, read)) = next else {
            return Ok(ConnectorPreparationProgress::Deferred);
        };
        if self
            .successor_preparation
            .as_ref()
            .is_some_and(|(ordinal, _)| *ordinal != next_ordinal)
        {
            // A newly arrived filter may skip the old target. Its operation
            // stays in the stable control until the actual exit is observed.
            self.successor_preparation = None;
        }
        if self.successor_preparation.is_none() {
            if remaining_candidates == 0 {
                return Ok(ConnectorPreparationProgress::Deferred);
            }
            let Some(footer) = self.footer.clone() else {
                return Ok(ConnectorPreparationProgress::Deferred);
            };
            let input = SplitInputPlanner {
                range: self.file.read_range()?,
                budget: self.budget,
                reader_options: self.reader_options,
                parquet_policy: self.parquet_policy,
            };
            let planner = Arc::new(move |context: FileReadContext| {
                input.first_range(&footer, &read, &[next_ordinal], context)
            });
            let Some(candidate) = PreparedRangeCandidate::new(self.context.clone(), planner) else {
                return Ok(ConnectorPreparationProgress::Deferred);
            };
            self.successor_control.add(candidate.control());
            self.successor_preparation = Some((next_ordinal, candidate));
        }
        self.successor_preparation
            .as_mut()
            .expect("successor candidate was just installed")
            .1
            .advance(remaining_input_bytes)
    }

    fn successor_preparation_candidate_count(&self) -> usize {
        let ready_active = self
            .successor_preparation
            .as_ref()
            .is_some_and(|(_, candidate)| candidate.control().is_drained());
        self.successor_control
            .undrained_candidate_count()
            .saturating_add(usize::from(ready_active))
    }

    fn metrics(&self) -> PageSourceMetrics {
        PageSourceMetrics {
            completed_bytes: self.completed_bytes,
            completed_positions: self
                .delivered_rows
                .load(std::sync::atomic::Ordering::Relaxed),
            // File reads are timed where their bytes are accepted.
            read_time_nanos: 0,
            file: page_source_file_metrics(self.file_metrics),
        }
    }
}

impl IcebergDataPageSource {
    /// Memory the split itself retains, apart from its successor and promoted
    /// preparation, which report their own live retention.
    fn retained_base_bytes(&self) -> u64 {
        let binding = match &self.state {
            ReaderState::Open { binding, .. } => binding
                .retained_size_in_bytes()
                .saturating_add(size_of::<IcebergSchemaBinding>() as u64),
            ReaderState::NotOpened | ReaderState::Drained => 0,
        };
        self.retained_bytes
            .saturating_add(binding)
            .saturating_add(self.prepared_retained_capacity)
    }

    /// Drops the split's open reader; waits for nothing.
    fn close_reader(&mut self) -> Result<(), ConnectorError> {
        // The reader is dropped whatever its own close says: a closed split
        // must not keep an open file handle alive because the underlying
        // close reported a late I/O error.
        let state = std::mem::replace(&mut self.state, ReaderState::Drained);
        let reader_result = if let ReaderState::Open {
            reader: Some(mut reader),
            ..
        } = state
        {
            self.file_metrics =
                file_metrics_saturating_add(self.retired_file_metrics, reader.metrics_snapshot());
            self.completed_bytes = self.file_metrics.bytes_read;
            reader.close().map_err(map_file_error)
        } else {
            Ok(())
        };
        self.prepared_input = None;
        self.prepared_retained_capacity = 0;
        self.pending_output = None;
        reader_result
    }
}

impl IcebergDataPageSource {
    /// The split's next page: a decoded batch judged by deletes and the
    /// remaining predicate. A run of fully filtered batches still has
    /// cooperation points at its original decode and filter boundaries.
    async fn produce_page_async(
        &mut self,
        turn: &ConnectorTurn,
    ) -> Result<Option<SourcePage>, ConnectorError> {
        if matches!(self.state, ReaderState::NotOpened) {
            self.open().await?;
        }
        loop {
            if let Some(cursor) = &mut self.pending_output {
                turn.cooperate().await;
                if let Some(page) = cursor.next_page(&self.context)? {
                    if cursor.is_exhausted() {
                        self.pending_output = None;
                    }
                    return Ok(Some(page));
                }
                self.pending_output = None;
            }
            let Some(file_batch) = self.next_file_batch(turn).await? else {
                return Ok(None);
            };
            self.plan_output(file_batch)?;
            if self.pending_output.is_none() {
                turn.cooperate().await;
            }
        }
    }

    /// The next decoded batch of the split, opening the next run of row
    /// groups whenever the current one is drained. `None` once the split is.
    async fn next_file_batch(
        &mut self,
        turn: &ConnectorTurn,
    ) -> Result<Option<novarocks_fs::FileBatch>, ConnectorError> {
        loop {
            // A run ends at a row-group boundary, which is exactly where a
            // tighter dynamic filter can still save the next decode.
            if matches!(&self.state, ReaderState::Open { reader: None, .. })
                && !self.open_next_run().await?
            {
                return Ok(self.finish());
            }
            let ReaderState::Open {
                reader: Some(reader),
                ..
            } = &mut self.state
            else {
                self.finished = true;
                return Ok(None);
            };
            let reader_batch_rows = reader.reader_batch_rows();
            let next = reader.next_batch().await;
            if let Some(batch) = self.observe_batch(next)? {
                self.delivered_rows.fetch_add(
                    batch.batch.num_rows() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                if self.first_file_batch.is_none()
                    && let Some(reader_batch_rows) = reader_batch_rows
                    && batch.batch.num_rows() > 0
                {
                    self.first_file_batch = Some(
                        novarocks_connector_api::connector::read_stack::FileReaderFirstBatch {
                            max_read_rows: self.budget.max_read_rows.get(),
                            max_read_bytes: self.budget.max_read_bytes,
                            reader_batch_rows,
                            decoded_rows: batch.batch.num_rows(),
                        },
                    );
                }
                return Ok(Some(batch));
            }
            if self.retire_run()? {
                return Ok(self.finish());
            }
            turn.cooperate().await;
        }
    }

    fn finish(&mut self) -> Option<novarocks_fs::FileBatch> {
        self.finished = true;
        self.state = ReaderState::Drained;
        None
    }

    /// Folds the open reader's counters into the split's and returns its
    /// batch, if it produced one.
    fn observe_batch(
        &mut self,
        next: novarocks_fs::FileResult<Option<novarocks_fs::FileBatch>>,
    ) -> Result<Option<novarocks_fs::FileBatch>, ConnectorError> {
        if let ReaderState::Open {
            reader: Some(reader),
            ..
        } = &self.state
        {
            self.file_metrics =
                file_metrics_saturating_add(self.retired_file_metrics, reader.metrics_snapshot());
            self.completed_bytes = self.file_metrics.bytes_read;
        }
        next.map_err(map_file_error)
    }

    /// Retires the drained run's reader and its counters. True when the plan
    /// has nothing left, so the split is drained; otherwise the plan decides,
    /// against the filter as it now stands, what comes next.
    fn retire_run(&mut self) -> Result<bool, ConnectorError> {
        self.retired_bytes = self.completed_bytes;
        self.retired_file_metrics = self.file_metrics;
        let ReaderState::Open {
            reader, parquet, ..
        } = &mut self.state
        else {
            return Ok(true);
        };
        let exhausted = parquet.as_ref().is_none_or(|runs| runs.plan.is_exhausted());
        if let Some(mut reader) = reader.take() {
            reader.close().map_err(map_file_error)?;
        }
        Ok(exhausted)
    }

    /// Apply table semantics once to the source batch and retain the surviving
    /// row domain until the final producer publishes every prefix.
    fn plan_output(&mut self, file_batch: novarocks_fs::FileBatch) -> Result<(), ConnectorError> {
        let ReaderState::Open {
            binding,
            page_schema,
            output_targets,
            temporal_output,
            checks,
            positions_required,
            ..
        } = &self.state
        else {
            return Err(invalid(
                "iceberg page source assembled a page before binding its columns",
            ));
        };
        let positions = file_batch.physical_row_positions;
        if *positions_required && positions.is_none() {
            return Err(corrupt(format!(
                "iceberg data file {} did not report required absolute row positions",
                self.file.path()
            )));
        }
        if let Some(positions) = positions.as_ref() {
            self.row_window.observe(positions, self.file.path())?;
            if let Some(end) = self.row_window.end_row_position()
                && end > self.file.file_record_count as u64
            {
                return Err(corrupt(format!(
                    "iceberg data file {} produced absolute row position {} beyond its {} records",
                    self.file.path(),
                    end - 1,
                    self.file.file_record_count
                )));
            }
        }

        let facts = IcebergSplitFacts {
            path: self.file.path(),
            partition_path: self.partition_path.as_deref(),
            modified_micros: self.modified_micros,
            file_first_row_id: self
                .snapshot
                .as_ref()
                .and_then(|read| read.split.file_first_row_id()),
            data_sequence_number: self
                .snapshot
                .as_ref()
                .and_then(|read| read.split.data_sequence_number()),
        };
        let rows = file_batch.batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let columns = binding.materialize_for_scan(
            &file_batch.batch,
            positions.as_ref(),
            &facts,
            self.layout.prefix_len(),
            &mut || self.context.check_active().map_err(map_file_error),
        )?;

        // Both decisions address the original rows, each on its own columns.
        let (scan, keys) = self.layout.split(&columns);
        let mut keep = if let Some(delete_filter) = self
            .delete_filter
            .as_ref()
            .filter(|filter| !filter.is_empty())
        {
            let positions = positions.as_ref().ok_or_else(|| {
                corrupt(format!(
                    "iceberg deletes for {} need absolute row positions",
                    self.file.path()
                ))
            })?;
            // Equality keys bind against their unique internal projection.
            // Output columns may repeat the same field ID, including aliases.
            let (_, fields) = self.layout.split(page_schema.fields());
            let delete_fields = ArrowSchema::new(fields.to_vec());
            let delete_columns = keys
                .iter()
                .map(|column| Arc::clone(&column.array))
                .collect::<Vec<_>>();
            let delete_batch = RecordBatch::try_new_with_options(
                runtime_page_schema(&delete_fields, &delete_columns),
                delete_columns,
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .map_err(|error| corrupt(format!("iceberg delete projection failed: {error}")))?;
            Some(delete_filter.evaluate(&delete_batch, positions)?)
        } else {
            None
        };
        for check in checks.iter() {
            let column = &scan[check.channel];
            let mask = evaluate_domain(&column.array, &check.domain, self.file.path())?;
            let mask = if column.constant {
                BooleanArray::from(vec![mask.value(0); rows])
            } else {
                mask
            };
            keep = Some(match keep {
                None => mask,
                Some(previous) => arrow::compute::and(&previous, &mask).map_err(|error| {
                    corrupt(format!("iceberg row predicate conjunction failed: {error}"))
                })?,
            });
        }

        use novarocks_value_arrays::measure::{OutputColumn, OutputRows};
        let row_domain = match keep.as_ref().map(surviving_positions) {
            Some(selected) if selected.is_empty() => return Ok(()),
            Some(selected) if selected.len() < rows => OutputRows::SharedSelected(selected.into()),
            _ if rows == 0 => return Ok(()),
            _ => OutputRows::Contiguous(0..rows),
        };
        let output = scan
            .iter()
            .zip(output_targets)
            .map(|(source, target)| {
                let target = match source.array.data_type() {
                    arrow::datatypes::DataType::Dictionary(keys, values)
                        if **keys == arrow::datatypes::DataType::Int32
                            && novarocks_scalar_types::dictionary_value_layout(target).as_ref()
                                == Some(values.as_ref()) =>
                    {
                        source.array.data_type()
                    }
                    _ => target,
                };
                let column = if source.constant {
                    OutputColumn::constant(&source.array, target)
                } else {
                    OutputColumn::new(&source.array, target)
                };
                if self.read_projection.projects_fixed_as_binary() {
                    column.with_fixed_binary_projection()
                } else {
                    column
                }
            })
            .collect::<Vec<_>>();
        let projected = self
            .output_projection
            .as_ref()
            .map(|projection| projection.project(&output))
            .transpose()?;
        let projected = projected.as_deref().unwrap_or(&output);
        self.pending_output = Some(
            super::output::OutputCursor::new(projected, row_domain, &self.context)?
                .with_temporal(temporal_output, projected)?,
        );
        Ok(())
    }
}

/// Preserve the source carrier for Fixed unless the selected projection maps it to bytes.
fn output_carrier(
    field: &Field,
    projection: IcebergReadProjection,
    table_schema: &Schema,
) -> Result<arrow::datatypes::DataType, ConnectorError> {
    use arrow::datatypes::{DataType, FieldRef};
    use novarocks_scalar_types::ValueLogicalType;
    let child = |field: &FieldRef| {
        let carrier = output_carrier(field, projection, table_schema)?;
        Ok::<_, ConnectorError>(if &carrier == field.data_type() {
            Arc::clone(field)
        } else {
            Arc::new(field.as_ref().clone().with_data_type(carrier))
        })
    };
    Ok(match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(child)
                .collect::<Result<Vec<_>, _>>()?
                .into(),
        ),
        DataType::List(item) => DataType::List(child(item)?),
        DataType::Map(entries, ordered) => DataType::Map(child(entries)?, *ordered),
        ty => {
            let id = crate::schema_mapping::field_id_for_arrow_field(field).map_err(corrupt)?;
            let domain = ValueLogicalType::Physical;
            let original = id.and_then(|id| table_schema.field_by_id(id));
            if let Some(storage) = original
                && let crate::iceberg::spec::Type::Primitive(primitive) =
                    storage.field_type.as_ref()
                && let Some(width) =
                    crate::schema_mapping::typed_value::plain_fixed_width(primitive, domain)
            {
                if ty != &DataType::FixedSizeBinary(width) {
                    return Err(corrupt(format!(
                        "Iceberg field ID {} requires fixed byte width {width}",
                        storage.id,
                    )));
                }
                if projection.projects_fixed_as_binary() {
                    projection.byte_carrier(&DataType::Binary, domain)
                } else {
                    ty.clone()
                }
            } else {
                projection.byte_carrier(ty, domain)
            }
        }
    })
}

fn file_metrics_saturating_add(
    left: novarocks_fs::FileMetricsSnapshot,
    right: novarocks_fs::FileMetricsSnapshot,
) -> novarocks_fs::FileMetricsSnapshot {
    novarocks_fs::FileMetricsSnapshot {
        bytes_read: left.bytes_read.saturating_add(right.bytes_read),
        read_requests: left.read_requests.saturating_add(right.read_requests),
        rows_decoded: left.rows_decoded.saturating_add(right.rows_decoded),
        batches_delivered: left
            .batches_delivered
            .saturating_add(right.batches_delivered),
        io_time_ns: left.io_time_ns.saturating_add(right.io_time_ns),
        decode_time_ns: left.decode_time_ns.saturating_add(right.decode_time_ns),
        row_groups_read: left.row_groups_read.saturating_add(right.row_groups_read),
        row_groups_pruned: left
            .row_groups_pruned
            .saturating_add(right.row_groups_pruned),
        orc_stripes_considered: left
            .orc_stripes_considered
            .saturating_add(right.orc_stripes_considered),
        orc_stripes_pruned: left
            .orc_stripes_pruned
            .saturating_add(right.orc_stripes_pruned),
        orc_stripes_opened: left
            .orc_stripes_opened
            .saturating_add(right.orc_stripes_opened),
        delayed_materialization_ranges: left
            .delayed_materialization_ranges
            .saturating_add(right.delayed_materialization_ranges),
        page_index_attempts: left
            .page_index_attempts
            .saturating_add(right.page_index_attempts),
        page_index_fallbacks: left
            .page_index_fallbacks
            .saturating_add(right.page_index_fallbacks),
        page_index_rows_considered: left
            .page_index_rows_considered
            .saturating_add(right.page_index_rows_considered),
        page_index_rows_pruned: left
            .page_index_rows_pruned
            .saturating_add(right.page_index_rows_pruned),
        partial_prefetch_copy_bytes: left
            .partial_prefetch_copy_bytes
            .saturating_add(right.partial_prefetch_copy_bytes),
    }
}

fn page_source_file_metrics(metrics: novarocks_fs::FileMetricsSnapshot) -> PageSourceFileMetrics {
    PageSourceFileMetrics {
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

fn surviving_positions(keep: &BooleanArray) -> Vec<u32> {
    (0..keep.len())
        .filter(|row| !keep.is_null(*row) && keep.value(*row))
        .map(|row| row as u32)
        .collect()
}

/// Prove one column domain row by row.
fn evaluate_domain(
    column: &ArrayRef,
    domain: &Domain,
    path: &str,
) -> Result<BooleanArray, ConnectorError> {
    let null_allowed = domain.null_allowed();
    let values = domain.values();
    let mut keep = Vec::with_capacity(column.len());
    if matches!(
        domain.value_type(),
        ConnectorValueType::Varchar | ConnectorValueType::Varbinary
    ) {
        let utf8 = domain.value_type() == ConnectorValueType::Varchar;
        let source = super::output::byte_source(column, utf8)
            .map_err(|error| corrupt(format!("iceberg predicate column of {path}: {error}")))?;
        for row in 0..column.len() {
            let value = source
                .value(row)
                .map_err(|error| corrupt(error.to_string()))?;
            keep.push(match value {
                None => null_allowed,
                Some(text) if utf8 => {
                    let text =
                        std::str::from_utf8(text).map_err(|error| corrupt(error.to_string()))?;
                    values.contains_value(&ConnectorValue::Varchar(Arc::from(text)))?
                }
                Some(bytes) => {
                    values.contains_value(&ConnectorValue::Varbinary(Arc::from(bytes)))?
                }
            });
        }
        return Ok(BooleanArray::from(keep));
    }
    for row in 0..column.len() {
        if column.is_null(row) {
            keep.push(null_allowed);
            continue;
        }
        let value = connector_value_at(column, domain.value_type(), row, path)?;
        keep.push(values.contains_value(&value)?);
    }
    Ok(BooleanArray::from(keep))
}

/// Read one exactly typed value out of a physical column.
///
/// The domain's own type is the authority: a column whose carrier cannot
/// produce that type is a binding failure, never a coercion opportunity.
fn connector_value_at(
    column: &ArrayRef,
    value_type: ConnectorValueType,
    row: usize,
    path: &str,
) -> Result<ConnectorValue, ConnectorError> {
    fn downcast<'a, T: 'static>(column: &'a ArrayRef, path: &str) -> Result<&'a T, ConnectorError> {
        column.as_any().downcast_ref::<T>().ok_or_else(|| {
            corrupt(format!(
                "iceberg predicate column of {path} has carrier {:?}, which cannot be compared",
                column.data_type()
            ))
        })
    }

    Ok(match value_type {
        // No wire Value arm exists for it and the decoder refuses a domain
        // typed this way, so reaching here means a predicate was built over a
        // column the engine already proved has no comparable counterpart.
        ConnectorValueType::NonComparable => {
            return Err(corrupt(format!(
                "iceberg predicate column of {path} is typed non-comparable, which has no value"
            )));
        }
        ConnectorValueType::Temporal(_) => {
            return Err(corrupt(format!(
                "iceberg predicate for {path} was not projected to its physical temporal unit"
            )));
        }
        ConnectorValueType::Boolean => {
            ConnectorValue::Boolean(downcast::<BooleanArray>(column, path)?.value(row))
        }
        ConnectorValueType::TinyInt => {
            ConnectorValue::TinyInt(downcast::<arrow::array::Int8Array>(column, path)?.value(row))
        }
        ConnectorValueType::SmallInt => {
            ConnectorValue::SmallInt(downcast::<Int16Array>(column, path)?.value(row))
        }
        ConnectorValueType::Integer => {
            ConnectorValue::Integer(downcast::<Int32Array>(column, path)?.value(row))
        }
        ConnectorValueType::BigInt => {
            ConnectorValue::BigInt(downcast::<Int64Array>(column, path)?.value(row))
        }
        ConnectorValueType::Real => {
            ConnectorValue::Real(downcast::<Float32Array>(column, path)?.value(row))
        }
        ConnectorValueType::Double => {
            ConnectorValue::Double(downcast::<Float64Array>(column, path)?.value(row))
        }
        ConnectorValueType::Decimal { precision, scale } => ConnectorValue::Decimal {
            unscaled: downcast::<Decimal128Array>(column, path)?.value(row),
            precision,
            scale,
        },
        ConnectorValueType::Date => {
            ConnectorValue::Date(downcast::<Date32Array>(column, path)?.value(row))
        }
        ConnectorValueType::TimeMicros => {
            ConnectorValue::TimeMicros(downcast::<Time64MicrosecondArray>(column, path)?.value(row))
        }
        ConnectorValueType::TimestampMicros => ConnectorValue::TimestampMicros(
            downcast::<TimestampMicrosecondArray>(column, path)?.value(row),
        ),
        ConnectorValueType::TimestampMillis => ConnectorValue::TimestampMillis(
            downcast::<TimestampMillisecondArray>(column, path)?.value(row),
        ),
        ConnectorValueType::TimestampTzMicros => ConnectorValue::TimestampTzMicros(
            downcast::<TimestampMicrosecondArray>(column, path)?.value(row),
        ),
        ConnectorValueType::TimestampNanos => ConnectorValue::TimestampNanos(
            downcast::<TimestampNanosecondArray>(column, path)?.value(row),
        ),
        ConnectorValueType::TimestampTzNanos => ConnectorValue::TimestampTzNanos(
            downcast::<TimestampNanosecondArray>(column, path)?.value(row),
        ),
        ConnectorValueType::Varchar | ConnectorValueType::Varbinary => {
            unreachable!("byte domains use the source's logical value access")
        }
        ConnectorValueType::Uuid => {
            let bytes = downcast::<FixedSizeBinaryArray>(column, path)?.value(row);
            ConnectorValue::Uuid(<[u8; 16]>::try_from(bytes).map_err(|_| {
                corrupt(format!(
                    "iceberg uuid column of {path} is not sixteen bytes wide"
                ))
            })?)
        }
        ConnectorValueType::Fixed { .. } => ConnectorValue::Fixed(Arc::from(
            downcast::<FixedSizeBinaryArray>(column, path)?.value(row),
        )),
    })
}

#[cfg(test)]
mod tests;
