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

//! Lazy Iceberg split enumeration over one pinned snapshot.
//!
//! The source turns an already-planned file list into byte-range splits in
//! bounded batches. It never opens a data file, never reads a Parquet footer,
//! and never consults the catalog: every fact it needs was frozen when the
//! snapshot was pinned, and re-deriving any of it here would reintroduce the
//! second resolution path this stack exists to remove.

use std::collections::{BTreeMap, BTreeSet};

use novarocks_connector_api::connector::read_stack::{
    ConnectorSplitBatch, ConnectorSplitEnumerator, DynamicFilterSnapshot, SplitSourceProfile,
};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::ConnectorError;
use novarocks_connector_types::TupleDomain;

use sha2::{Digest, Sha256};

use crate::change_planning::{FileChange, compare_window_files};
use crate::delete_semantics::{LoadView, project_window_deletes};
use crate::iceberg::spec::{Schema, Type};
use crate::manifest::scan_pruning::PartitionProjections;
use crate::read_model::IcebergReadFile;
#[cfg(test)]
use crate::read_model::{IcebergReadDeleteFile, IcebergReadDeleteFormat, IcebergReadDeleteKind};
use crate::read_snapshot::owned_backing::ScanBacking;
use std::sync::Arc;

use super::change_window::{
    IcebergAddedRows, IcebergChangeSplit, IcebergChangeWindowHandle, IcebergDeletedDataFileRows,
    IcebergVisibilityDifferenceRows,
};
use super::column_handle::{IcebergColumnHandle, corrupt, invalid, unsupported};
use super::split::{
    DEFAULT_MINIMUM_ASSIGNED_SPLIT_WEIGHT, IcebergFileFormat, IcebergSplit, IcebergSplitDeletes,
    IcebergSplitParams, IcebergSplitWeightParameters, ParquetFileDecryptionData,
    iceberg_split_weight,
};
use super::table_handle::{
    IcebergTableHandle, identity_partition_source_field_ids, physical_domains,
};

/// Use the immutable manifest location, never an endpoint or a signed request.
/// The resulting preference is independent of snapshot and page identity.
fn range_affinity_key(disk_enabled: bool, path: &str, start: i64, length: i64) -> Option<String> {
    if !disk_enabled {
        return None;
    }
    if let Some((scheme, rest)) = path.split_once("://")
        && (scheme.eq_ignore_ascii_case("https")
            || scheme.eq_ignore_ascii_case("http")
            || rest.split('/').next()?.contains('@'))
    {
        return None;
    }
    let digest = Sha256::new()
        .chain_update((path.len() as u64).to_be_bytes())
        .chain_update(path.as_bytes())
        .chain_update(start.to_be_bytes())
        .chain_update(length.to_be_bytes())
        .finalize();
    Some(format!("{digest:x}"))
}

/// The Iceberg default target split size.
pub const DEFAULT_TARGET_SPLIT_SIZE_BYTES: u64 = 128 * 1024 * 1024;

/// The Iceberg table property that overrides the default target split size.
pub const READ_SPLIT_TARGET_SIZE_PROPERTY: &str = "read.split.target-size";

/// Manifest facts about one delete file that the read view does not carry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergDeleteFileFacts {
    pub record_count: i64,
    pub row_position_lower_bound: Option<i64>,
    pub row_position_upper_bound: Option<i64>,
    pub decryption_data: Option<ParquetFileDecryptionData>,
}

/// One data file of the pinned snapshot, with every fact split production
/// needs and nothing that would require reopening the file.
#[derive(Clone, Debug)]
pub struct IcebergPlannedDataFile {
    /// The pinned-snapshot read view. Its `deletes` are the frozen applicable
    /// closure produced by the manifest walk, not a candidate list.
    pub read_file: IcebergReadFile,
    /// The manifest's declared format. Never inferred from the path.
    pub file_format: IcebergFileFormat,
    /// The manifest's `split_offsets`, empty when the writer recorded none.
    pub split_offsets: Vec<i64>,
    /// The manifest's `key_metadata`, empty when the file is not encrypted.
    pub key_metadata: Vec<u8>,
    /// Statistics frozen from the manifest, already expressed as a domain.
    pub file_statistics_domain: TupleDomain<IcebergColumnHandle>,
    pub decryption_data: Option<ParquetFileDecryptionData>,
}

/// Session-level knobs that change how files are cut, never what they contain.
#[derive(Clone, Copy, Debug)]
pub struct IcebergSplitEnumeratorOptions {
    /// Session `max_split_size`, when the session sets one.
    pub session_max_split_size: Option<u64>,
    /// Explicit session override permitting adjacent split-offset ranges of
    /// the *same* file to be merged up to the target size. Off by default:
    /// merging hides the writer's own row-group boundaries.
    pub merge_adjacent_split_offsets: bool,
    pub minimum_assigned_split_weight: f64,
}

impl Default for IcebergSplitEnumeratorOptions {
    fn default() -> Self {
        Self {
            session_max_split_size: None,
            merge_adjacent_split_offsets: false,
            minimum_assigned_split_weight: DEFAULT_MINIMUM_ASSIGNED_SPLIT_WEIGHT,
        }
    }
}

/// Decides which planned files are read and cuts them into splits. One file is
/// open at a time.
#[derive(Debug)]
pub(crate) struct SplitCutter {
    disk_enabled: bool,
    ordinary_table_query: bool,
    open: Option<(IcebergPlannedDataFile, PlannedFileRanges)>,
    schema: Arc<Schema>,
    /// The dynamic filter of the first batch, projected onto partitions. Later
    /// filters are only compared with file statistics.
    first_filter: Option<PartitionProjections>,
    effective_predicate: TupleDomain<IcebergColumnHandle>,
    /// Projected base-column field IDs, or `None` when the projection contains
    /// a nested field and the partition-only fast path can never apply.
    projected_base_field_ids: Option<BTreeSet<i32>>,
    identity_partition_source_field_ids: BTreeMap<i32, BTreeSet<i32>>,
    partition_types: BTreeMap<i32, Type>,
    target_split_size: i64,
    merge_adjacent_split_offsets: bool,
    weight_parameters: IcebergSplitWeightParameters,
    profile: SplitSourceProfile,
}

/// A lazily advancing enumerator over one pinned snapshot's data files.
#[derive(Debug)]
pub struct IcebergSplitEnumerator {
    files: std::vec::IntoIter<IcebergPlannedDataFile>,
    cutter: SplitCutter,
    /// Taken by the first batch, which projects its dynamic filter.
    unopened: Option<Unopened>,
    closed: bool,
    /// Set when planning already proved the scan reads nothing.
    exhausted: bool,
    finish_expanded_file: bool,
}

struct Unopened {
    handle: IcebergTableHandle,
    /// Charged for the projections where the request admits metadata.
    context: Option<Arc<ConnectorRequestContext>>,
}

impl std::fmt::Debug for Unopened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unopened")
            .field("handle", &self.handle)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FilePruningDecision {
    Keep,
    Static,
    Dynamic,
}

impl IcebergTableHandle {
    pub(crate) fn is_mv_refresh_input(&self) -> bool {
        self.is_mv_content_target()
            || self.has_mv_partition_selection()
            || self.exact_source_slice().is_some()
            || self.aggregate_state_owner().is_some()
    }
}

impl IcebergTableHandle {
    /// Three planning outcomes read nothing at all.
    pub(crate) fn reads_nothing(&self) -> Result<bool, ConnectorError> {
        Ok(self.snapshot_id().is_none()
            || self.limit() == Some(0)
            || self.effective_predicate()?.is_none())
    }
}

impl SplitCutter {
    pub(crate) fn try_new(
        table_handle: &IcebergTableHandle,
        schema: Arc<Schema>,
        options: IcebergSplitEnumeratorOptions,
        disk_enabled: bool,
    ) -> Result<Self, ConnectorError> {
        let mut partition_types = BTreeMap::new();
        let mut identity_partition_ids = BTreeMap::new();
        for spec_id in table_handle.partition_spec_jsons().keys() {
            let spec = table_handle.parse_partition_spec(*spec_id)?;
            let partition_type = match table_handle.read_domain() {
                Some(domain) => domain
                    .endpoint()
                    .partition_type(*spec_id)
                    .map_err(|e| invalid(e.to_string()))?,
                None => continue, // An empty table has no files or read domain.
            };
            partition_types.insert(*spec_id, Type::Struct(partition_type));
            identity_partition_ids.insert(*spec_id, identity_partition_source_field_ids(&spec));
        }

        let target_split_size = resolve_target_split_size(
            table_handle
                .storage_properties()
                .get(READ_SPLIT_TARGET_SIZE_PROPERTY)
                .map(String::as_str),
            &options,
        )?;
        let weight_parameters = IcebergSplitWeightParameters::try_new(
            target_split_size,
            options.minimum_assigned_split_weight,
        )?;

        let projected_base_field_ids = if table_handle
            .projected_columns()
            .iter()
            .all(IcebergColumnHandle::is_base_column)
        {
            Some(
                table_handle
                    .projected_columns()
                    .iter()
                    .map(IcebergColumnHandle::base_field_id)
                    .collect(),
            )
        } else {
            None
        };

        Ok(Self {
            disk_enabled,
            ordinary_table_query: table_handle.ordinary_table_query(),
            open: None,
            schema,
            first_filter: None,
            effective_predicate: table_handle.effective_predicate()?,
            projected_base_field_ids,
            identity_partition_source_field_ids: identity_partition_ids,
            partition_types,
            target_split_size: i64::try_from(target_split_size).unwrap_or(i64::MAX),
            merge_adjacent_split_offsets: options.merge_adjacent_split_offsets,
            weight_parameters,
            profile: SplitSourceProfile::default(),
        })
    }

    pub(crate) const fn profile(&self) -> SplitSourceProfile {
        self.profile
    }

    /// Whether every range of the files taken so far was handed out.
    pub(crate) const fn is_idle(&self) -> bool {
        self.open.is_none()
    }

    /// Take no more files, and drop the ranges of the open one.
    pub(crate) fn abandon(&mut self) {
        self.open = None;
        self.first_filter = None;
    }

    /// Test every file with the partition values this filter allows.
    pub(crate) fn keep_first_filter(&mut self, filter: Option<PartitionProjections>) {
        self.first_filter = filter;
    }

    /// Cut up to `max_size` splits, taking another file whenever the open one
    /// is used up. Fewer mean that `next_file` had no more to give.
    pub(crate) fn cut(
        &mut self,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
        mut next_file: impl FnMut() -> Option<IcebergPlannedDataFile>,
    ) -> Result<Vec<IcebergSplit>, ConnectorError> {
        let schema = Arc::clone(&self.schema);
        let mut predicate = None;
        let mut produced = Vec::new();
        while produced.len() < max_size {
            if let Some(split) = self.next_split()? {
                produced.push(split);
                continue;
            }
            let Some(file) = next_file() else {
                break;
            };
            let predicate = match &predicate {
                Some(predicate) => predicate,
                None => predicate.insert(physical_domains(
                    dynamic_filter.current_predicate(),
                    &schema,
                )?),
            };
            self.take_file(file, predicate)?;
        }
        self.profile.splits_emitted = self
            .profile
            .splits_emitted
            .saturating_add(u64::try_from(produced.len()).unwrap_or(u64::MAX));
        Ok(produced)
    }

    fn next_split(&mut self) -> Result<Option<IcebergSplit>, ConnectorError> {
        let Some((file, planned)) = self.open.as_mut() else {
            return Ok(None);
        };
        let read_file = &file.read_file;
        let extend_first = file.file_format == IcebergFileFormat::Orc
            && matches!(planned.ranges, FileRangeCursor::Offset(0));
        let (mut start, mut length) = planned
            .ranges
            .next(
                &file.split_offsets,
                read_file.size,
                self.target_split_size,
                self.merge_adjacent_split_offsets,
            )
            .expect("only files with remaining ranges are retained");
        // Earlier stripe offsets may be missing. Keep the merge decision
        // and next offset, but extend the first interval back to byte zero.
        if extend_first {
            length = start
                .checked_add(length)
                .ok_or_else(|| corrupt("ORC split end overflow".to_owned()))?;
            start = 0;
        }
        let split = IcebergSplit::try_new(IcebergSplitParams {
            path: read_file.path.clone(),
            start,
            length,
            file_size: read_file.size,
            file_record_count: planned.file_record_count,
            file_format: file.file_format,
            partition_spec_id: planned.partition_spec_id,
            partition_data_json: planned.partition_data_json.clone(),
            deletes: planned.deletes.clone(),
            file_statistics_domain: file.file_statistics_domain.clone(),
            data_sequence_number: read_file.data_sequence_number,
            added_snapshot_id: read_file.added_snapshot_id,
            file_first_row_id: read_file.first_row_id,
            decryption_data: None,
            split_weight: iceberg_split_weight(length, &planned.deletes, self.weight_parameters)?,
            affinity_key: range_affinity_key(self.disk_enabled, &read_file.path, start, length),
        })?;
        if planned.ranges.is_finished() {
            self.open = None;
        }
        Ok(Some(split))
    }

    /// Open the file unless its partition or statistics exclude it.
    fn take_file(
        &mut self,
        file: IcebergPlannedDataFile,
        dynamic_filter: &TupleDomain<IcebergColumnHandle>,
    ) -> Result<(), ConnectorError> {
        self.profile.files_considered = self.profile.files_considered.saturating_add(1);
        match self.file_pruning_decision(&file, dynamic_filter)? {
            FilePruningDecision::Static => {}
            FilePruningDecision::Dynamic => {
                self.profile.files_pruned = self.profile.files_pruned.saturating_add(1);
            }
            FilePruningDecision::Keep => {
                self.profile.files_expanded = self.profile.files_expanded.saturating_add(1);
                let ranges = self.open_file_ranges(&file)?;
                self.open = Some((file, ranges));
            }
        }
        Ok(())
    }

    /// Decide whether frozen manifest facts exclude a file, and distinguish
    /// the dynamic-filter contribution from ordinary static pruning. This is
    /// called only before opening a file cursor, so no pending/returned split is
    /// ever retracted.
    fn file_pruning_decision(
        &self,
        file: &IcebergPlannedDataFile,
        dynamic_filter: &TupleDomain<IcebergColumnHandle>,
    ) -> Result<FilePruningDecision, ConnectorError> {
        let effective = &self.effective_predicate;
        let statistics = &file.file_statistics_domain;
        if !effective.overlaps(statistics)? {
            return Ok(FilePruningDecision::Static);
        }
        let read_file = &file.read_file;
        if let Some(filter) = &self.first_filter
            && let Some(spec) = read_file.partition_spec_id.and_then(|id| filter.loaded(id))
            && !spec.file_may_match(
                read_file.partition_values.as_ref(),
                read_file.manifest.file_format,
            )?
        {
            return Ok(FilePruningDecision::Dynamic);
        }
        // Empty demand was handled at batch entry. For the remaining columns
        // only a new restriction from this batch can remove a candidate.
        let Some(dynamic) = dynamic_filter.domains() else {
            return Ok(FilePruningDecision::Dynamic);
        };
        for (column, domain) in dynamic {
            let possible = match (effective.domain_for(column), statistics.domain_for(column)) {
                (Some(e), Some(f)) => domain.overlaps_three(e, f)?,
                (Some(other), None) | (None, Some(other)) => domain.overlaps(other)?,
                (None, None) => true,
            };
            if !possible {
                return Ok(FilePruningDecision::Dynamic);
            }
        }
        Ok(FilePruningDecision::Keep)
    }

    fn open_file_ranges(
        &self,
        file: &IcebergPlannedDataFile,
    ) -> Result<PlannedFileRanges, ConnectorError> {
        admit_readable_data_file(file, self.ordinary_table_query)?;
        let read_file = &file.read_file;
        let partition_spec_id = read_file.partition_spec_id.ok_or_else(|| {
            corrupt(format!(
                "iceberg data file {} is missing its partition spec id",
                read_file.path
            ))
        })?;
        let file_record_count = read_file.record_count.ok_or_else(|| {
            corrupt(format!(
                "iceberg data file {} is missing its record count",
                read_file.path
            ))
        })?;
        if read_file.size < 0 {
            return Err(corrupt(format!(
                "iceberg data file {} has a negative size",
                read_file.path
            )));
        }
        let partition_data_json = self.partition_data_json(partition_spec_id, read_file)?;
        let deletes = IcebergSplitDeletes::Planned(read_file.deletes.clone());
        let ranges = if deletes.is_empty() && self.is_partition_only_read(partition_spec_id) {
            // Every projected column is an identity partition constant, so a
            // whole-file range can supply the exact record count.
            FileRangeCursor::whole()
        } else {
            FileRangeCursor::new(&file.split_offsets, read_file.size)
        };
        Ok(PlannedFileRanges {
            partition_spec_id,
            file_record_count,
            partition_data_json,
            ranges,
            deletes,
        })
    }

    /// Whether the projection is satisfied entirely by identity partition
    /// constants of this file's spec. A zero-column projection qualifies.
    fn is_partition_only_read(&self, partition_spec_id: i32) -> bool {
        let Some(projected) = self.projected_base_field_ids.as_ref() else {
            return false;
        };
        let Some(identity) = self
            .identity_partition_source_field_ids
            .get(&partition_spec_id)
        else {
            return false;
        };
        projected.is_subset(identity)
    }

    fn partition_data_json(
        &self,
        partition_spec_id: i32,
        read_file: &IcebergReadFile,
    ) -> Result<String, ConnectorError> {
        let partition_type = self
            .partition_types
            .get(&partition_spec_id)
            .ok_or_else(|| {
                corrupt(format!(
                    "iceberg data file {} references partition spec id {partition_spec_id} that the table handle does not carry",
                    read_file.path
                ))
            })?;
        encode_partition_data_json(partition_type, read_file)
    }
}

/// Reject a planned data file this read stack could never open.
///
/// It fails by the manifest's declared format and declared encryption
/// material, never by a path suffix, and it runs before any split of the file
/// is produced so an unreadable file never reaches a scheduler.
fn admit_readable_data_file(
    file: &IcebergPlannedDataFile,
    ordinary_table_query: bool,
) -> Result<(), ConnectorError> {
    match file.file_format {
        IcebergFileFormat::Parquet => {}
        IcebergFileFormat::Orc => {
            if !ordinary_table_query {
                return Err(unsupported(
                    "Iceberg ORC data files require an ordinary table query",
                ));
            }
            if file.read_file.size == 0 {
                return Err(corrupt("empty Iceberg ORC data file".to_owned()));
            }
        }
        IcebergFileFormat::Avro => {
            return Err(unsupported(
                "iceberg avro data files are not supported by the connector read stack",
            ));
        }
        IcebergFileFormat::Puffin => {
            return Err(corrupt(
                "an iceberg data file is never in the puffin delete-artifact format".to_string(),
            ));
        }
    }
    if !file.key_metadata.is_empty() {
        return Err(unsupported(
            "iceberg encrypted manifest key metadata is not supported by the connector read stack",
        ));
    }
    if file.decryption_data.is_some() {
        return Err(unsupported(
            "iceberg parquet modular encryption is not supported by the connector read stack",
        ));
    }
    Ok(())
}

/// Cut one data file into byte ranges that tile it exactly once.
///
/// The manifest's own `split_offsets` win when they are usable, because they
/// name writer boundaries. With no usable offsets, cut contiguous ranges.
/// Ordinary ORC scans extend the first selected interval back to zero.
#[derive(Debug)]
struct PlannedFileRanges {
    partition_spec_id: i32,
    file_record_count: i64,
    partition_data_json: String,
    ranges: FileRangeCursor,
    deletes: IcebergSplitDeletes,
}

#[derive(Debug)]
pub(crate) enum FileRangeCursor {
    Offset(usize),
    Bytes(i64),
    Whole,
    Finished,
}

impl FileRangeCursor {
    pub(crate) fn new(split_offsets: &[i64], file_size: i64) -> Self {
        if legal_split_offsets(split_offsets, file_size) {
            Self::Offset(0)
        } else if file_size == 0 {
            Self::Whole
        } else {
            Self::Bytes(0)
        }
    }

    pub(crate) const fn whole() -> Self {
        Self::Whole
    }

    pub(crate) const fn is_finished(&self) -> bool {
        matches!(self, Self::Finished)
    }

    pub(crate) fn next(
        &mut self,
        offsets: &[i64],
        file_size: i64,
        target_size: i64,
        merge_adjacent: bool,
    ) -> Option<(i64, i64)> {
        match *self {
            Self::Offset(index) => {
                let start = offsets[index];
                let mut next = index + 1;
                let mut end = offsets.get(next).copied().unwrap_or(file_size);
                if merge_adjacent {
                    while next < offsets.len() {
                        let following = offsets.get(next + 1).copied().unwrap_or(file_size);
                        if following - start > target_size {
                            break;
                        }
                        next += 1;
                        end = following;
                    }
                }
                *self = if next == offsets.len() {
                    Self::Finished
                } else {
                    Self::Offset(next)
                };
                Some((start, end - start))
            }
            Self::Bytes(start) => {
                let length = target_size.min(file_size - start);
                let end = start + length;
                *self = if end == file_size {
                    Self::Finished
                } else {
                    Self::Bytes(end)
                };
                Some((start, length))
            }
            Self::Whole => {
                *self = Self::Finished;
                Some((0, file_size))
            }
            Self::Finished => None,
        }
    }
}

/// Encode a data file's frozen partition values against its spec's type.
fn encode_partition_data_json(
    partition_type: &Type,
    read_file: &IcebergReadFile,
) -> Result<String, ConnectorError> {
    let values = read_file.partition_values.as_ref().ok_or_else(|| {
        corrupt(format!(
            "iceberg data file {} is missing its partition values",
            read_file.path
        ))
    })?;
    let expected = match partition_type {
        Type::Struct(struct_type) => struct_type.fields().len(),
        Type::Primitive(_) | Type::Variant(_) | Type::List(_) | Type::Map(_) => {
            return Err(corrupt(
                "iceberg partition type must be a struct".to_string(),
            ));
        }
    };
    // The Iceberg JSON encoder zips values against fields, so a mismatched
    // arity would silently drop partition values instead of failing.
    if values.iter().len() != expected {
        return Err(corrupt(format!(
            "iceberg data file {} carries {} partition values for a spec with {expected} fields",
            read_file.path,
            values.iter().len()
        )));
    }
    Ok(read_file
        .logical_delete_set()
        .data()
        .partition()
        .to_json_string())
}

impl Unopened {
    /// The partition values the filter allows, once per spec of the snapshot.
    fn project(
        self,
        filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
        schema: &Arc<Schema>,
    ) -> Result<Option<PartitionProjections>, ConnectorError> {
        let predicate = physical_domains(filter.current_predicate(), schema)?;
        let Some(domain) = self.handle.read_domain().filter(|_| !predicate.is_all()) else {
            return Ok(None);
        };
        let mut projections = PartitionProjections::new(
            Arc::clone(schema),
            self.handle.table_format(),
            Arc::new(predicate.into_owned()),
            ScanBacking::new(self.context.as_ref()),
        );
        for spec_id in self.handle.partition_spec_jsons().keys() {
            projections.for_files(*spec_id, || {
                self.handle.resolve_partition_spec(domain, *spec_id)
            })?;
        }
        Ok(Some(projections))
    }
}

impl IcebergSplitEnumerator {
    pub fn try_new(
        table_handle: &IcebergTableHandle,
        files: Vec<IcebergPlannedDataFile>,
        options: IcebergSplitEnumeratorOptions,
        disk_enabled: bool,
    ) -> Result<Self, ConnectorError> {
        let schema = Arc::new(table_handle.parse_table_schema()?);
        let cutter = SplitCutter::try_new(table_handle, schema, options, disk_enabled)?;
        // Recording this here keeps `next_batch` from walking a file list that
        // cannot contribute.
        let exhausted = table_handle.reads_nothing()?;
        if !exhausted {
            let domain = table_handle
                .read_domain()
                .ok_or_else(|| corrupt("snapshot handle has no read domain"))?;
            for file in &files {
                if file.read_file.read_domain() != domain {
                    return Err(corrupt(
                        "planned Iceberg file belongs to another read observation",
                    ));
                }
            }
        }
        Ok(Self {
            files: files.into_iter(),
            cutter,
            unopened: Some(Unopened {
                handle: table_handle.clone(),
                context: None,
            }),
            closed: false,
            exhausted,
            finish_expanded_file: table_handle.is_mv_refresh_input(),
        })
    }

    pub(crate) fn for_prepared_source(
        table_handle: &IcebergTableHandle,
        files: Vec<IcebergPlannedDataFile>,
        options: IcebergSplitEnumeratorOptions,
        disk_enabled: bool,
    ) -> Result<Self, ConnectorError> {
        let mut source = Self::try_new(table_handle, files, options, disk_enabled)?;
        source.finish_expanded_file = true;
        Ok(source)
    }

    /// Charge the metadata this source keeps to the request that opened it.
    pub(crate) fn charged_to(mut self, context: Option<&ConnectorRequestContext>) -> Self {
        if let Some(unopened) = &mut self.unopened {
            unopened.context = context
                .filter(|context| context.io_admission().is_some())
                .map(|context| Arc::new(context.clone()));
        }
        self
    }

    fn delivered_every_file(&self) -> bool {
        self.cutter.is_idle() && self.files.len() == 0
    }
}

impl ConnectorSplitEnumerator for IcebergSplitEnumerator {
    type Split = IcebergSplit;
    type Column = IcebergColumnHandle;

    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.cutter.profile()
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<Self::Column>,
    ) -> Result<ConnectorSplitBatch<Self::Split>, ConnectorError> {
        if max_size == 0 {
            return Err(invalid("connector split batch size must be positive"));
        }
        if self.closed || self.exhausted {
            return Ok(ConnectorSplitBatch::finished());
        }
        if dynamic_filter.current_predicate().is_none() {
            self.files = Vec::new().into_iter();
            // Refresh can prune unopened files but must deliver all ranges
            // of a file whose first range was already assigned.
            if !self.finish_expanded_file {
                self.cutter.abandon();
            }
        }
        if let Some(unopened) = self.unopened.take()
            && self.files.len() != 0
        {
            let filter = unopened.project(dynamic_filter, &self.cutter.schema)?;
            self.cutter.keep_first_filter(filter);
        }
        let files = &mut self.files;
        let produced = self.cutter.cut(max_size, dynamic_filter, || files.next())?;
        Ok(ConnectorSplitBatch::new(
            produced,
            self.delivered_every_file(),
        ))
    }

    fn is_finished(&self) -> bool {
        self.closed || self.exhausted || self.delivered_every_file()
    }

    /// Idempotent. A batch already returned by value cannot be retracted, so a
    /// caller that raced this close still owns the splits it was handed.
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closed = true;
        self.cutter.abandon();
        self.files = Vec::new().into_iter();
        Ok(())
    }
}

pub(crate) fn resolve_target_split_size(
    table_target_size: Option<&str>,
    options: &IcebergSplitEnumeratorOptions,
) -> Result<u64, ConnectorError> {
    if let Some(session_max_split_size) = options.session_max_split_size {
        return Ok(session_max_split_size);
    }
    match table_target_size {
        Some(value) => value.parse::<u64>().map_err(|_| {
            invalid(format!(
                "iceberg table property {READ_SPLIT_TARGET_SIZE_PROPERTY} is not a byte count"
            ))
        }),
        None => Ok(DEFAULT_TARGET_SPLIT_SIZE_BYTES),
    }
}

/// Whether a manifest's `split_offsets` can be used as range boundaries.
///
/// Offsets must be strictly increasing and land inside the file; anything else
/// would produce an empty or out-of-file range, so the target-size cut is used
/// instead. The first offset is deliberately not required to be zero: a
/// Parquet file's first row group starts after its magic header.
fn legal_split_offsets(split_offsets: &[i64], file_size: i64) -> bool {
    let Some(first) = split_offsets.first() else {
        return false;
    };
    if *first < 0 {
        return false;
    }
    if split_offsets.windows(2).any(|pair| pair[0] >= pair[1]) {
        return false;
    }
    split_offsets.last().is_some_and(|last| *last < file_size)
}

// ---------------------------------------------------------------------------
// Change-window enumeration
// ---------------------------------------------------------------------------

/// The two endpoints of one change window, each already reduced to the data
/// files it makes visible together with their frozen delete closures.
pub struct IcebergChangeWindowEndpoints<'a> {
    /// Files visible at the exclusive lower endpoint.
    pub from_visible: &'a [IcebergPlannedDataFile],
    /// Files visible at the inclusive upper endpoint.
    pub to_visible: &'a [IcebergPlannedDataFile],
}

/// Keep only the endpoint interpretation and the fields needed to cut a file.
/// In particular the manifest's per-column statistics are not cursor state.
#[derive(Debug)]
pub(crate) struct WindowFile {
    path: String,
    size: i64,
    records: i64,
    format: IcebergFileFormat,
    offsets: Vec<i64>,
    spec: i32,
    partition: String,
    sequence: Option<i64>,
    added_snapshot_id: Option<i64>,
    first_row: Option<i64>,
    deletes: LoadView,
    change: WindowChange,
}

#[derive(Debug)]
enum WindowChange {
    Added,
    Removed,
    Visibility(LoadView),
}

impl WindowFile {
    pub(crate) fn project(
        change: FileChange<'_, IcebergPlannedDataFile>,
        partition_types: &BTreeMap<i32, Type>,
    ) -> Result<Self, ConnectorError> {
        let (file, change) = match change {
            FileChange::Added(file) => (file, WindowChange::Added),
            FileChange::Removed(file) => (file, WindowChange::Removed),
            FileChange::Visibility { from, to } => {
                (to, WindowChange::Visibility(from.read_file.deletes.clone()))
            }
        };
        admit_readable_data_file(file, false)?;
        let data = &file.read_file;
        let spec = data.partition_spec_id.ok_or_else(|| {
            corrupt(format!(
                "iceberg data file {} is missing its partition spec id",
                data.path
            ))
        })?;
        let partition_type = partition_types.get(&spec).ok_or_else(|| corrupt(format!(
            "iceberg data file {} references partition spec id {spec} that the change window does not carry", data.path
        )))?;
        let records = data.record_count.filter(|n| *n >= 0).ok_or_else(|| {
            corrupt(format!(
                "iceberg data file {} is missing its non-negative record count",
                data.path
            ))
        })?;
        if data.size < 0 {
            return Err(corrupt(format!(
                "iceberg data file {} has a negative size",
                data.path
            )));
        }
        Ok(Self {
            path: data.path.clone(),
            size: data.size,
            records,
            format: file.file_format,
            offsets: file.split_offsets.clone(),
            spec,
            partition: encode_partition_data_json(partition_type, data)?,
            sequence: data.data_sequence_number,
            added_snapshot_id: data.added_snapshot_id,
            first_row: data.first_row_id,
            deletes: data.deletes.clone(),
            change,
        })
    }

    fn delete_views_mut(&mut self) -> impl Iterator<Item = &mut LoadView> {
        std::iter::once(&mut self.deletes).chain(match &mut self.change {
            WindowChange::Visibility(from) => Some(from),
            WindowChange::Added | WindowChange::Removed => None,
        })
    }

    fn split(
        &self,
        start: i64,
        length: i64,
        disk_enabled: bool,
        weights: IcebergSplitWeightParameters,
    ) -> Result<IcebergChangeSplit, ConnectorError> {
        let deletes = IcebergSplitDeletes::Planned(self.deletes.clone());
        let split_weight = iceberg_split_weight(length, &deletes, weights)?;
        let split = IcebergSplit::try_new(IcebergSplitParams {
            path: self.path.clone(),
            start,
            length,
            file_size: self.size,
            file_record_count: self.records,
            file_format: self.format,
            partition_spec_id: self.spec,
            partition_data_json: self.partition.clone(),
            deletes,
            file_statistics_domain: TupleDomain::all(),
            data_sequence_number: self.sequence,
            added_snapshot_id: self.added_snapshot_id,
            file_first_row_id: self.first_row,
            decryption_data: None,
            split_weight,
            affinity_key: range_affinity_key(disk_enabled, &self.path, start, length),
        })?;
        Ok(match &self.change {
            WindowChange::Added => {
                IcebergChangeSplit::AddedRows(IcebergAddedRows::try_new(split, Vec::new())?)
            }
            WindowChange::Removed => {
                IcebergChangeSplit::DeletedDataFileRows(IcebergDeletedDataFileRows::try_new(split)?)
            }
            WindowChange::Visibility(from) => IcebergChangeSplit::VisibilityDifference(
                IcebergVisibilityDifferenceRows::from_endpoints(
                    split,
                    IcebergSplitDeletes::Planned(from.clone()),
                ),
            ),
        })
    }
}

/// Pair endpoint files before cutting any ranges. A file written and removed
/// between the endpoints contributes nothing.
pub fn plan_change_window_splits(
    handle: &IcebergChangeWindowHandle,
    endpoints: IcebergChangeWindowEndpoints<'_>,
    partition_types: &BTreeMap<i32, Type>,
    options: IcebergSplitEnumeratorOptions,
    disk_enabled: bool,
    context: Option<&ConnectorRequestContext>,
) -> Result<IcebergChangeWindowSplitEnumerator, ConnectorError> {
    let check = || context.map_or(Ok(()), ConnectorOperationControl::check_active);
    for (files, expected) in [
        (endpoints.from_visible, handle.from_read_domain()),
        (endpoints.to_visible, handle.to_read_domain()),
    ] {
        for file in files {
            check()?;
            if file.read_file.read_domain() != expected {
                return Err(invalid(
                    "iceberg endpoint file belongs to another pinned read domain",
                ));
            }
        }
    }
    let mut files = Vec::new();
    compare_window_files(
        endpoints.from_visible,
        endpoints.to_visible,
        |f| &f.read_file,
        check,
        |change| {
            files.push(WindowFile::project(change, partition_types)?);
            Ok(())
        },
    )?;
    // Explicit windows never reopen against another table observation, so
    // only the cursor and its output splits retain metadata after comparison.
    let window = WindowFiles::freeze(files, [&[], &[]], context)?;
    IcebergChangeWindowSplitEnumerator::open(window, options, disk_enabled)
}

/// The charge travels with the last cursor or prepared receipt, independently
/// of the original metadata work and of all subsequent execution attempts.
pub(crate) struct WindowFiles {
    files: Vec<WindowFile>,
    pub(crate) specs: [Box<[i32]>; 2],
    _backing: Option<Box<dyn novarocks_connector_api::connector::ConnectorMetadataBacking>>,
}

impl std::fmt::Debug for WindowFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WindowFiles")
            .field("count", &self.files.len())
            .finish()
    }
}

impl WindowFiles {
    pub(crate) fn freeze(
        mut files: Vec<WindowFile>,
        specs: [&[i32]; 2],
        context: Option<&ConnectorRequestContext>,
    ) -> Result<Arc<Self>, ConnectorError> {
        // Only now are all surviving suffixes known, including both views
        // of a visibility difference. Replace the original views as a group.
        let check = || context.map_or(Ok(()), ConnectorOperationControl::check_active);
        let delete_bytes = project_window_deletes(
            files.iter_mut().flat_map(WindowFile::delete_views_mut),
            check,
        )?;
        let reserve = |bytes: usize| match context {
            Some(context) => context.reserve_metadata_backing(bytes as u64),
            None => Ok(None),
        };
        let retention: Option<
            Arc<dyn novarocks_connector_api::connector::ConnectorMetadataBacking>,
        > = if delete_bytes > 0 {
            reserve(delete_bytes)?.map(Arc::from)
        } else {
            None
        };
        let mut bytes = size_of::<Self>()
            + files.capacity() * size_of::<WindowFile>()
            + specs
                .iter()
                .map(|ids| std::mem::size_of_val(*ids))
                .sum::<usize>();
        for file in &mut files {
            check()?;
            if let Some(retention) = &retention {
                for view in file.delete_views_mut() {
                    view.retain_window_storage(retention.clone());
                }
            }
            bytes += file.path.capacity()
                + file.partition.capacity()
                + file.offsets.capacity() * size_of::<i64>();
        }
        let backing = reserve(bytes)?;
        Ok(Arc::new(Self {
            files,
            specs: specs.map(Box::from),
            _backing: backing,
        }))
    }

    #[cfg(test)]
    pub(crate) fn paths(&self) -> Vec<&str> {
        self.files.iter().map(|file| file.path.as_str()).collect()
    }
}

#[derive(Debug)]
struct WindowCursor {
    window: Arc<WindowFiles>,
    next: usize,
    current: Option<FileRangeCursor>,
    disk_enabled: bool,
    weights: IcebergSplitWeightParameters,
    merge_adjacent: bool,
}

/// Each open owns its progress, even when two consumers share the same files.
#[derive(Debug)]
pub struct IcebergChangeWindowSplitEnumerator {
    cursor: Option<WindowCursor>,
}

impl IcebergChangeWindowSplitEnumerator {
    pub(crate) fn empty() -> Self {
        Self { cursor: None }
    }

    pub(crate) fn open(
        files: Arc<WindowFiles>,
        options: IcebergSplitEnumeratorOptions,
        disk_enabled: bool,
    ) -> Result<Self, ConnectorError> {
        let weights = IcebergSplitWeightParameters::try_new(
            options
                .session_max_split_size
                .unwrap_or(DEFAULT_TARGET_SPLIT_SIZE_BYTES),
            options.minimum_assigned_split_weight,
        )?;
        Ok(Self {
            cursor: (!files.files.is_empty()).then_some(WindowCursor {
                window: files,
                next: 0,
                current: None,
                disk_enabled,
                weights,
                merge_adjacent: options.merge_adjacent_split_offsets,
            }),
        })
    }
}

impl ConnectorSplitEnumerator for IcebergChangeWindowSplitEnumerator {
    type Split = IcebergChangeSplit;
    type Column = IcebergColumnHandle;

    fn next_batch(
        &mut self,
        max_size: usize,
        _dynamic_filter: &DynamicFilterSnapshot<Self::Column>,
    ) -> Result<ConnectorSplitBatch<Self::Split>, ConnectorError> {
        if max_size == 0 {
            return Err(invalid("connector split batch size must be positive"));
        }
        let Some(cursor) = &mut self.cursor else {
            return Ok(ConnectorSplitBatch::finished());
        };
        // A runtime predicate cannot remove work from the frozen difference.
        let mut produced = Vec::new();
        let target = i64::try_from(cursor.weights.target_split_size).unwrap_or(i64::MAX);
        while produced.len() < max_size {
            let file = &cursor.window.files[cursor.next];
            let ranges = cursor
                .current
                .get_or_insert_with(|| FileRangeCursor::new(&file.offsets, file.size));
            let (start, length) = ranges
                .next(&file.offsets, file.size, target, cursor.merge_adjacent)
                .expect("finished ranges advance the file in the same iteration");
            produced.push(file.split(start, length, cursor.disk_enabled, cursor.weights)?);
            if ranges.is_finished() {
                cursor.current = None;
                cursor.next += 1;
                if cursor.next == cursor.window.files.len() {
                    self.cursor = None;
                    break;
                }
            }
        }
        Ok(ConnectorSplitBatch::new(produced, self.cursor.is_none()))
    }

    fn is_finished(&self) -> bool {
        self.cursor.is_none()
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.cursor = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
