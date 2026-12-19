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

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use novarocks_connector_api::connector::read_stack::{
    ConnectorSplitBatch, ConnectorSplitEnumerator, DynamicFilterSnapshot, SplitSourceProfile,
};
use novarocks_connector_types::ConnectorError;
use novarocks_connector_types::TupleDomain;
use novarocks_rpc_codec::connector_read::MAX_SPLITS_PER_ASSIGNMENT;

use sha2::{Digest, Sha256};

use crate::iceberg::spec::Type;
use crate::read_model::IcebergReadFile;
#[cfg(test)]
use crate::read_model::{IcebergReadDeleteFile, IcebergReadDeleteFormat, IcebergReadDeleteKind};

use super::change_window::{
    ChangeVariant, IcebergAddedRows, IcebergChangeSplit, IcebergChangeWindowHandle,
    IcebergChangeWindowPlan, IcebergDeletedDataFileRows, IcebergVisibilityDifferenceRows,
};
use super::column_handle::{IcebergColumnHandle, corrupt, invalid, unsupported};
use super::split::{
    DEFAULT_MINIMUM_ASSIGNED_SPLIT_WEIGHT, IcebergFileFormat, IcebergSplit, IcebergSplitDeletes,
    IcebergSplitParams, IcebergSplitWeightParameters, ParquetFileDecryptionData,
    iceberg_split_weight,
};
use super::table_handle::{IcebergTableHandle, identity_partition_source_field_ids};

use novarocks_connector_api::connector::read_stack::{SplitPruningBasis, SplitPruningLedger};

/// Iceberg addresses a data file by its immutable path inside this pinned
/// snapshot. The receipt binds the resulting digest to that exact scan.
pub(crate) fn record_pruned_data_file(
    pruning: &mut SplitPruningLedger,
    basis: SplitPruningBasis,
    file: &IcebergReadFile,
) -> Result<(), ConnectorError> {
    record_pruned_path(pruning, basis, &file.path)
}

pub(crate) fn record_pruned_path(
    pruning: &mut SplitPruningLedger,
    basis: SplitPruningBasis,
    path: &str,
) -> Result<(), ConnectorError> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"Iceberg split pruning file identity v1");
    digest.update(path.as_bytes());
    pruning.record_file(basis, digest.finalize().into())
}

fn data_file_affinity_key(path: &str) -> String {
    format!("{:x}", Sha256::digest(path.as_bytes()))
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

/// A lazily advancing enumerator over one pinned snapshot's data files.
#[derive(Debug)]
pub struct IcebergSplitEnumerator {
    files: Vec<IcebergPlannedDataFile>,
    next_file: usize,
    pending: Option<PlannedFileRanges>,
    closed: bool,
    /// Set when planning already proved the scan reads nothing.
    exhausted: bool,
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
    pruning: SplitPruningLedger,
    enumeration_coverage: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FilePruningDecision {
    Keep,
    Static,
    Dynamic,
}

impl IcebergSplitEnumerator {
    pub fn try_new(
        table_handle: &IcebergTableHandle,
        files: Vec<IcebergPlannedDataFile>,
        options: IcebergSplitEnumeratorOptions,
    ) -> Result<Self, ConnectorError> {
        Self::with_pruning(
            table_handle,
            files,
            options,
            SplitPruningLedger::default(),
            false,
        )
    }

    pub(crate) fn with_pruning(
        table_handle: &IcebergTableHandle,
        files: Vec<IcebergPlannedDataFile>,
        options: IcebergSplitEnumeratorOptions,
        mut pruning: SplitPruningLedger,
        enumeration_coverage: bool,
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

        let effective_predicate = table_handle.effective_predicate()?;
        // Three planning outcomes read nothing at all. Recording them here
        // keeps `next_batch` from walking a file list that cannot contribute.
        let exhausted = table_handle.snapshot_id().is_none()
            || table_handle.limit() == Some(0)
            || effective_predicate.is_none();

        if effective_predicate.is_none() {
            for file in &files {
                record_pruned_data_file(
                    &mut pruning,
                    SplitPruningBasis::UnsatisfiablePredicate,
                    &file.read_file,
                )?;
            }
        }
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
            files,
            next_file: 0,
            pending: None,
            closed: false,
            exhausted,
            effective_predicate,
            projected_base_field_ids,
            identity_partition_source_field_ids: identity_partition_ids,
            partition_types,
            target_split_size: i64::try_from(target_split_size).unwrap_or(i64::MAX),
            merge_adjacent_split_offsets: options.merge_adjacent_split_offsets,
            weight_parameters,
            profile: SplitSourceProfile::default(),
            pruning,
            enumeration_coverage,
        })
    }

    /// Decide whether frozen file statistics exclude a file, and distinguish
    /// the dynamic-filter contribution from ordinary static pruning. This is
    /// called only before opening a file cursor, so no pending/returned split is
    /// ever retracted.
    fn file_pruning_decision(
        &self,
        file: &IcebergPlannedDataFile,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<FilePruningDecision, ConnectorError> {
        let effective = &self.effective_predicate;
        let statistics = &file.file_statistics_domain;
        if !effective.overlaps(statistics)? {
            return Ok(FilePruningDecision::Static);
        }
        // Empty demand was handled at batch entry. For the remaining columns
        // only a new restriction from this batch can remove a candidate.
        let Some(dynamic) = dynamic_filter.current_predicate().domains() else {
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

    fn open_file_ranges(&self, index: usize) -> Result<PlannedFileRanges, ConnectorError> {
        let file = &self.files[index];
        admit_readable_data_file(file)?;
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
            index,
            partition_spec_id,
            file_record_count,
            partition_data_json,
            ranges,
            deletes,
            affinity_key: data_file_affinity_key(&read_file.path),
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
fn admit_readable_data_file(file: &IcebergPlannedDataFile) -> Result<(), ConnectorError> {
    match file.file_format {
        IcebergFileFormat::Parquet => {}
        IcebergFileFormat::Orc => {
            return Err(unsupported(
                "iceberg orc data files are not supported by the connector read stack",
            ));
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
/// name the writer's row-group boundaries; otherwise the file is cut into
/// contiguous target-sized ranges. The first valid offset can follow the
/// file header. The resulting ranges tile the scan region from that offset,
/// or zero, to the file size.
#[derive(Debug)]
struct PlannedFileRanges {
    index: usize,
    partition_spec_id: i32,
    file_record_count: i64,
    partition_data_json: String,
    ranges: FileRangeCursor,
    deletes: IcebergSplitDeletes,
    affinity_key: String,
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

fn data_file_byte_ranges(
    split_offsets: &[i64],
    file_size: i64,
    target_split_size: i64,
    merge_adjacent_split_offsets: bool,
) -> Vec<(i64, i64)> {
    let mut cursor = FileRangeCursor::new(split_offsets, file_size);
    std::iter::from_fn(move || {
        cursor.next(
            split_offsets,
            file_size,
            target_split_size,
            merge_adjacent_split_offsets,
        )
    })
    .collect()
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

impl ConnectorSplitEnumerator for IcebergSplitEnumerator {
    type Split = IcebergSplit;
    type Column = IcebergColumnHandle;

    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.profile
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<Self::Column>,
    ) -> Result<ConnectorSplitBatch<Self::Split>, ConnectorError> {
        if max_size == 0 {
            return Err(invalid("connector split batch size must be positive"));
        }
        if self.closed {
            return Ok(ConnectorSplitBatch::closed());
        }
        if self.exhausted {
            return Ok(ConnectorSplitBatch::natural_end(
                Vec::new(),
                self.pruning.clone(),
            ));
        }
        if dynamic_filter.current_predicate().is_none() {
            let basis = if dynamic_filter.is_empty_content_demand() {
                SplitPruningBasis::EmptyDemand
            } else {
                SplitPruningBasis::DynamicFilter
            };
            for file in &self.files[self.next_file..] {
                record_pruned_data_file(&mut self.pruning, basis, &file.read_file)?;
            }
            self.next_file = self.files.len();
            // The strict ledger records complete files only. A file whose
            // earlier ranges were delivered must send its remaining ranges.
            if !self.enumeration_coverage && self.pending.is_some() {
                self.pruning.mark_unaccounted_split_remainder();
                self.pending = None;
            }
        }

        let max_size = max_size.min(MAX_SPLITS_PER_ASSIGNMENT);
        let mut produced = Vec::new();
        while produced.len() < max_size {
            if let Some(pending) = self.pending.as_mut() {
                let file = &self.files[pending.index];
                let read_file = &file.read_file;
                let (start, length) = pending
                    .ranges
                    .next(
                        &file.split_offsets,
                        read_file.size,
                        self.target_split_size,
                        self.merge_adjacent_split_offsets,
                    )
                    .expect("only files with remaining ranges are retained");
                produced.push(IcebergSplit::try_new(IcebergSplitParams {
                    read_domain: read_file.read_domain().clone(),
                    path: read_file.path.clone(),
                    start,
                    length,
                    file_size: read_file.size,
                    file_record_count: pending.file_record_count,
                    file_format: file.file_format,
                    partition_spec_id: pending.partition_spec_id,
                    partition_data_json: pending.partition_data_json.clone(),
                    deletes: pending.deletes.clone(),
                    file_statistics_domain: file.file_statistics_domain.clone(),
                    data_sequence_number: read_file.data_sequence_number,
                    file_first_row_id: read_file.first_row_id,
                    decryption_data: None,
                    split_weight: iceberg_split_weight(
                        length,
                        &pending.deletes,
                        self.weight_parameters,
                    )?,
                    affinity_key: Some(pending.affinity_key.clone()),
                })?);
                if pending.ranges.is_finished() {
                    self.pending = None;
                }
                continue;
            }
            let index = self.next_file;
            if index >= self.files.len() {
                break;
            }
            self.next_file += 1;
            self.profile.files_considered = self.profile.files_considered.saturating_add(1);
            let ranges = {
                let file = &self.files[index];
                match self.file_pruning_decision(file, dynamic_filter)? {
                    FilePruningDecision::Static => {
                        record_pruned_data_file(
                            &mut self.pruning,
                            SplitPruningBasis::StaticPredicate,
                            &file.read_file,
                        )?;
                        continue;
                    }
                    FilePruningDecision::Dynamic => {
                        record_pruned_data_file(
                            &mut self.pruning,
                            SplitPruningBasis::DynamicFilter,
                            &file.read_file,
                        )?;
                        self.profile.files_pruned = self.profile.files_pruned.saturating_add(1);
                        continue;
                    }
                    FilePruningDecision::Keep => {}
                }
                self.profile.files_expanded = self.profile.files_expanded.saturating_add(1);
                self.open_file_ranges(index)?
            };
            self.pending = Some(ranges);
        }

        let no_more_splits = self.pending.is_none() && self.next_file >= self.files.len();
        self.profile.splits_emitted = self
            .profile
            .splits_emitted
            .saturating_add(u64::try_from(produced.len()).unwrap_or(u64::MAX));
        Ok(if no_more_splits {
            ConnectorSplitBatch::natural_end(produced, self.pruning.clone())
        } else {
            ConnectorSplitBatch::new(produced, false)
        })
    }

    fn is_finished(&self) -> bool {
        self.closed
            || self.exhausted
            || (self.pending.is_none() && self.next_file >= self.files.len())
    }

    /// Idempotent. A batch already returned by value cannot be retracted, so a
    /// caller that raced this close still owns the splits it was handed.
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closed = true;
        self.pending = None;
        self.files.clear();
        self.next_file = 0;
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

/// Turn two endpoint file sets into one window's proven-disjoint split set.
///
/// This is a **set difference of the two endpoints**, never a replay of the
/// snapshots between them. The distinction is the whole contract: a data file
/// written and dropped again inside the window is visible at neither endpoint,
/// so it appears in neither index below and is reached by no branch. A replay
/// would find its add and its delete in the manifests and emit both, which
/// looks entirely plausible until a materialized view stops converging.
///
/// The same rule at row granularity is what the delete closures carry: a file
/// added inside the window keeps the *upper* endpoint's closure, so rows that
/// were written and then deleted inside the window are already invisible in
/// what the forward side reads.
pub fn plan_change_window_splits(
    handle: &IcebergChangeWindowHandle,
    endpoints: IcebergChangeWindowEndpoints<'_>,
    partition_types: &BTreeMap<i32, Type>,
    options: IcebergSplitEnumeratorOptions,
) -> Result<IcebergChangeWindowPlan, ConnectorError> {
    // A change window carries no table properties of its own, so the session is
    // the only thing that can change the cut. It changes how a file is divided,
    // never which rows the difference owns.
    let target_split_size = options
        .session_max_split_size
        .unwrap_or(DEFAULT_TARGET_SPLIT_SIZE_BYTES);
    let context = ChangeWindowContext {
        partition_types,
        target_split_size: i64::try_from(target_split_size).unwrap_or(i64::MAX),
        merge_adjacent_split_offsets: options.merge_adjacent_split_offsets,
        weight_parameters: IcebergSplitWeightParameters::try_new(
            target_split_size,
            options.minimum_assigned_split_weight,
        )?,
    };

    for (files, expected) in [
        (endpoints.from_visible, handle.from_read_domain()),
        (endpoints.to_visible, handle.to_read_domain()),
    ] {
        for file in files {
            if file.read_file.read_domain() != expected {
                return Err(invalid(
                    "iceberg endpoint file belongs to another pinned read domain",
                ));
            }
        }
    }

    let from_visible = index_visible_files(endpoints.from_visible)?;
    let to_visible = index_visible_files(endpoints.to_visible)?;

    let mut splits = Vec::new();
    for (path, to_file) in &to_visible {
        match from_visible.get(path) {
            None => context.push_added_rows(to_file, &mut splits)?,
            Some(from_file) => context.push_surviving_file(from_file, to_file, &mut splits)?,
        }
    }
    for (path, from_file) in &from_visible {
        if to_visible.contains_key(path) {
            continue;
        }
        context.push_deleted_data_file_rows(from_file, &mut splits)?;
    }

    IcebergChangeWindowPlan::try_plan(handle.clone(), splits)
}

/// One endpoint's visible files, keyed by data file path.
fn index_visible_files(
    files: &[IcebergPlannedDataFile],
) -> Result<BTreeMap<&str, &IcebergPlannedDataFile>, ConnectorError> {
    let mut indexed = BTreeMap::new();
    for file in files {
        if indexed.insert(file.read_file.path.as_str(), file).is_some() {
            // An endpoint lists one data file exactly once. Two entries would
            // make "visible here" ambiguous and could emit its rows twice.
            return Err(corrupt(format!(
                "iceberg snapshot lists data file {} more than once",
                file.read_file.path
            )));
        }
    }
    Ok(indexed)
}

/// The frozen facts every variant of one data file shares.
struct ChangeFileFacts {
    partition_spec_id: i32,
    partition_data_json: String,
    file_record_count: i64,
    /// Byte ranges that tile the file exactly once.
    ranges: Vec<(i64, i64)>,
}

/// Everything the endpoint difference needs beyond the two file sets.
struct ChangeWindowContext<'a> {
    partition_types: &'a BTreeMap<i32, Type>,
    target_split_size: i64,
    merge_adjacent_split_offsets: bool,
    weight_parameters: IcebergSplitWeightParameters,
}

impl ChangeWindowContext<'_> {
    fn push_added_rows(
        &self,
        file: &IcebergPlannedDataFile,
        splits: &mut Vec<IcebergChangeSplit>,
    ) -> Result<(), ConnectorError> {
        self.push_file_group(file, ChangeVariant::AddedRows, splits, |split| {
            IcebergAddedRows::try_new(split, Vec::new()).map(IcebergChangeSplit::AddedRows)
        })
    }

    fn push_deleted_data_file_rows(
        &self,
        file: &IcebergPlannedDataFile,
        splits: &mut Vec<IcebergChangeSplit>,
    ) -> Result<(), ConnectorError> {
        self.push_file_group(file, ChangeVariant::DeletedDataFileRows, splits, |split| {
            IcebergDeletedDataFileRows::try_new(split).map(IcebergChangeSplit::DeletedDataFileRows)
        })
    }

    fn push_surviving_file(
        &self,
        from_file: &IcebergPlannedDataFile,
        to_file: &IcebergPlannedDataFile,
        splits: &mut Vec<IcebergChangeSplit>,
    ) -> Result<(), ConnectorError> {
        let from = &from_file.read_file;
        let to = &to_file.read_file;
        // A path denotes immutable bytes and row identity. Metrics and manifest
        // provenance are observations, so neither belongs to this comparison.
        if !crate::change_planning::same_immutable_data_facts(from, to)
            || from_file.file_format != to_file.file_format
            || from_file.key_metadata != to_file.key_metadata
        {
            return Err(corrupt(format!(
                "iceberg data file {} describes different immutable facts at the change-window endpoints",
                to.path
            )));
        }
        if !crate::change_planning::delete_closure_changed(from, to) {
            return Ok(());
        }
        self.push_file_group(
            to_file,
            ChangeVariant::VisibilityDifference,
            splits,
            |split| {
                Ok(IcebergChangeSplit::VisibilityDifference(
                    IcebergVisibilityDifferenceRows::from_endpoints(
                        split,
                        IcebergSplitDeletes::Planned(from.deletes.clone()),
                    ),
                ))
            },
        )
    }

    fn push_file_group(
        &self,
        file: &IcebergPlannedDataFile,
        variant: ChangeVariant,
        splits: &mut Vec<IcebergChangeSplit>,
        mut wrap: impl FnMut(IcebergSplit) -> Result<IcebergChangeSplit, ConnectorError>,
    ) -> Result<(), ConnectorError> {
        let facts = self.file_facts(file)?;
        let start = splits.len();
        for split in self.data_splits(file, &facts)? {
            splits.push(wrap(split)?);
        }
        let emitted = &splits[start..];
        let read_file = &file.read_file;
        // Compare with the original range author, including the true scan
        // start, which cannot be inferred from the first emitted split.
        if emitted.len() != facts.ranges.len()
            || !emitted.iter().zip(&facts.ranges).all(|(split, range)| {
                split.variant() == variant
                    && split.data().path() == read_file.path.as_str()
                    && split.data().read_domain() == read_file.read_domain()
                    && (split.data().start(), split.data().length()) == *range
            })
        {
            return Err(corrupt(format!(
                "iceberg change-window splits do not cover the expected range of {}",
                read_file.path
            )));
        }
        Ok(())
    }

    fn file_facts(&self, file: &IcebergPlannedDataFile) -> Result<ChangeFileFacts, ConnectorError> {
        admit_readable_data_file(file)?;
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
        let partition_type = self.partition_types.get(&partition_spec_id).ok_or_else(|| {
            corrupt(format!(
                "iceberg data file {} references partition spec id {partition_spec_id} that the change window does not carry",
                read_file.path
            ))
        })?;
        Ok(ChangeFileFacts {
            partition_spec_id,
            partition_data_json: encode_partition_data_json(partition_type, read_file)?,
            file_record_count,
            ranges: data_file_byte_ranges(
                &file.split_offsets,
                read_file.size,
                self.target_split_size,
                self.merge_adjacent_split_offsets,
            ),
        })
    }

    fn data_splits(
        &self,
        file: &IcebergPlannedDataFile,
        facts: &ChangeFileFacts,
    ) -> Result<Vec<IcebergSplit>, ConnectorError> {
        let read_file = &file.read_file;
        let deletes = IcebergSplitDeletes::Planned(read_file.deletes.clone());
        let mut splits = Vec::with_capacity(facts.ranges.len());
        let affinity_key = data_file_affinity_key(&read_file.path);
        for (start, length) in &facts.ranges {
            splits.push(IcebergSplit::try_new(IcebergSplitParams {
                read_domain: read_file.read_domain().clone(),
                path: read_file.path.clone(),
                start: *start,
                length: *length,
                file_size: read_file.size,
                file_record_count: facts.file_record_count,
                file_format: file.file_format,
                partition_spec_id: facts.partition_spec_id,
                partition_data_json: facts.partition_data_json.clone(),
                deletes: deletes.clone(),
                file_statistics_domain: file.file_statistics_domain.clone(),
                data_sequence_number: read_file.data_sequence_number,
                file_first_row_id: read_file.first_row_id,
                decryption_data: None,
                split_weight: iceberg_split_weight(*length, &deletes, self.weight_parameters)?,
                affinity_key: Some(affinity_key.clone()),
            })?);
        }
        Ok(splits)
    }
}

/// A bounded enumerator over one change window's proven-disjoint split set.
#[derive(Debug)]
pub struct IcebergChangeWindowSplitEnumerator {
    pending: VecDeque<IcebergChangeSplit>,
    closed: bool,
}

impl IcebergChangeWindowSplitEnumerator {
    /// Only an admitted plan can build one.
    ///
    /// Disjointness is a property of the whole split set rather than of any one
    /// split, so a loose `Vec` must not be a constructor argument: it would let
    /// an unproven set be enumerated as if it had been checked.
    pub fn new(plan: IcebergChangeWindowPlan) -> Self {
        Self {
            pending: VecDeque::from(plan.into_splits()),
            closed: false,
        }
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
        if self.closed {
            return Ok(ConnectorSplitBatch::closed());
        }
        // A change window owns every split of the frozen difference. The
        // relationship consuming it may prove a zero contribution separately.
        let max_size = max_size.min(MAX_SPLITS_PER_ASSIGNMENT);
        let mut produced = Vec::with_capacity(max_size.min(self.pending.len()));
        while produced.len() < max_size {
            let Some(split) = self.pending.pop_front() else {
                break;
            };
            produced.push(split);
        }
        Ok(ConnectorSplitBatch::new(produced, self.pending.is_empty()))
    }

    fn is_finished(&self) -> bool {
        self.closed || self.pending.is_empty()
    }

    /// Idempotent, exactly like the data enumerator: a batch already returned
    /// by value cannot be retracted.
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closed = true;
        self.pending.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
