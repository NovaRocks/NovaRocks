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

//! One connector-owned manifest observation and compact delete closures.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::{
    ReferencedSpecInventory, SnapshotIoGate,
};
use crate::delete_semantics::{
    ConstructionFailure, DeleteCandidateIndex, DeleteContentAddress, DeleteKind, DeleteObservation,
    DeleteReadFacts, EntrySequence, EqualityFieldGroup, FieldMetrics, FileMetrics, LoadView,
    POSITION_FILE_PATH_FIELD_ID, PinnedEndpointFacts, RawDeleteEntry, RawDeleteFile, ReadDomain,
    ReadObservationId, StatisticsPolicy, TypedPartition,
};
#[cfg(test)]
use crate::iceberg::spec::Literal;
use crate::iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, ManifestFile,
    ManifestList, NestedField, PrimitiveType, Schema, Snapshot, SnapshotRef, Struct, StructType,
    TableMetadata, Type,
};
use crate::iceberg::table::Table;
use crate::manifest::binding::BoundEntry;
#[cfg(test)]
use crate::manifest::partition_types::legal_partition_type_join;
pub(crate) use crate::manifest::partition_types::{
    PartitionSourceTypeFailure, partition_source_types, partition_source_types_checked,
    resolved_partition_primitive, resolved_partition_values,
};
use crate::manifest::scan_pruning::PartitionProjections;
use crate::read_model::{
    IcebergDataFileMetadata, IcebergReadFile, IcebergReadSnapshot, iceberg_partition_key,
};
use crate::scan_model::IcebergColumnStats;
use novarocks_connector_api::connector::{
    ConnectorMetadataBacking, ConnectorOperationControl, ConnectorOwnedMetadata,
    ConnectorPayloadRetentionGuard, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::num::NonZeroU64;

// Small metadata-only pruning work is bounded independently of the full suffix.
const MAX_STATS_DELETE_MEMBERS: usize = 256;
const MAX_STATS_FIELD_COMPARISONS: usize = 1024;
use sha2::{Digest, Sha256};
pub(crate) mod change_window;
mod manifest_decode;
pub(crate) mod manifest_jobs;
pub(crate) mod manifest_scan;
#[cfg(test)]
pub(crate) mod manifest_scan_pruning_tests;
mod nested_size;
pub(crate) mod owned_backing;
pub(crate) mod rewrite_entries;
pub(crate) mod scoped_capture;
use manifest_jobs::{
    EncodedManifest, MIN_PARALLEL_MANIFESTS, ManifestJobs, ManifestRecords, ObservationInputs,
    ObservedData,
};
use nested_size::{NestedAverageSizeField, manifest_nested_size, nested_average_size_fields};
use scoped_capture::{CaptureScope, ReadFailure, active as check_scoped_active};

/// Mint exactly once at the connector's pinned handle boundary. Standalone
/// snapshot callers intentionally create an independent observation.
pub(crate) fn mint_read_domain(
    metadata: &TableMetadata,
    snapshot_id: i64,
    schema: &Schema,
) -> Result<Arc<ReadDomain>, String> {
    let specs = metadata
        .partition_specs_iter()
        .map(|s| s.as_ref().clone())
        .collect::<Vec<_>>();
    let partition_types = frozen_partition_types(metadata, schema)?;
    let endpoint = PinnedEndpointFacts::try_new_with_partition_types(
        metadata.uuid(),
        metadata_identity(metadata)?,
        snapshot_id,
        schema,
        &specs,
        &partition_types,
    )
    .map_err(|e| e.to_string())?;
    let observation =
        ReadObservationId::try_new(*uuid::Uuid::now_v7().as_bytes()).map_err(|e| e.to_string())?;
    Ok(Arc::new(ReadDomain::new(observation, endpoint)))
}

/// Resolve storage partition types once from the pinned field-ID history.
/// A missing projected source does not erase its historical storage facts.
pub(crate) fn frozen_partition_types(
    metadata: &TableMetadata,
    query: &Schema,
) -> Result<BTreeMap<i32, StructType>, String> {
    resolve_partition_types(metadata, query, false)
}

/// A mutation's signed file metadata is independent of the source query's
/// schema projection, including a historical branch's narrower field type.
pub(crate) fn historical_mutation_partition_types(
    metadata: &TableMetadata,
    query: &Schema,
) -> Result<BTreeMap<i32, StructType>, String> {
    resolve_partition_types(metadata, query, true)
}

fn resolve_partition_types(
    metadata: &TableMetadata,
    query: &Schema,
    prefer_historical: bool,
) -> Result<BTreeMap<i32, StructType>, String> {
    let mut sources = BTreeMap::<i32, (PrimitiveType, PrimitiveType)>::new();
    for spec in metadata.partition_specs_iter() {
        for field in spec.fields() {
            if sources.contains_key(&field.source_id) {
                continue;
            }
            let types = partition_source_types(metadata, query, field.source_id)?;
            sources.insert(field.source_id, types);
        }
    }
    metadata
        .partition_specs_iter()
        .map(|spec| {
            let fields = spec
                .fields()
                .iter()
                .map(|field| {
                    let (query_source, storage_proof) = &sources[&field.source_id];
                    let preferred = if prefer_historical {
                        storage_proof
                    } else {
                        query_source
                    };
                    // The query may predate a transform introduced by a later
                    // spec (for example hour after Date -> Timestamp). Prove
                    // that spec's storage type from the retained legal chain;
                    // do not force its unrelated query projection to change.
                    let ty = match field
                        .transform
                        .result_type(&Type::Primitive(preferred.clone()))
                    {
                        Ok(ty) => ty,
                        Err(_) => field
                            .transform
                            .result_type(&Type::Primitive(storage_proof.clone()))
                            .map_err(|e| e.to_string())?,
                    };
                    Ok(Arc::new(NestedField::optional(
                        field.field_id,
                        field.name.clone(),
                        ty,
                    )))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok((spec.spec_id(), StructType::new(fields)))
        })
        .collect()
}

pub(crate) fn metadata_identity(metadata: &TableMetadata) -> Result<String, String> {
    // This is a canonical fact identity, not the raw metadata object's digest.
    // SDK map/set iteration cannot change a pinned relation's identity.
    let digest = metadata_identity_digest(metadata)?;
    Ok(format!(
        "sha256:{:x}",
        sha2::digest::Output::<Sha256>::from(digest)
    ))
}

pub(crate) fn metadata_identity_digest(metadata: &TableMetadata) -> Result<[u8; 32], String> {
    let bytes =
        crate::delete_semantics::canonical_metadata_json(metadata).map_err(|e| e.to_string())?;
    Ok(Sha256::digest(bytes).into())
}

pub async fn build_read_snapshot_at(
    table: &Table,
    snapshot_id: i64,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    build_read_snapshot_at_from(table, snapshot_id, ObservationSource::Control(None)).await
}

pub(crate) async fn build_read_snapshot_at_from(
    table: &Table,
    snapshot_id: i64,
    source: ObservationSource<'_>,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    let domain = read_domain_at(table, snapshot_id)?;
    build_read_snapshot_in_domain(table, domain, source).await
}

pub(crate) async fn build_statistics_read_snapshot_at(
    table: &Table,
    snapshot_id: i64,
    source: ObservationSource<'_>,
    average_size_columns: &[&str],
) -> Result<IcebergReadSnapshot, ConnectorError> {
    let domain = read_domain_at(table, snapshot_id)?;
    build_read_snapshot_with_purpose(
        table,
        domain,
        source,
        None,
        ReadPurpose::ManifestStatistics(average_size_columns),
    )
    .await
}

fn read_domain_at(table: &Table, snapshot_id: i64) -> Result<Arc<ReadDomain>, ConnectorError> {
    let metadata = table.metadata();
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| read_snapshot_error(format!("snapshot {snapshot_id} not found")))?;
    let schema = snapshot
        .schema(metadata)
        .map_err(|e| read_snapshot_error(format!("resolve snapshot schema: {e}")))?;
    mint_read_domain(metadata, snapshot_id, &schema).map_err(read_snapshot_error)
}

/// Validate all live delete content before an MV target's predicate,
/// partition selection or dynamic feedback can narrow the scan.
pub(crate) async fn validate_mv_content_target_snapshot(
    table: &Table,
    snapshot_id: i64,
    source: ObservationSource<'_>,
) -> Result<(), ConnectorError> {
    let metadata = table.metadata();
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| read_snapshot_error("Frozen MV content target snapshot is absent"))?;
    let schema = snapshot.schema(metadata).map_err(|error| {
        read_snapshot_error(format!("Resolve MV content target schema: {error}"))
    })?;
    let domain = mint_read_domain(metadata, snapshot_id, &schema).map_err(read_snapshot_error)?;
    observe_read_files_original::<DataFile>(
        table,
        domain,
        source.control(),
        None,
        source.reads(),
        None,
        None,
        ReadPurpose::MvContentTarget,
    )
    .await
    .map_err(ReadFailure::into_connector)?;
    Ok(())
}

/// The selected snapshot's authorized list, retained for the coordinator's
/// exact read only. The worker receives the predicate, never this inventory.
pub(crate) struct PreparedReadManifestList {
    table_uuid: uuid::Uuid,
    metadata_identity: String,
    snapshot_id: i64,
    entries: ManifestList,
    spec_ids: Vec<i32>,
    data_spec_ids: Vec<i32>,
    owned_bytes: u64,
    _retention: Option<ConnectorPayloadRetentionGuard>,
    _backing: Option<ConnectorOwnedMetadata>,
    _admitted_backing: Option<Box<dyn ConnectorMetadataBacking>>,
}

impl PartialEq for PreparedReadManifestList {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for PreparedReadManifestList {}

impl std::fmt::Debug for PreparedReadManifestList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedReadManifestList")
            .field("snapshot_id", &self.snapshot_id)
            .field("spec_ids", &self.spec_ids)
            .finish_non_exhaustive()
    }
}

impl PreparedReadManifestList {
    pub(crate) async fn prepare(
        table: &Table,
        snapshot_id: i64,
        context: Option<&ConnectorRequestContext>,
    ) -> Result<Arc<Self>, ConnectorError> {
        Self::prepare_original(table, snapshot_id, context, false).await
    }

    pub(crate) async fn prepare_original(
        table: &Table,
        snapshot_id: i64,
        context: Option<&ConnectorRequestContext>,
        admit_scan_backing: bool,
    ) -> Result<Arc<Self>, ConnectorError> {
        use crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure;
        let active = || context.map_or(Ok(()), ConnectorRequestContext::check_active);
        active()?;
        let metadata = table.metadata();
        let snapshot = metadata.snapshot_by_id(snapshot_id).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg prepared snapshot is absent",
            )
        })?;
        let input = table
            .file_io()
            .new_input(snapshot.manifest_list())
            .map_err(raw_read_failure)?;
        let governed = context.filter(|context| context.io_admission().is_some());
        let actual_context = governed.filter(|_| admit_scan_backing);
        let mut raw_backing = governed
            .filter(|_| actual_context.is_none())
            .map(ConnectorRequestContext::track_owned_metadata)
            .transpose()?
            .flatten();
        let mut input_backing = None;
        let observed_size = if let Some(context) = governed {
            if let Some(context) = actual_context {
                context.prepare_metadata_backing().await?;
            }
            let size = input.metadata().await.map_err(raw_read_failure)?.size;
            if let Some(context) = actual_context {
                input_backing = context.reserve_metadata_backing(size)?;
            }
            if let Some(size) = NonZeroU64::new(size) {
                if let Some(backing) = &mut raw_backing {
                    backing.reserve(size).await?;
                } else if actual_context.is_none() {
                    context.reserve_owned_metadata(size).await?;
                }
            }
            Some(size)
        } else {
            None
        };
        active()?;
        let bytes = input.read().await.map_err(raw_read_failure)?;
        active()?;
        if observed_size.is_some_and(|size| bytes.len() as u64 != size) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Immutable Iceberg manifest list size changed during read",
            ));
        }
        let list =
            crate::manifest::decode_manifest_list(&bytes, metadata).map_err(raw_read_failure)?;
        drop(bytes);
        drop(input_backing);
        drop(raw_backing);
        active()?;
        let slots = metadata
            .partition_specs_iter()
            .len()
            .min(list.entries().len())
            .max(1);
        let allocation_error = || {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Iceberg prepared manifest-list backing overflow",
            )
        };
        let metadata_identity = metadata_identity(metadata).map_err(read_snapshot_error)?;
        let mut list_backing = governed
            .filter(|_| actual_context.is_none())
            .map(ConnectorRequestContext::track_owned_metadata)
            .transpose()?
            .flatten();
        let mut admitted_backing = None;
        let (retention, owned_bytes) = if let Some(context) = governed {
            let owned = if actual_context.is_some() {
                owned_backing::manifest_list_bytes(list.entries())
                    .map_err(|_| allocation_error())?
            } else {
                crate::manifest::target_query::descriptor_bytes(list.entries().iter())
                    .map_err(raw_read_failure)?
            };
            let header = novarocks_scalar_types::owned_resources::layout::arc_layout(
                std::alloc::Layout::new::<Self>(),
            )
            .map_err(|_| allocation_error())?
            .size();
            let backing = slots
                .checked_mul(std::mem::size_of::<[i32; 2]>())
                .and_then(|bytes| bytes.checked_add(metadata_identity.capacity()))
                .and_then(|bytes| bytes.checked_add(header))
                .ok_or_else(allocation_error)?;
            let live = owned
                .checked_add(backing as u64)
                .ok_or_else(allocation_error)?;
            let peak = NonZeroU64::new(live).ok_or_else(allocation_error)?;
            if let Some(context) = actual_context {
                admitted_backing = context.reserve_metadata_backing(peak.get())?;
                (None, live)
            } else if let Some(backing) = &mut list_backing {
                backing.reserve(peak).await?;
                (None, live)
            } else {
                context.reserve_owned_metadata(peak).await?;
                (context.retain_owned_metadata()?, live)
            }
        } else {
            (None, 0)
        };
        let mut spec_ids = Vec::new();
        let mut data_spec_ids = Vec::new();
        data_spec_ids
            .try_reserve_exact(slots)
            .map_err(|_| allocation_error())?;
        spec_ids
            .try_reserve_exact(slots)
            .map_err(|_| allocation_error())?;
        for (index, entry) in list.entries().iter().enumerate() {
            if index != 0 && index.is_multiple_of(64) {
                tokio::task::yield_now().await;
            }
            active()?;
            if entry.content != ManifestContentType::Data {
                continue;
            }
            if metadata
                .partition_spec_by_id(entry.partition_spec_id)
                .is_none()
            {
                return Err(read_snapshot_error(format!(
                    "Missing Iceberg data manifest partition spec {}",
                    entry.partition_spec_id
                )));
            }
            // Ordinary scan filters cover every DATA manifest. Only the separate
            // metadata DELETE proof may omit a deleted-only manifest.
            if let Err(position) = data_spec_ids.binary_search(&entry.partition_spec_id) {
                data_spec_ids.insert(position, entry.partition_spec_id);
            }
            // A rewrite can keep a manifest containing only deleted
            // entries. Missing summary counts still admit live files.
            if (entry.has_added_files() || entry.has_existing_files())
                && let Err(position) = spec_ids.binary_search(&entry.partition_spec_id)
            {
                spec_ids.insert(position, entry.partition_spec_id);
            }
        }
        if data_spec_ids.is_empty() {
            data_spec_ids.push(metadata.default_partition_spec_id());
        }
        if spec_ids.is_empty() {
            spec_ids.push(metadata.default_partition_spec_id());
        }
        Ok(Arc::new(Self {
            table_uuid: metadata.uuid(),
            metadata_identity,
            snapshot_id,
            entries: list,
            spec_ids,
            data_spec_ids,
            owned_bytes,
            _retention: retention,
            _backing: list_backing,
            _admitted_backing: admitted_backing,
        }))
    }

    pub(crate) const fn owned_bytes(&self) -> u64 {
        self.owned_bytes
    }

    pub(crate) fn data_spec_ids(&self) -> &[i32] {
        &self.data_spec_ids
    }

    pub(crate) fn spec_ids(&self) -> &[i32] {
        &self.spec_ids
    }

    pub(crate) fn validate(&self, domain: &ReadDomain) -> Result<(), ConnectorError> {
        let endpoint = domain.endpoint();
        self.validate_identity(
            endpoint.table_uuid(),
            endpoint.metadata_identity(),
            endpoint.snapshot_id(),
        )
    }

    pub(crate) fn validate_observation(
        &self,
        metadata: &TableMetadata,
        snapshot_id: i64,
    ) -> Result<(), ConnectorError> {
        let identity = metadata_identity(metadata).map_err(read_snapshot_error)?;
        self.validate_identity(metadata.uuid(), &identity, snapshot_id)
    }

    fn validate_identity(
        &self,
        table_uuid: uuid::Uuid,
        metadata_identity: &str,
        snapshot_id: i64,
    ) -> Result<(), ConnectorError> {
        if self.table_uuid != table_uuid
            || self.metadata_identity != metadata_identity
            || self.snapshot_id != snapshot_id
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg manifest list differs from the pinned read domain",
            ));
        }
        Ok(())
    }
}

/// Observe every distinct manifest exactly once. Facts remain bound to their
/// entry, including separate blobs and descriptions sharing one physical path.
pub(crate) async fn build_read_snapshot_in_domain(
    table: &Table,
    domain: Arc<ReadDomain>,
    source: ObservationSource<'_>,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    build_read_snapshot_with_prepared_list(table, domain, source, None).await
}

pub(crate) async fn build_read_snapshot_with_prepared_list(
    table: &Table,
    domain: Arc<ReadDomain>,
    source: ObservationSource<'_>,
    prepared: Option<&PreparedReadManifestList>,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    build_read_snapshot_with_purpose(table, domain, source, prepared, ReadPurpose::Ordinary).await
}

async fn load_candidate_manifest_list(
    table: &Table,
    snapshot: &Snapshot,
    context: &ConnectorRequestContext,
) -> Result<(ManifestList, Option<Box<dyn ConnectorMetadataBacking>>), ReadFailure> {
    let io_error = |error| ReadFailure::Semantic(format!("load manifest list: {error}"));
    let original = |error: ConnectorError| ReadFailure::Original(error.into());
    if context.io_admission().is_none() {
        let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
            .await
            .map_err(io_error)?;
        return Ok((list, None));
    }
    context.prepare_metadata_backing().await.map_err(original)?;
    let input = table
        .file_io()
        .new_input(snapshot.manifest_list())
        .map_err(io_error)?;
    let size = input.metadata().await.map_err(io_error)?.size;
    let raw = context.reserve_metadata_backing(size).map_err(original)?;
    context.check_active().map_err(original)?;
    let bytes = input.read().await.map_err(io_error)?;
    context.check_active().map_err(original)?;
    if bytes.len() as u64 != size {
        return Err(original(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "Immutable Iceberg manifest list size changed during read",
        )));
    }
    let list = crate::manifest::decode_manifest_list(&bytes, table.metadata()).map_err(io_error)?;
    drop(bytes);
    drop(raw);
    context.check_active().map_err(original)?;
    let live = owned_backing::manifest_list_bytes(list.entries())?;
    let backing = context.reserve_metadata_backing(live).map_err(original)?;
    Ok((list, backing))
}

fn original_scan_failure(error: ConnectorError) -> ReadFailure {
    ReadFailure::Original(error.into())
}

fn manifest_scan_read_failure(
    error: crate::iceberg::Error,
    path: &str,
    metadata: &TableMetadata,
) -> ReadFailure {
    if error.kind() == crate::iceberg::ErrorKind::FeatureUnsupported {
        original_scan_failure(
            crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure(
                error,
            ),
        )
    } else {
        ReadFailure::Semantic(crate::manifest::with_variant_statistics_hint(
            format!("load manifest {path}: {error}"),
            metadata,
        ))
    }
}

// Design: ADR-0298 (docs/adr/ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md)
pub(crate) async fn scan_candidates(
    table: &Table,
    domain: Arc<ReadDomain>,
    context: Option<&ConnectorRequestContext>,
    jobs: Option<&ManifestJobs>,
    prepared: Option<&PreparedReadManifestList>,
    projections: &mut PartitionProjections,
) -> Result<Vec<IcebergReadFile>, ConnectorError> {
    let source = ObservationSource::request(context, jobs);
    observe_read_files_original::<DataFile>(
        table,
        domain,
        source.control(),
        None,
        source.reads(),
        prepared,
        Some(projections),
        ReadPurpose::ScanCandidates { context },
    )
    .await
    .map_err(ReadFailure::into_connector)
}

async fn build_read_snapshot_with_purpose(
    table: &Table,
    domain: Arc<ReadDomain>,
    source: ObservationSource<'_>,
    prepared: Option<&PreparedReadManifestList>,
    purpose: ReadPurpose<'_>,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    let snapshot_id = domain.endpoint().snapshot_id();
    let files = observe_read_files_original::<DataFile>(
        table,
        domain,
        source.control(),
        None,
        source.reads(),
        prepared,
        None,
        purpose,
    )
    .await
    .map_err(ReadFailure::into_connector)?;
    Ok(IcebergReadSnapshot {
        snapshot_id: Some(snapshot_id),
        files,
    })
}

/// The retained legacy planning trait uses the same manifest observation.
pub(crate) async fn build_rewrite_read_snapshot_at(
    table: &Table,
    snapshot_id: i64,
    control: &dyn novarocks_connector_api::connector::ConnectorOperationControl,
) -> Result<(IcebergReadSnapshot, rewrite_entries::RewriteEntries), ConnectorError> {
    let metadata = table.metadata();
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| read_snapshot_error(format!("snapshot {snapshot_id} not found")))?;
    let schema = snapshot
        .schema(metadata)
        .map_err(|e| read_snapshot_error(format!("resolve snapshot schema: {e}")))?;
    let domain = mint_read_domain(metadata, snapshot_id, &schema).map_err(read_snapshot_error)?;
    let mut entries = rewrite_entries::RewriteEntries::default();
    let files = observe_read_files_original::<DataFile>(
        table,
        domain,
        Some(control),
        None,
        ManifestReads::InPlace {
            gate: None,
            referenced_specs: None,
            rewrite_entries: Some(&mut entries),
        },
        None,
        None,
        ReadPurpose::Ordinary,
    )
    .await
    .map_err(ReadFailure::into_connector)?;
    Ok((
        IcebergReadSnapshot {
            snapshot_id: Some(snapshot_id),
            files,
        },
        entries,
    ))
}

/// scoped needs the same validated read facts, but not the scan metadata graph.
#[cfg(test)]
pub(crate) async fn build_scoped_read_files_at_with_control(
    table: &Table,
    snapshot_id: i64,
    control: Option<&dyn novarocks_connector_api::connector::ConnectorOperationControl>,
) -> Result<Vec<ScopedReadFile>, String> {
    let metadata = table.metadata();
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| format!("snapshot {snapshot_id} not found"))?;
    let schema = snapshot
        .schema(metadata)
        .map_err(|e| format!("resolve snapshot schema: {e}"))?;
    let domain = mint_read_domain(metadata, snapshot_id, &schema)?;
    observe_read_files::<ScopedDataFileProjection>(table, domain, control, None)
        .await
        .map_err(|e| e.into_connector().message().to_owned())
}

pub(crate) async fn make_scoped_read_snapshot(
    table: Table,
    snapshot_id: i64,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    original: novarocks_connector_api::connector::ConnectorOriginalResultScope,
    kind: crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::SnapshotReadKind,
    io: Arc<crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::SnapshotIoGate>,
) -> Result<
    crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::ScopedReadSnapshot,
    ReadFailure,
> {
    let capture = CaptureScope::new(&original)?;
    let metadata = table.metadata();
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| format!("snapshot {snapshot_id} not found"))?;
    use crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::SnapshotReadKind;
    let domain = match &kind {
        SnapshotReadKind::PreparedSource { domain } | SnapshotReadKind::Append { domain, .. } => {
            if domain.endpoint().snapshot_id() != snapshot_id {
                return Err("prepared snapshot differs from its original read domain"
                    .to_string()
                    .into());
            }
            domain.clone()
        }
        SnapshotReadKind::ChangeWindow {
            domains,
            current_from,
        } => {
            let endpoints = change_window::WindowRead {
                table: &table,
                source: ObservationSource::request(Some(&context), None),
                original: Some((&io, &capture)),
            }
            .observe(domains.clone(), *current_from)
            .await?;
            return Ok(crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::ScopedReadSnapshot {
                window: Some(endpoints),
                missing_additions: false,
                files: Vec::new(),
                referenced_specs: None,
                rewrite_entries: None,
                _retention_guard: original.retention_guard(),
            });
        }
        _ => {
            let schema = snapshot.schema(metadata).map_err(|e| e.to_string())?;
            mint_read_domain(metadata, snapshot_id, &schema)?
        }
    };
    let mut referenced_specs = match &kind {
        SnapshotReadKind::PreparedSource { .. } | SnapshotReadKind::Append { .. } => Some(
            ReferencedSpecInventory::for_original(&context)
                .map_err(|error| ReadFailure::Original(error.into()))?,
        ),
        _ => None,
    };
    let mut rewrite_entries =
        matches!(kind, SnapshotReadKind::Rewrite).then(rewrite_entries::RewriteEntries::default);
    let mut missing_additions = false;
    let purpose = if let SnapshotReadKind::Append { snapshots, .. } = &kind {
        ReadPurpose::Append {
            snapshots,
            missing_files: &mut missing_additions,
        }
    } else {
        ReadPurpose::Ordinary
    };
    let files = match kind {
        SnapshotReadKind::ChangeWindow { .. } => unreachable!("window returned above"),
        SnapshotReadKind::PreparedSource { .. } | SnapshotReadKind::Append { .. } => {
            observe_read_files_original::<DataFile>(
                &table,
                domain,
                Some(&context),
                Some(&capture),
                ManifestReads::InPlace {
                    gate: Some(io.as_ref()),
                    referenced_specs: referenced_specs.as_mut(),
                    rewrite_entries: None,
                },
                None,
                None,
                purpose,
            )
            .await?
        }
        SnapshotReadKind::Statistics | SnapshotReadKind::Rewrite => {
            observe_read_files_original::<FrozenScopedDataFileProjection>(
                &table,
                domain,
                Some(&context),
                Some(&capture),
                ManifestReads::InPlace {
                    gate: Some(io.as_ref()),
                    referenced_specs: None,
                    rewrite_entries: rewrite_entries.as_mut(),
                },
                None,
                None,
                ReadPurpose::Ordinary,
            )
            .await?
        }
    };
    Ok(
        crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::ScopedReadSnapshot {
            missing_additions,
            window: None,
            files,
            referenced_specs,
            rewrite_entries,
            _retention_guard: original.retention_guard(),
        },
    )
}

#[cfg(test)]
/// One common observation retains the original entry, delete and lineage checks.
/// Only the data-file storage projection differs between scan and scoped callers.
async fn observe_read_files<P: ObservedDataFileProjection + Send + 'static>(
    table: &Table,
    domain: Arc<ReadDomain>,
    control: Option<&dyn novarocks_connector_api::connector::ConnectorOperationControl>,
    capture: Option<&CaptureScope<'_>>,
) -> Result<Vec<P::File>, ReadFailure> {
    observe_read_files_original::<P>(
        table,
        domain,
        control,
        capture,
        ManifestReads::in_place(),
        None,
        None,
        ReadPurpose::Ordinary,
    )
    .await
}

/// Index by physical path, but retain the original descriptor as a borrowed
/// fact. A path match is not proof of equal inheritance/interpretation facts.
#[repr(transparent)]
struct ManifestReferenceKey<'a>(&'a ManifestFile);
impl PartialEq for ManifestReferenceKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.manifest_path == other.0.manifest_path
    }
}
impl Eq for ManifestReferenceKey<'_> {}
impl std::hash::Hash for ManifestReferenceKey<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.0.manifest_path, state);
    }
}
const CONFLICTING_MANIFEST_REFERENCE: &str =
    "Iceberg snapshot repeats one manifest path with conflicting descriptors";

enum ReadPurpose<'a> {
    Ordinary,
    Append {
        snapshots: &'a [i64],
        missing_files: &'a mut bool,
    },
    MvContentTarget,
    ManifestStatistics(&'a [&'a str]),
    ScanCandidates {
        context: Option<&'a ConnectorRequestContext>,
    },
}

/// How one observation reads the manifests it selected.
enum ManifestReads<'a> {
    /// One after another inside the calling operation.
    InPlace {
        gate: Option<&'a SnapshotIoGate>,
        referenced_specs: Option<&'a mut ReferencedSpecInventory>,
        rewrite_entries: Option<&'a mut rewrite_entries::RewriteEntries>,
    },
    /// As jobs that share the slots of the catalog generation.
    Parallel {
        jobs: &'a ManifestJobs,
        context: &'a ConnectorRequestContext,
    },
}

impl ManifestReads<'_> {
    const fn in_place() -> Self {
        Self::InPlace {
            gate: None,
            referenced_specs: None,
            rewrite_entries: None,
        }
    }
}

/// The operation that asks for a complete observation. Only an owned request
/// can move into parallel jobs, so a borrowed control always reads in place.
#[derive(Clone, Copy)]
pub(crate) enum ObservationSource<'a> {
    Control(Option<&'a dyn ConnectorOperationControl>),
    Request {
        context: &'a ConnectorRequestContext,
        jobs: Option<&'a ManifestJobs>,
    },
}

impl<'a> ObservationSource<'a> {
    /// Without a request or without jobs the manifests are read in place.
    pub(crate) fn request(
        context: Option<&'a ConnectorRequestContext>,
        jobs: Option<&'a ManifestJobs>,
    ) -> Self {
        context.map_or(Self::Control(None), |context| Self::Request {
            context,
            jobs,
        })
    }

    pub(crate) fn control(self) -> Option<&'a dyn ConnectorOperationControl> {
        match self {
            Self::Control(control) => control,
            Self::Request { context, .. } => Some(context),
        }
    }

    const fn reads(self) -> ManifestReads<'a> {
        match self {
            Self::Request {
                context,
                jobs: Some(jobs),
            } => ManifestReads::Parallel { jobs, context },
            _ => ManifestReads::in_place(),
        }
    }
}

/// The manifests one observation reads.
struct ManifestSelection {
    /// Positions in the manifest list, ascending.
    manifests: owned_backing::ChargedVec<usize>,
    /// The resolved partition type of every spec those manifests name.
    partition_types: BTreeMap<i32, StructType>,
    /// Data manifests that the static predicate excludes.
    pruned_static: u64,
    /// Further data manifests that only the dynamic filter excludes.
    pruned_dynamic: u64,
}

/// The predicates that may exclude a data manifest by its partition summary.
#[derive(Default)]
struct ManifestPruning<'a> {
    static_predicate: Option<&'a mut PartitionProjections>,
    dynamic_filter: Option<&'a mut PartitionProjections>,
}

/// Decide which manifests to read before any of them is read. A conflict
/// inside the list is therefore reported before a failure of a manifest body.
async fn select_manifests(
    metadata: &TableMetadata,
    domain: &ReadDomain,
    entries: &[ManifestFile],
    governed: Option<&Arc<ConnectorRequestContext>>,
    control: Option<&dyn ConnectorOperationControl>,
    capture: Option<&CaptureScope<'_>>,
    mut pruning: ManifestPruning<'_>,
) -> Result<ManifestSelection, ReadFailure> {
    let prunes = pruning.static_predicate.is_some() || pruning.dynamic_filter.is_some();
    let mut path_backing = owned_backing::ScanBacking::new(governed);
    let mut seen_manifests: HashSet<ManifestReferenceKey<'_>> = HashSet::new();
    let mut selection = ManifestSelection {
        manifests: owned_backing::ChargedVec::new(governed),
        partition_types: BTreeMap::new(),
        pruned_static: 0,
        pruned_dynamic: 0,
    };
    for (index, manifest_file) in entries.iter().enumerate() {
        if prunes && index != 0 && index.is_multiple_of(64) {
            tokio::task::yield_now().await;
        }
        check_read_control(control)?;
        check_scoped_active(capture)?;

        let key = ManifestReferenceKey(manifest_file);
        if let Some(previous) = seen_manifests.get(&key) {
            if previous.0 != manifest_file {
                return Err(ReadFailure::Original(
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::CorruptData,
                        CONFLICTING_MANIFEST_REFERENCE,
                    )
                    .into(),
                ));
            }
            continue;
        }
        if governed.is_some() && seen_manifests.len() == seen_manifests.capacity() {
            // The receipt already holds the previous request. Spare capacity
            // returned by the set cannot tell us how many records we charged.
            let slots = seen_manifests
                .len()
                .checked_add(1)
                .ok_or_else(owned_backing::overflow)?;
            let requested = owned_backing::table_bytes::<ManifestReferenceKey<'_>, ()>(slots)?;
            path_backing.grow(requested)?;
            seen_manifests
                .try_reserve(1)
                .map_err(|error| scan_resource_error(error.to_string()))?;
            path_backing.release_to(requested);
        }
        seen_manifests.insert(key);
        let spec = require_manifest_spec(metadata, manifest_file)?;
        let load = || -> Result<_, ReadFailure> {
            let partition_type = domain
                .endpoint()
                .partition_type(spec.spec_id())
                .map_err(|e| e.to_string())?;
            Ok((spec.as_ref().clone(), partition_type))
        };
        if let Some(projections) = pruning.static_predicate.as_deref_mut()
            && !projections
                .manifest_may_match(
                    metadata,
                    manifest_file,
                    load,
                    || check_read_control(control),
                    original_scan_failure,
                )
                .await?
        {
            selection.pruned_static += 1;
            continue;
        }
        if let Some(projections) = pruning.dynamic_filter.as_deref_mut()
            && !projections
                .manifest_may_match(
                    metadata,
                    manifest_file,
                    load,
                    || check_read_control(control),
                    original_scan_failure,
                )
                .await?
        {
            selection.pruned_dynamic += 1;
            continue;
        }
        if let Entry::Vacant(entry) = selection.partition_types.entry(spec.spec_id()) {
            let known = pruning
                .static_predicate
                .as_ref()
                .and_then(|projections| projections.partition_type(spec.spec_id()));
            let partition_type = match known {
                Some(partition_type) => partition_type.clone(),
                None => domain
                    .endpoint()
                    .partition_type(spec.spec_id())
                    .map_err(|e| e.to_string())?,
            };
            entry.insert(partition_type);
        }
        selection.manifests.push(index)?;
    }
    Ok(selection)
}

async fn observe_read_files_original<P: ObservedDataFileProjection + Send + 'static>(
    table: &Table,
    domain: Arc<ReadDomain>,
    control: Option<&dyn ConnectorOperationControl>,
    capture: Option<&CaptureScope<'_>>,
    reads: ManifestReads<'_>,
    prepared: Option<&PreparedReadManifestList>,
    projections: Option<&mut PartitionProjections>,
    purpose: ReadPurpose<'_>,
) -> Result<Vec<P::File>, ReadFailure> {
    let (io, mut referenced_specs, mut rewrite_entries, parallel) = match reads {
        ManifestReads::InPlace {
            gate,
            referenced_specs,
            rewrite_entries,
        } => (gate, referenced_specs, rewrite_entries, None),
        ManifestReads::Parallel { jobs, context } => (None, None, None, Some((jobs, context))),
    };
    check_read_control(control)?;
    check_scoped_active(capture)?;
    let metadata = table.metadata();
    let snapshot = pinned_snapshot(metadata, &domain)?;
    let snapshot_id = snapshot.snapshot_id();

    let schema = Arc::new(domain.endpoint().schema().map_err(|e| e.to_string())?);
    let scan_context = match purpose {
        ReadPurpose::ScanCandidates { context } => context,
        _ => None,
    };
    let governed_scan = scan_context
        .filter(|context| context.io_admission().is_some())
        .map(|context| Arc::new(context.clone()));
    let governed_scan = governed_scan.as_ref();
    if let Some(context) = governed_scan {
        context
            .prepare_metadata_backing()
            .await
            .map_err(original_scan_failure)?;
    }
    let mut observed_backing = owned_backing::ScanBacking::new(governed_scan);

    let nested_sizes = match purpose {
        ReadPurpose::ManifestStatistics(columns) => {
            nested_average_size_fields(&schema, columns, control)?
        }
        _ => Vec::new(),
    };
    // The charge outlives the decoded backing and any borrows of its slots.
    let _loaded_list_backing;
    let loaded_manifest_list;
    let mut append_entries = Vec::new();
    let append_only = matches!(purpose, ReadPurpose::Append { .. });
    let entries = match (prepared, io) {
        (None, Some(io)) if append_only => {
            let ReadPurpose::Append { snapshots, .. } = &purpose else {
                unreachable!()
            };
            for id in snapshots.iter() {
                check_read_control(control)?;
                check_scoped_active(capture)?;
                let step = metadata.snapshot_by_id(*id).expect("proven append step");
                let bytes = io.read(step.manifest_list()).await?;
                let list = crate::manifest::decode_manifest_list(&bytes, metadata)
                    .map_err(|error| ReadFailure::Original(crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure(error).into()))?;
                for entry in list.consume_entries() {
                    check_read_control(control)?;
                    check_scoped_active(capture)?;
                    if entry.added_snapshot_id == *id && entry.content == ManifestContentType::Data
                    {
                        append_entries.push(entry);
                    }
                }
            }
            append_entries.as_slice()
        }
        (Some(prepared), None) => {
            prepared
                .validate(&domain)
                .map_err(|error| ReadFailure::Original(error.into()))?;
            prepared.entries.entries()
        }
        (None, Some(io)) => {
            let bytes = io.read(snapshot.manifest_list()).await?;
            loaded_manifest_list = crate::manifest::decode_manifest_list(&bytes, metadata)
                .map_err(|error| ReadFailure::Original(crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure(error).into()))?;
            loaded_manifest_list.entries()
        }
        (None, None) => {
            if let Some(context) = scan_context {
                (loaded_manifest_list, _loaded_list_backing) =
                    load_candidate_manifest_list(table, snapshot, context).await?;
            } else {
                loaded_manifest_list =
                    crate::manifest::load_manifest_list(snapshot, table.file_io(), metadata)
                        .await
                        .map_err(|e| format!("load manifest list: {e}"))?;
            }
            loaded_manifest_list.entries()
        }
        (Some(_), Some(_)) => unreachable!("scoped observation owns its original list read"),
    };
    let (field_names, _field_names_backing) = top_level_field_names(&schema, governed_scan)?;
    if let Some(inventory) = referenced_specs.as_deref_mut() {
        let gate = io.ok_or_else(|| {
            ReadFailure::Original(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    "prepared spec inventory requires the original snapshot gate",
                )
                .into(),
            )
        })?;
        // Exact manifest-list slot count, before any inventory allocation.
        // Repeated physical paths leave unused paid capacity, not extra reads.
        inventory
            .reserve_slots(gate, entries.len(), || {
                check_read_control(control)?;
                check_scoped_active(capture)
            })
            .await?;
    }
    let selects_manifests = projections.is_some();
    let ManifestSelection {
        manifests: selected,
        partition_types,
        ..
    } = select_manifests(
        metadata,
        &domain,
        entries,
        governed_scan,
        control,
        capture,
        ManifestPruning {
            static_predicate: projections,
            dynamic_filter: None,
        },
    )
    .await?;
    let scan_candidates = matches!(purpose, ReadPurpose::ScanCandidates { .. });
    let mv_content_target = matches!(purpose, ReadPurpose::MvContentTarget);
    let append = match purpose {
        ReadPurpose::Append {
            snapshots,
            missing_files,
        } => Some((snapshots, missing_files)),
        _ => None,
    };
    let inputs = Arc::new(ObservationInputs {
        table: table.clone(),
        snapshot_id,
        manifest_list: snapshot.manifest_list().to_owned(),
        schema: Arc::clone(&schema),
        field_names,
        partition_types,
        governed: governed_scan.cloned(),
        mv_content_target,
        append_only,
        historical_delete_schema: None,
    });
    let parallel = parallel.filter(|_| selected.len() >= MIN_PARALLEL_MANIFESTS);
    let manifests = if let Some((jobs, context)) = parallel {
        jobs.read_all::<P>(context, &inputs, entries, selected.as_slice())
            .await?
    } else {
        let mut manifests = Vec::with_capacity(selected.len());
        for position in selected.as_slice() {
            let descriptor = &entries[*position];
            check_read_control(control)?;
            check_scoped_active(capture)?;
            let manifest = match io {
                Some(io) => {
                    let bytes = io.read(&descriptor.manifest_path).await?;
                    manifest_decode::parse(&bytes, table.metadata().format_version()).map_err(|error| {
                        ReadFailure::Original(crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure(error).into())
                    })?
                }
                None => EncodedManifest::read(table, descriptor, governed_scan.map(Arc::as_ref))
                    .await?
                    .decode(table, &descriptor.manifest_path)?,
            };
            if let Some(inventory) = referenced_specs.as_deref_mut() {
                // This must precede entry filtering. Empty manifests and manifests
                // containing only deleted/delete entries still depended on this
                // exact pinned header, storage binding and inheritance context.
                inventory.record(descriptor.partition_spec_id)?;
            }
            let (records, original) =
                inputs.records::<P>(descriptor, manifest, control, capture)?;
            if let Some(entries) = rewrite_entries.as_deref_mut() {
                entries
                    .capture_manifest(
                        inputs.source(descriptor),
                        original
                            .as_ref()
                            .expect("rewrite retains its original manifest"),
                        records.deletes.as_slice(),
                        io,
                        || {
                            check_read_control(control)?;
                            check_scoped_active(capture)
                        },
                    )
                    .await?;
            }
            manifests.push(records);
        }
        manifests
    };

    // From here on the records are used in list order, whatever order the
    // manifests were read in.
    let mut delete_manifests = owned_backing::ChargedVec::new(governed_scan);
    if let Some((snapshots, missing_files)) = append {
        let mut added = BTreeMap::<i64, usize>::new();
        for (position, records) in selected.as_slice().iter().zip(&manifests) {
            check_read_control(control)?;
            check_scoped_active(capture)?;
            let descriptor = &entries[*position];
            if descriptor
                .added_files_count
                .is_some_and(|count| count as usize != records.data.len())
            {
                *missing_files = true;
            }
            *added.entry(descriptor.added_snapshot_id).or_default() += records.data.len();
        }
        for id in snapshots {
            check_read_control(control)?;
            check_scoped_active(capture)?;
            let step = metadata.snapshot_by_id(*id).expect("proven append step");
            let actual = added.get(id).copied().unwrap_or_default();
            let expected = step
                .summary()
                .additional_properties
                .get("added-data-files")
                .map(|raw| raw.parse::<usize>())
                .transpose()
                .map_err(|_| format!("invalid added-data-files for snapshot {id}"))?;
            if expected.map_or(actual == 0, |count| count != actual) {
                *missing_files = true;
            }
        }
    }
    let mut data_manifests = owned_backing::ChargedVec::new(governed_scan);
    let mut data_files = 0usize;
    for (position, records) in selected.into_iter().zip(manifests) {
        let descriptor = &entries[position];
        let ManifestRecords {
            data,
            data_copies,
            deletes,
        } = records;
        if governed_scan.is_some() {
            observed_backing.grow(owned_backing::path_bytes(&descriptor.manifest_path)?)?;
        }
        delete_manifests.push((Arc::from(descriptor.manifest_path.as_str()), deletes))?;
        data_files += data.len();
        data_manifests.push((data, data_copies))?;
    }

    let observe_active = || {
        if selects_manifests {
            check_read_control(control)?;
        }
        check_scoped_active(capture)
    };
    if governed_scan.is_some() {
        observed_backing.grow(owned_backing::array_bytes::<P::File>(data_files)?)?;
    }
    let index = DeleteIndex::build(
        domain,
        delete_manifests,
        observed_backing,
        None,
        observe_active,
    )?;

    let mut files = Vec::with_capacity(data_files);
    for (data, mut data_copies) in data_manifests {
        for observed in data {
            let raw_copy = observed.raw_copy;
            check_read_control(control)?;
            check_scoped_active(capture)?;
            files.push(index.finish_file(observed, &inputs.field_names, &nested_sizes, control)?);
            data_copies.retire(raw_copy);
        }
    }
    if let Some(inventory) = referenced_specs {
        inventory.finish(|| {
            check_read_control(control)?;
            check_scoped_active(capture)
        })?;
    }
    if scan_candidates {
        check_read_control(control)?;
    }
    Ok(files)
}

/// The path of one delete manifest and the entries read from it.
type DeleteManifest = (
    Arc<str>,
    owned_backing::ChargedVec<(Option<usize>, RawDeleteEntry)>,
);

/// The deletes of one pinned snapshot, ready to be matched with its data files.
pub(crate) struct DeleteIndex {
    candidates: DeleteCandidateIndex,
    /// Set when the scan charges its metadata. Every file keeps a share.
    retention: Option<Arc<owned_backing::ScanRetention>>,
    governed: bool,
}

impl DeleteIndex {
    /// `manifests` are in list order. `backing` may already hold charges that
    /// have to live as long as the index.
    fn build(
        domain: Arc<ReadDomain>,
        manifests: owned_backing::ChargedVec<DeleteManifest>,
        mut backing: owned_backing::ScanBacking,
        history: Option<(&Schema, &mut Option<i32>)>,
        active: impl Fn() -> Result<(), ReadFailure> + Copy,
    ) -> Result<Self, ReadFailure> {
        let construction_failure = |failure: ConstructionFailure<ReadFailure>| match failure {
            ConstructionFailure::Semantic(error) => ReadFailure::Semantic(error.to_string()),
            ConstructionFailure::Original(error) => error,
        };
        let governed = backing.is_governed();
        if governed {
            let deletes = manifests
                .as_slice()
                .iter()
                .try_fold(0usize, |sum, (_, entries)| sum.checked_add(entries.len()))
                .ok_or_else(owned_backing::overflow)?;
            backing.grow(
                DeleteCandidateIndex::scan_backing_bytes(manifests.len(), deletes)
                    .ok_or_else(owned_backing::overflow)?,
            )?;
            backing.grow(owned_backing::shared_retention_bytes()?)?;
        }
        let observation = DeleteObservation::from_source_entries_checked(manifests, active)
            .map_err(construction_failure)?;
        let candidates = DeleteCandidateIndex::from_observed_facts_for_projection(
            domain,
            observation.facts,
            history,
            active,
        )
        .map_err(construction_failure)?;
        Ok(Self {
            candidates,
            retention: backing.into_retention(),
            governed,
        })
    }

    /// Match one data file with its deletes and complete its description.
    fn finish_file<P: ObservedDataFileProjection>(
        &self,
        observed: ObservedData<P>,
        field_names: &HashMap<i32, String>,
        nested_sizes: &[NestedAverageSizeField<'_>],
        control: Option<&dyn ConnectorOperationControl>,
    ) -> Result<P::File, ReadFailure> {
        let ObservedData {
            projection,
            fact,
            partition_values,
            manifest_path,
            first_row_id,
            added_snapshot_id,
            raw_copy: _,
            mut output_backing,
            output_bytes,
        } = observed;
        if self.governed {
            output_backing.grow(output_bytes)?;
            output_backing.grow(owned_backing::shared_retention_bytes()?)?;
            output_backing.grow(
                self.candidates
                    .scan_view_bytes(&fact)
                    .ok_or_else(owned_backing::overflow)? as u64,
            )?;
        }
        let partition_spec_id = fact.partition().spec_id();
        let data_sequence_number = fact.sequence().get();
        let logical = if self.governed {
            self.candidates.for_owned_data(Arc::new(fact))
        } else {
            self.candidates.for_data(&fact)
        }
        .map_err(|error| {
            if error.kind == crate::delete_semantics::DeleteSemanticsErrorKind::InvalidPartition {
                ReadFailure::Original(
                    ConnectorError::new(ConnectorErrorKind::CorruptData, error.message).into(),
                )
            } else {
                ReadFailure::Semantic(error.message)
            }
        })?;
        let partition_key = if self.governed {
            let stats_limit = if logical.data().metrics.fields().is_empty() {
                0
            } else {
                MAX_STATS_DELETE_MEMBERS
            };
            output_backing.grow(
                logical
                    .load_view_backing_bytes(stats_limit)
                    .ok_or_else(owned_backing::overflow)? as u64,
            )?;
            output_backing.partition_key(&partition_values)?
        } else {
            iceberg_partition_key(&partition_values)
        };
        let mut deletes = metadata_delete_load_view(&logical);
        deletes.retain_scan_storage(output_backing.into_retention(), self.retention.clone());
        projection.into_file_with_nested_sizes(
            FinalReadFileFacts {
                partition_spec_id,
                data_sequence_number,
                partition_key,
                partition_values,
                manifest_path,
                first_row_id,
                added_snapshot_id,
                deletes,
            },
            field_names,
            nested_sizes,
            control,
        )
    }
}

/// The snapshot a read domain pins, once the metadata is known to be the same.
fn pinned_snapshot<'a>(
    metadata: &'a TableMetadata,
    domain: &ReadDomain,
) -> Result<&'a SnapshotRef, ReadFailure> {
    let endpoint = domain.endpoint();
    if endpoint.table_uuid() != metadata.uuid()
        || endpoint.metadata_identity() != metadata_identity(metadata)?
    {
        return Err("Iceberg read domain differs from the pinned table metadata"
            .to_string()
            .into());
    }
    let snapshot_id = endpoint.snapshot_id();
    metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| format!("snapshot {snapshot_id} not found").into())
}

fn top_level_field_names(
    schema: &Schema,
    governed: Option<&Arc<ConnectorRequestContext>>,
) -> Result<(HashMap<i32, String>, owned_backing::ScanBacking), ReadFailure> {
    let mut backing = owned_backing::ScanBacking::new(governed);
    let fields = schema.as_struct().fields();
    if governed.is_some() {
        let bytes = fields.iter().try_fold(
            owned_backing::table_bytes::<i32, String>(fields.len())?,
            |total, field| owned_backing::add(total, field.name.len() as u64),
        )?;
        backing.grow(bytes)?;
    }
    let names = fields.iter().map(|f| (f.id, f.name.clone())).collect();
    Ok((names, backing))
}

fn scan_resource_error(message: String) -> ReadFailure {
    ReadFailure::Original(
        ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message).into(),
    )
}

fn require_manifest_spec<'a>(
    metadata: &'a TableMetadata,
    manifest: &ManifestFile,
) -> Result<&'a crate::iceberg::spec::PartitionSpecRef, ReadFailure> {
    metadata
        .partition_spec_by_id(manifest.partition_spec_id)
        .ok_or_else(|| {
            format!(
                "manifest {} refers to unknown spec {}",
                manifest.manifest_path, manifest.partition_spec_id
            )
            .into()
        })
}

/// The shared metadata-only policy for delete applicability and statistics pruning.
pub(crate) fn metadata_delete_load_view(logical: &crate::delete_semantics::DeleteSet) -> LoadView {
    // Large candidate suffixes remain compact conservative views under the
    // original metadata capture; unknown statistics never prove disjointness.
    let policy = if logical.data().metrics.fields().is_empty() {
        StatisticsPolicy::Disabled
    } else {
        StatisticsPolicy::MetadataBudget {
            max_candidate_members: MAX_STATS_DELETE_MEMBERS,
            max_field_comparisons: MAX_STATS_FIELD_COMPARISONS,
        }
    };
    logical.load_view(policy)
}

/// All final conversions still occur after complete manifest/delete validation.
struct FinalReadFileFacts {
    partition_spec_id: i32,
    data_sequence_number: i64,
    added_snapshot_id: Option<i64>,
    partition_key: Option<String>,
    partition_values: Struct,
    manifest_path: String,
    first_row_id: Option<i64>,
    deletes: LoadView,
}

trait ObservedDataFileProjection: Sized {
    type File;

    fn capture(
        df: &DataFile,
        field_id_to_name: &HashMap<i32, String>,
        capture: Option<&CaptureScope<'_>>,
    ) -> Result<Self, ReadFailure>;

    fn into_file(
        self,
        facts: FinalReadFileFacts,
        field_id_to_name: &HashMap<i32, String>,
    ) -> Result<Self::File, String>;

    fn into_file_with_nested_sizes(
        self,
        facts: FinalReadFileFacts,
        field_id_to_name: &HashMap<i32, String>,
        _nested_sizes: &[NestedAverageSizeField<'_>],
        _control: Option<&dyn ConnectorOperationControl>,
    ) -> Result<Self::File, ReadFailure> {
        self.into_file(facts, field_id_to_name).map_err(Into::into)
    }
}

impl ObservedDataFileProjection for DataFile {
    type File = IcebergReadFile;

    fn capture(
        df: &DataFile,
        _field_id_to_name: &HashMap<i32, String>,
        _capture: Option<&CaptureScope<'_>>,
    ) -> Result<Self, ReadFailure> {
        Ok(df.clone())
    }

    fn into_file(
        self,
        facts: FinalReadFileFacts,
        field_id_to_name: &HashMap<i32, String>,
    ) -> Result<Self::File, String> {
        project_read_file(&self, facts, field_id_to_name)
    }

    fn into_file_with_nested_sizes(
        self,
        facts: FinalReadFileFacts,
        field_id_to_name: &HashMap<i32, String>,
        nested_sizes: &[NestedAverageSizeField<'_>],
        control: Option<&dyn ConnectorOperationControl>,
    ) -> Result<Self::File, ReadFailure> {
        let mut file = project_read_file(&self, facts, field_id_to_name)?;
        for field in nested_sizes {
            let size = manifest_nested_size(self.column_sizes(), &field.leaves, control)?;
            if let Some(stats) = file
                .column_stats
                .as_mut()
                .and_then(|stats| stats.get_mut(field.name))
            {
                stats.column_size = size;
            } else if let Some(size) = size {
                file.column_stats.get_or_insert_with(HashMap::new).insert(
                    field.name.to_owned(),
                    IcebergColumnStats {
                        field_id: Some(field.id),
                        column_size: Some(size),
                        null_count: None,
                        value_count: None,
                        lower_bound: None,
                        upper_bound: None,
                    },
                );
            }
        }
        Ok(file)
    }
}

fn project_read_file(
    file: &DataFile,
    facts: FinalReadFileFacts,
    field_id_to_name: &HashMap<i32, String>,
) -> Result<IcebergReadFile, String> {
    Ok(IcebergReadFile {
        path: file.file_path().to_string(),
        size: i64::try_from(file.file_size_in_bytes())
            .map_err(|_| format!("file size too large: {}", file.file_path()))?,
        record_count: Some(
            i64::try_from(file.record_count()).map_err(|_| "record count too large")?,
        ),
        column_stats: column_stats(file, field_id_to_name),
        partition_spec_id: Some(facts.partition_spec_id),
        partition_key: facts.partition_key,
        partition_values: Some(facts.partition_values),
        manifest_path: Some(facts.manifest_path),
        first_row_id: facts.first_row_id,
        data_sequence_number: Some(facts.data_sequence_number),
        added_snapshot_id: facts.added_snapshot_id,
        manifest: Arc::new(IcebergDataFileMetadata {
            file_format: file.file_format(),
            split_offsets: file.split_offsets().unwrap_or_default().to_vec(),
            key_metadata: file.key_metadata().unwrap_or_default().to_vec(),
            value_counts: file.value_counts().clone(),
            null_value_counts: file.null_value_counts().clone(),
            nan_value_counts: file.nan_value_counts().clone(),
            lower_bounds: file.lower_bounds().clone(),
            upper_bounds: file.upper_bounds().clone(),
        }),
        deletes: facts.deletes,
    })
}

/// Only fields consumed by the scoped manifest projection are copied while the
/// original SDK DataFile is borrowed. No DataFile or scan metadata is retained.
struct ScopedDataFileProjection {
    path: String,
    file_size_in_bytes: u64,
    record_count: u64,
    column_stats: Option<HashMap<String, IcebergColumnStats>>,
}

#[derive(Debug)]
pub(crate) struct ScopedReadFile {
    pub path: String,
    pub size: i64,
    pub record_count: Option<i64>,
    pub column_stats: Option<HashMap<String, IcebergColumnStats>>,
    pub partition_spec_id: Option<i32>,
    pub partition_key: Option<String>,
    pub partition_values: Option<Struct>,
    pub manifest_path: Option<String>,
    pub first_row_id: Option<i64>,
    pub data_sequence_number: Option<i64>,
    pub added_snapshot_id: Option<i64>,
    pub deletes: LoadView,
}

impl ObservedDataFileProjection for ScopedDataFileProjection {
    type File = ScopedReadFile;

    fn capture(
        df: &DataFile,
        field_id_to_name: &HashMap<i32, String>,
        capture: Option<&CaptureScope<'_>>,
    ) -> Result<Self, ReadFailure> {
        let output = Self {
            path: df.file_path().to_owned(),
            file_size_in_bytes: df.file_size_in_bytes(),
            record_count: df.record_count(),
            column_stats: column_stats_checked(df, field_id_to_name, capture)?,
        };
        check_scoped_active(capture)?;
        Ok(output)
    }

    fn into_file(
        self,
        facts: FinalReadFileFacts,
        _field_id_to_name: &HashMap<i32, String>,
    ) -> Result<Self::File, String> {
        // Preserve the original final iteration's fallible conversion order.
        let size = i64::try_from(self.file_size_in_bytes)
            .map_err(|_| format!("file size too large: {}", self.path))?;
        let record_count =
            i64::try_from(self.record_count).map_err(|_| "record count too large")?;
        Ok(ScopedReadFile {
            path: self.path,
            size,
            record_count: Some(record_count),
            column_stats: self.column_stats,
            partition_spec_id: Some(facts.partition_spec_id),
            partition_key: facts.partition_key,
            partition_values: Some(facts.partition_values),
            manifest_path: Some(facts.manifest_path),
            first_row_id: facts.first_row_id,
            data_sequence_number: Some(facts.data_sequence_number),
            added_snapshot_id: facts.added_snapshot_id,
            deletes: facts.deletes,
        })
    }
}

/// Keep the exact typed manifest remainder required by frozen read authority.
/// Only public immutable fields of the original SDK entry are copied, and every
/// source retains its original owner; no complete SDK DataFile is cloned.
struct FrozenScopedDataFileProjection {
    stats: ScopedDataFileProjection,
    manifest: Arc<IcebergDataFileMetadata>,
}
impl ObservedDataFileProjection for FrozenScopedDataFileProjection {
    type File = IcebergReadFile;
    fn capture(
        df: &DataFile,
        names: &HashMap<i32, String>,
        capture: Option<&CaptureScope<'_>>,
    ) -> Result<Self, ReadFailure> {
        let stats = ScopedDataFileProjection::capture(df, names, capture)?;

        // Rebuild insert-only maps from the exact original pairs. This gives a
        // exact owned copy from their known lengths even if the SDK input
        // maps retained spare buckets or tombstones from prior construction.
        let counts = |map: &HashMap<i32, u64>| -> Result<HashMap<i32, u64>, ReadFailure> {
            let mut output = HashMap::with_capacity(map.len());
            for (&id, &value) in map {
                check_scoped_active(capture)?;
                output.insert(id, value);
            }
            Ok(output)
        };
        let bounds = |map: &HashMap<i32,crate::iceberg::spec::Datum>| -> Result<HashMap<i32,crate::iceberg::spec::Datum>,ReadFailure> {
            let mut output = HashMap::with_capacity(map.len());
            for (&id,value) in map { check_scoped_active(capture)?; output.insert(id,value.clone()); }
            Ok(output)
        };
        let manifest = Arc::new(IcebergDataFileMetadata {
            file_format: df.file_format(),
            split_offsets: df.split_offsets().unwrap_or_default().to_vec(),
            key_metadata: df.key_metadata().unwrap_or_default().to_vec(),
            value_counts: counts(df.value_counts())?,
            null_value_counts: counts(df.null_value_counts())?,
            nan_value_counts: counts(df.nan_value_counts())?,
            lower_bounds: bounds(df.lower_bounds())?,
            upper_bounds: bounds(df.upper_bounds())?,
        });
        check_scoped_active(capture)?;
        Ok(Self { stats, manifest })
    }
    fn into_file(
        self,
        facts: FinalReadFileFacts,
        names: &HashMap<i32, String>,
    ) -> Result<Self::File, String> {
        let file = self.stats.into_file(facts, names)?;
        Ok(IcebergReadFile {
            path: file.path,
            size: file.size,
            record_count: file.record_count,
            column_stats: file.column_stats,
            partition_spec_id: file.partition_spec_id,
            partition_key: file.partition_key,
            partition_values: file.partition_values,
            manifest_path: file.manifest_path,
            first_row_id: file.first_row_id,
            data_sequence_number: file.data_sequence_number,
            added_snapshot_id: file.added_snapshot_id,
            manifest: self.manifest,
            deletes: file.deletes,
        })
    }
}

fn observed_data_sequence(entry: &BoundEntry<'_>, format_version: FormatVersion) -> EntrySequence {
    EntrySequence {
        format_version,
        status: entry.raw.status,
        data_sequence: entry.sequences.data_sequence,
        manifest_sequence: entry.source.descriptor.sequence_number,
    }
}

/// Preserve the raw observation until duplicate and applicability checks close it.
pub(crate) fn observed_raw_delete_entry(
    entry: &BoundEntry<'_>,
    format_version: FormatVersion,
    schema: &Schema,
    partition: TypedPartition,
    metrics: FileMetrics,
) -> Result<RawDeleteEntry, String> {
    observed_raw_delete_entry_for_projection(
        entry,
        format_version,
        schema,
        None,
        partition,
        metrics,
    )
    .map_err(|e| e.into_connector().message().to_owned())
}

fn observed_raw_delete_entry_for_projection(
    entry: &BoundEntry<'_>,
    format_version: FormatVersion,
    schema: &Schema,
    projection: Option<(&TableMetadata, Option<&Schema>)>,
    partition: TypedPartition,
    metrics: FileMetrics,
) -> Result<RawDeleteEntry, ReadFailure> {
    let df = entry.raw.data_file();
    i64::try_from(df.file_size_in_bytes())
        .map_err(|_| format!("delete file size is unrepresentable: {}", df.file_path()))?;
    i64::try_from(df.record_count())
        .map_err(|_| format!("delete record count is unrepresentable: {}", df.file_path()))?;

    let (address, kind) = match (df.content_type(), df.file_format()) {
        (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
            let offset = df
                .content_offset()
                .ok_or_else(|| format!("Puffin DV {} missing content_offset", df.file_path()))?;
            let size = df.content_size_in_bytes().ok_or_else(|| {
                format!("Puffin DV {} missing content_size_in_bytes", df.file_path())
            })?;
            let target = df.referenced_data_file().ok_or_else(|| {
                format!("Puffin DV {} missing referenced_data_file", df.file_path())
            })?;
            (
                DeleteContentAddress::puffin(df.file_path(), offset, size, df.file_size_in_bytes()),
                DeleteKind::DeletionVector {
                    exact_target: target.into(),
                },
            )
        }
        (DataContentType::PositionDeletes, DataFileFormat::Parquet) => (
            DeleteContentAddress::file(df.file_path()),
            DeleteKind::Position {
                exact_target: df.referenced_data_file().map(Arc::from),
            },
        ),
        (DataContentType::EqualityDeletes, DataFileFormat::Parquet) => {
            let ids = df.equality_ids().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    format!("equality delete {} missing equality_ids", df.file_path()),
                )
            })?;
            let (binding, _) = EqualityFieldGroup::binding_schema(
                ids.iter().copied(),
                schema,
                projection.and_then(|(_, endpoint)| endpoint),
            );
            let fields = crate::schema_capability::bind_external_equality_group(
                &ids,
                binding,
                projection.map(|(metadata, _)| metadata),
            )?;
            (
                DeleteContentAddress::file(df.file_path()),
                DeleteKind::Equality(fields),
            )
        }
        _ => {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!(
                    "unsupported Iceberg delete format {:?}: {}",
                    df.file_format(),
                    df.file_path()
                ),
            )
            .into());
        }
    };
    if df.key_metadata().is_some_and(|k| !k.is_empty()) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!(
                "Iceberg encrypted delete file {} is unsupported",
                df.file_path()
            ),
        )
        .into());
    }
    Ok(RawDeleteEntry {
        added_snapshot_id: entry.added_snapshot_id(),
        sequence: observed_data_sequence(entry, format_version),
        file: RawDeleteFile {
            address: address.map_err(|e| e.to_string())?,
            kind,
            partition,
            read: DeleteReadFacts {
                format: df.file_format().into(),
                file_size: df.file_size_in_bytes(),
                record_count: df.record_count(),
                key_metadata: Arc::from(df.key_metadata().unwrap_or_default()),
            },
            metrics,
        },
    })
}

fn manifest_metrics_checked(
    df: &DataFile,
    schema: &Schema,
    capture: Option<&CaptureScope<'_>>,
) -> Result<FileMetrics, ReadFailure> {
    manifest_metrics_for_metadata(df, schema, || check_scoped_active(capture))
}

/// The same manifest metric binding under the caller's original control owner.
pub(crate) fn manifest_metrics_for_metadata<E>(
    df: &DataFile,
    schema: &Schema,
    mut active: impl FnMut() -> Result<(), E>,
) -> Result<FileMetrics, E> {
    let mut ids = Vec::with_capacity(
        owned_backing::manifest_metric_slots(df).expect("live metric map lengths fit in usize"),
    );
    for id in df
        .value_counts()
        .keys()
        .chain(df.null_value_counts().keys())
        .chain(df.nan_value_counts().keys())
        .chain(df.lower_bounds().keys())
        .chain(df.upper_bounds().keys())
    {
        active()?;
        ids.push(*id);
    }
    ids.sort_unstable();
    ids.dedup();
    let mut fields = Vec::with_capacity(ids.len());
    for id in ids {
        active()?;
        let value_type = match id {
            POSITION_FILE_PATH_FIELD_ID
                if df.content_type() == DataContentType::PositionDeletes =>
            {
                Some(PrimitiveType::String)
            }
            i if i == POSITION_FILE_PATH_FIELD_ID - 1
                && df.content_type() == DataContentType::PositionDeletes =>
            {
                Some(PrimitiveType::Long)
            }
            _ => schema
                .field_by_id(id)
                .and_then(|f| match f.field_type.as_ref() {
                    Type::Primitive(p) => Some(p.clone()),
                    _ => None,
                }),
        };
        let Some(resolved_type) = value_type else {
            continue;
        };
        let trusted = crate::manifest::scan_pruning::bounds_describe_read_values(
            &resolved_type,
            Some(df.file_format()),
        );
        fields.push((
            id,
            FieldMetrics {
                resolved_type,
                value_count: df.value_counts().get(&id).copied(),
                null_count: df.null_value_counts().get(&id).copied(),
                nan_count: df.nan_value_counts().get(&id).copied(),
                lower_bound: df.lower_bounds().get(&id).filter(|_| trusted).cloned(),
                upper_bound: df.upper_bounds().get(&id).filter(|_| trusted).cloned(),
            }
            .bind_bounds(),
        ));
    }
    active()?;
    let metrics = FileMetrics::from_ordered(fields, &mut active)?;
    active()?;
    Ok(metrics)
}

fn column_stats(
    df: &DataFile,
    field_id_to_name: &HashMap<i32, String>,
) -> Option<HashMap<String, IcebergColumnStats>> {
    column_stats_checked(df, field_id_to_name, None)
        .unwrap_or_else(|_| unreachable!("ordinary stats has no fallible scope"))
}
fn column_stats_checked(
    df: &DataFile,
    field_id_to_name: &HashMap<i32, String>,
    capture: Option<&CaptureScope<'_>>,
) -> Result<Option<HashMap<String, IcebergColumnStats>>, ReadFailure> {
    let null_counts = df.null_value_counts();
    let value_counts = df.value_counts();
    let col_sizes = df.column_sizes();
    let lower = df.lower_bounds();
    let upper = df.upper_bounds();
    let has_any_stats = !null_counts.is_empty()
        || !value_counts.is_empty()
        || !col_sizes.is_empty()
        || !lower.is_empty()
        || !upper.is_empty();

    if has_any_stats {
        let mut all_ids = std::collections::HashSet::new();
        for id in null_counts
            .keys()
            .chain(value_counts.keys())
            .chain(col_sizes.keys())
            .chain(lower.keys())
            .chain(upper.keys())
        {
            check_scoped_active(capture)?;
            all_ids.insert(*id);
        }

        let mut stats_map = HashMap::new();
        for &field_id in &all_ids {
            check_scoped_active(capture)?;
            if let Some(column_name) = field_id_to_name.get(&field_id) {
                let lower_bound = lower
                    .get(&field_id)
                    .and_then(|datum| datum.to_bytes().ok())
                    .map(|bytes| bytes.to_vec());
                let upper_bound = upper
                    .get(&field_id)
                    .and_then(|datum| datum.to_bytes().ok())
                    .map(|bytes| bytes.to_vec());
                stats_map.insert(
                    column_name.clone(),
                    IcebergColumnStats {
                        field_id: Some(field_id),
                        null_count: null_counts
                            .get(&field_id)
                            .and_then(|&value| i64::try_from(value).ok()),
                        value_count: value_counts
                            .get(&field_id)
                            .map(|&value| i64::try_from(value).unwrap_or(i64::MAX)),
                        column_size: col_sizes
                            .get(&field_id)
                            .map(|&value| i64::try_from(value).unwrap_or(i64::MAX)),
                        lower_bound,
                        upper_bound,
                    },
                );
            }
        }
        Ok(Some(stats_map))
    } else {
        Ok(None)
    }
}

fn read_snapshot_error(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message.into())
        .with_retryable_before_progress()
}

fn check_read_control(
    control: Option<&dyn novarocks_connector_api::connector::ConnectorOperationControl>,
) -> Result<(), ReadFailure> {
    if let Some(control) = control {
        control
            .check_active()
            .map_err(|cause| ReadFailure::Original(cause.into()))?;
    }
    Ok(())
}

pub async fn build_current_read_snapshot(
    table: &Table,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    match table.metadata().current_snapshot() {
        Some(snapshot) => build_read_snapshot_at(table, snapshot.snapshot_id()).await,
        None => Ok(IcebergReadSnapshot {
            snapshot_id: None,
            files: Vec::new(),
        }),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::delete_semantics::{DeleteContentAddress, PositionSource, StatisticsDecision};
    use crate::iceberg::io::FileIO;
    use crate::iceberg::spec::{
        DataFileBuilder, FormatVersion, ManifestListWriter, ManifestWriterBuilder, NestedField,
        Operation, PartitionSpec, Snapshot, SortOrder, Summary, TableMetadataBuilder, Transform,
    };
    use novarocks_connector_types::TupleDomain;

    #[test]
    fn read_control_keeps_original_typed_fact_instead_of_semantic_text() {
        use novarocks_connector_api::connector::{
            ConnectorOperationControl, ConnectorScopedBeginCause,
        };
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_failure_types::{FailureFact, FailureProjection, SharedFailureCause};
        use novarocks_scalar_types::CompileControlError;
        #[derive(Debug)]
        struct CallerData;
        impl std::fmt::Display for CallerData {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("caller source Display must not run");
            }
        }
        impl std::error::Error for CallerData {}
        impl FailureProjection for CallerData {
            fn failure_fact(&self) -> FailureFact {
                ConnectorErrorKind::CorruptData.failure_fact()
            }
        }
        struct Refused(ConnectorError);
        impl ConnectorOperationControl for Refused {
            fn check_active(&self) -> Result<(), ConnectorError> {
                Err(self.0.clone())
            }
        }
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::Source(SharedFailureCause::from_static_detail(
                CallerData,
                "safe caller data refusal",
            )),
        ] {
            let original = ConnectorError::compile_interruption(control);
            let checker = Refused(original.clone());
            let failure = check_read_control(Some(&checker)).unwrap_err();
            let ConnectorScopedBeginCause::Connector(actual) = failure.into_cause() else {
                panic!("the original connector error must survive the read boundary");
            };
            assert_eq!(actual.failure_fact(), original.failure_fact());
            assert_eq!(actual, original);
        }
    }

    pub(crate) fn file(path: &str, content: DataContentType, partition: Struct) -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .file_path(path.to_string())
            .content(content)
            .file_format(DataFileFormat::Parquet)
            .partition(partition)
            .record_count(10)
            .file_size_in_bytes(1024);
        builder
    }
    fn data(path: &str) -> DataFile {
        file(path, DataContentType::Data, Struct::empty())
            .build()
            .unwrap()
    }
    fn position(path: &str, target: &str) -> DataFile {
        file(path, DataContentType::PositionDeletes, Struct::empty())
            .referenced_data_file(Some(target.to_string()))
            .build()
            .unwrap()
    }
    fn equality(path: &str) -> DataFile {
        file(path, DataContentType::EqualityDeletes, Struct::empty())
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap()
    }
    #[tokio::test]
    async fn external_float_equality_descriptors_are_permanent_data_errors() {
        for ty in [PrimitiveType::Float, PrimitiveType::Double] {
            let schema = Schema::builder()
                .with_fields([
                    NestedField::optional(1, "price", Type::Primitive(ty.clone())).into(),
                ])
                .build()
                .unwrap();
            let table = table_with_schema_and_delete_spec(
                vec![vec![(data("a"), 4)], vec![(equality("del"), 5)]],
                None,
                false,
                false,
                schema,
                Transform::Identity,
            )
            .await;
            let error = build_read_snapshot_at(&table, 77).await.unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::CorruptData, "{error}");
            assert!(!error.retryable_before_progress());
            assert!(
                error
                    .message()
                    .contains(&format!("field ID 1 has invalid key type {ty}")),
                "{error}"
            );
        }
    }
    pub(super) fn dv(path: &str, target: &str, offset: i64, count: u64) -> DataFile {
        file(path, DataContentType::PositionDeletes, Struct::empty())
            .file_format(DataFileFormat::Puffin)
            .record_count(count)
            .referenced_data_file(Some(target.to_string()))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(32))
            .build()
            .unwrap()
    }

    pub(crate) async fn table(
        manifests: Vec<Vec<(DataFile, i64)>>,
        repeat: Option<usize>,
        partitioned: bool,
    ) -> Table {
        table_with_delete_spec(manifests, repeat, partitioned, false).await
    }

    async fn table_with_delete_spec(
        manifests: Vec<Vec<(DataFile, i64)>>,
        repeat: Option<usize>,
        partitioned: bool,
        separate_delete_spec: bool,
    ) -> Table {
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "region",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        table_with_schema_and_delete_spec(
            manifests,
            repeat,
            partitioned,
            separate_delete_spec,
            schema,
            Transform::Identity,
        )
        .await
    }

    pub(crate) async fn table_with_schema_and_delete_spec(
        manifests: Vec<Vec<(DataFile, i64)>>,
        repeat: Option<usize>,
        partitioned: bool,
        separate_delete_spec: bool,
        schema: Schema,
        partition_transform: Transform,
    ) -> Table {
        let spec = if partitioned {
            PartitionSpec::builder(Arc::new(schema.clone()))
                .with_spec_id(0)
                .add_partition_field("region", "region_part", partition_transform)
                .unwrap()
                .build()
                .unwrap()
        } else {
            PartitionSpec::unpartition_spec()
        };
        let metadata = TableMetadataBuilder::new(
            schema,
            spec.into_unbound(),
            SortOrder::unsorted_order(),
            "memory:///table".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let metadata = if separate_delete_spec {
            let spec = PartitionSpec::builder(metadata.current_schema().clone())
                .add_partition_field("region", "region_prefix", Transform::Truncate(2))
                .unwrap()
                .build()
                .unwrap();
            metadata
                .into_builder(None)
                .add_partition_spec(spec.into_unbound())
                .unwrap()
                .build()
                .unwrap()
                .metadata
        } else {
            metadata
        };
        let manifests = manifests
            .into_iter()
            .map(|entries| {
                let separate =
                    separate_delete_spec && entries[0].0.content_type() != DataContentType::Data;
                (i32::from(separate), entries)
            })
            .collect();
        table_with_manifests(metadata, manifests, repeat).await
    }

    /// Publish one snapshot whose manifests are written with the named specs.
    pub(crate) async fn table_with_manifests(
        metadata: TableMetadata,
        manifests: Vec<(i32, Vec<(DataFile, i64)>)>,
        repeat: Option<usize>,
    ) -> Table {
        let io = FileIO::new_with_memory();
        let mut manifest_files = Vec::new();
        for (i, (spec_id, entries)) in manifests.into_iter().enumerate() {
            let spec = metadata.partition_spec_by_id(spec_id).unwrap();
            let builder = ManifestWriterBuilder::new(
                io.new_output(format!("memory:///manifest-{i}.avro"))
                    .unwrap(),
                Some(77),
                metadata.current_schema().clone(),
                spec.as_ref().clone(),
            );
            let mut writer = if entries[0].0.content_type() == DataContentType::Data {
                builder.build_v3_data()
            } else {
                builder.build_v3_deletes()
            };
            for (file, sequence) in entries {
                writer.add_file(file, sequence).unwrap();
            }
            manifest_files.push(writer.write_manifest_file().await.unwrap());
        }
        if let Some(i) = repeat {
            manifest_files.push(manifest_files[i].clone());
        }
        let list_path = "memory:///list.avro";
        let mut list = ManifestListWriter::v3(
            io.new_output(list_path).unwrap().writer().await.unwrap(),
            77,
            None,
            7,
            Some(0),
        );
        list.add_manifests(manifest_files.into_iter()).unwrap();
        let added_rows = list.next_row_id().unwrap();
        list.close().await.unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(77)
            .with_parent_snapshot_id(None)
            .with_sequence_number(7)
            .with_timestamp_ms(metadata.last_updated_ms())
            .with_manifest_list(list_path.to_string())
            .with_summary(Summary {
                operation: Operation::Overwrite,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema_id())
            .with_row_range(0, added_rows)
            .build();
        let metadata = metadata
            .into_builder(None)
            .add_snapshot(snapshot)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        Table::builder()
            .runtime(crate::iceberg::Runtime::try_current().expect("test runtime"))
            .file_io(io)
            .metadata(metadata)
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
            .disable_cache()
            .build()
            .unwrap()
    }

    fn with_metadata(table: &Table, metadata: TableMetadata) -> Table {
        Table::builder()
            .runtime(crate::iceberg::Runtime::try_current().expect("test runtime"))
            .file_io(table.file_io().clone())
            .metadata(metadata)
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
            .disable_cache()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn prepared_list_uses_data_specs_and_never_reopens_the_list() {
        let data_file = file(
            "partitioned",
            DataContentType::Data,
            Struct::from_iter([Some(Literal::string("apple"))]),
        )
        .build()
        .unwrap();
        let delete_file = file(
            "equality",
            DataContentType::EqualityDeletes,
            Struct::from_iter([Some(Literal::string("ap"))]),
        )
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap();
        let evolved = table_with_delete_spec(
            vec![vec![(data_file, 5)], vec![(delete_file, 4)]],
            None,
            true,
            true,
        )
        .await;
        assert_eq!(evolved.metadata().partition_specs_iter().len(), 2);
        let partitioned = PreparedReadManifestList::prepare(&evolved, 77, None)
            .await
            .unwrap();
        assert_eq!(
            partitioned.spec_ids(),
            &[evolved.metadata().default_partition_spec_id()]
        );

        use crate::typed_read::{
            IcebergColumnHandle, IcebergTableHandle, IcebergTableHandleParams,
        };
        use novarocks_connector_api::connector::read_stack::SchemaTableName;
        use novarocks_connector_types::{ConnectorValue, Constraint, Domain, TupleDomain};
        let metadata = evolved.metadata();
        let schema = metadata.current_schema();
        let default = metadata.default_partition_spec_id();
        let base = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            snapshot_id: Some(77),
            read_domain: Some(mint_read_domain(metadata, 77, schema).unwrap()),
            table_schema_json: serde_json::to_string(schema).unwrap(),
            spec_id: Some(default),
            partition_spec_jsons: metadata
                .partition_specs_iter()
                .map(|spec| (spec.spec_id(), serde_json::to_string(spec).unwrap()))
                .collect(),
            format_version: 3,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: Default::default(),
            name_mapping_json: None,
            table_location: metadata.location().into(),
            storage_properties: Default::default(),
            pinned_data_files: None,
        })
        .unwrap();
        let region = IcebergColumnHandle::base_column_of(schema, 2).unwrap();
        let offer = Constraint::of_summary(
            TupleDomain::with_column_domains(BTreeMap::from([(
                region,
                Domain::single_value(ConnectorValue::Varchar(Arc::from("apple"))).unwrap(),
            )]))
            .unwrap(),
        );
        assert!(
            !base
                .apply_filter(&offer)
                .unwrap()
                .remaining_filter()
                .is_all()
        );
        let with_list = base
            .with_prepared_manifest_list(Some(partitioned), None)
            .unwrap();
        let filtered = with_list.apply_filter(&offer).unwrap();
        assert!(filtered.remaining_filter().is_all());
        let worker = IcebergTableHandle::from_proto(&filtered.handle().to_proto()).unwrap();
        assert!(worker.prepared_manifest_list().is_none());
        assert_eq!(
            worker.enforced_predicate(),
            filtered.handle().enforced_predicate()
        );

        let (table, _) = descriptor_context_table().await;
        let metadata = table.metadata();
        let prepared = PreparedReadManifestList::prepare(&table, 77, None)
            .await
            .unwrap();
        let domain = mint_read_domain(metadata, 77, metadata.current_schema()).unwrap();
        table
            .file_io()
            .delete(metadata.snapshot_by_id(77).unwrap().manifest_list())
            .await
            .unwrap();
        assert!(
            build_read_snapshot_in_domain(&table, domain.clone(), ObservationSource::Control(None))
                .await
                .is_err()
        );
        let snapshot = build_read_snapshot_with_prepared_list(
            &table,
            domain,
            ObservationSource::Control(None),
            Some(&prepared),
        )
        .await
        .unwrap();
        assert_eq!(snapshot.files.len(), 1);
        assert_eq!(snapshot.files[0].path, "a");

        let foreign_domain =
            mint_read_domain(evolved.metadata(), 77, evolved.metadata().current_schema()).unwrap();
        let error = build_read_snapshot_with_prepared_list(
            &evolved,
            foreign_domain,
            ObservationSource::Control(None),
            Some(&prepared),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[tokio::test]
    async fn prepared_list_ignores_old_spec_only_when_its_live_counts_are_both_zero() {
        let io = FileIO::new_with_memory();
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "p",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .unwrap();
        let builder = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///c6".to_owned(),
            FormatVersion::V1,
            HashMap::new(),
        )
        .unwrap();
        let metadata = builder.build().unwrap().metadata;
        let old_spec_id = metadata.default_partition_spec_id();
        let identity = PartitionSpec::builder(metadata.current_schema().clone())
            .add_partition_field("p", "p_part", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let list_path = "memory:///c6-list.avro";
        let metadata = metadata
            .into_builder(None)
            .add_partition_spec(identity.into_unbound())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let snapshot = Snapshot::builder()
            .with_snapshot_id(77)
            .with_parent_snapshot_id(None)
            .with_sequence_number(0)
            .with_timestamp_ms(metadata.last_updated_ms())
            .with_manifest_list(list_path.to_owned())
            .with_summary(Summary {
                operation: Operation::Replace,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema_id())
            .build();
        let metadata = metadata
            .into_builder(None)
            .add_snapshot(snapshot)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let old_spec = metadata.partition_spec_by_id(old_spec_id).unwrap();
        let current_spec_id = metadata.default_partition_spec_id();
        assert_ne!(old_spec_id, current_spec_id);
        let mut old_manifest = ManifestWriterBuilder::new(
            io.new_output("memory:///c6-old.avro").unwrap(),
            Some(77),
            metadata.current_schema().clone(),
            old_spec.as_ref().clone(),
        )
        .build_v1();
        old_manifest
            .add_delete_file(data("removed"), 0, Some(0))
            .unwrap();
        let old_descriptor = old_manifest.write_manifest_file().await.unwrap();
        assert_eq!(old_descriptor.added_files_count, Some(0));
        assert_eq!(old_descriptor.existing_files_count, Some(0));
        assert_eq!(old_descriptor.deleted_files_count, Some(1));

        let mut current_manifest = ManifestWriterBuilder::new(
            io.new_output("memory:///c6-current.avro").unwrap(),
            Some(77),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v1();
        let live = file(
            "live",
            DataContentType::Data,
            Struct::from_iter([Some(Literal::int(10))]),
        )
        .build()
        .unwrap();
        current_manifest.add_file(live, 0).unwrap();
        let current_descriptor = current_manifest.write_manifest_file().await.unwrap();
        let table = Table::builder()
            .runtime(crate::iceberg::Runtime::try_current().unwrap())
            .file_io(io.clone())
            .metadata(metadata)
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
            .disable_cache()
            .build()
            .unwrap();
        for (added, existing) in [(Some(0), Some(0)), (None, Some(0)), (Some(0), None)] {
            let old_descriptor = ManifestFile {
                added_files_count: added,
                existing_files_count: existing,
                ..old_descriptor.clone()
            };
            let mut writer = ManifestListWriter::v1(
                io.new_output(list_path).unwrap().writer().await.unwrap(),
                77,
                None,
            );
            writer
                .add_manifests([old_descriptor, current_descriptor.clone()].into_iter())
                .unwrap();
            writer.close().await.unwrap();

            let prepared = PreparedReadManifestList::prepare(&table, 77, None)
                .await
                .unwrap();
            assert_eq!(prepared.data_spec_ids(), &[old_spec_id, current_spec_id]);
            if added.is_some() && existing.is_some() {
                assert_eq!(prepared.spec_ids(), &[current_spec_id]);
            } else {
                assert_eq!(prepared.spec_ids(), &[old_spec_id, current_spec_id]);
            }
            assert_eq!(prepared.entries.entries().len(), 2);
        }
    }

    #[tokio::test]
    async fn original_delete_probe_and_matching_read_share_one_manifest_list() {
        use crate::typed_read::table_handle::OriginalDeleteFilter;

        use novarocks_resource_api::stop::StopSource;

        let (table, _) = descriptor_context_table().await;
        let stop = StopSource::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let probe = context.request_scope_extension_or_insert_with(OriginalDeleteFilter::default);
        let first = probe
            .prepare_manifest_list(&table, 77, &context)
            .await
            .unwrap();
        let manifest_list = table.metadata().snapshot_by_id(77).unwrap().manifest_list();
        table.file_io().delete(manifest_list).await.unwrap();
        drop(probe);

        let matching = context.clone();
        let observation =
            matching.request_scope_extension_or_insert_with(OriginalDeleteFilter::default);
        let reused = observation
            .prepare_manifest_list(&table, 77, &matching)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &reused));
        let error = observation
            .prepare_manifest_list(&table, 78, &matching)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(
            OriginalDeleteFilter::default()
                .prepare_manifest_list(&table, 77, &context)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn avro_historical_snapshot_ignores_query_absence_of_unused_future_spec_source() {
        let original = table(vec![vec![(data("a"), 5)]], None, false).await;
        let mut fields = original
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .to_vec();
        fields.push(Arc::new(NestedField::optional(
            3,
            "future",
            Type::Primitive(PrimitiveType::Int),
        )));
        let future_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(fields)
            .build()
            .unwrap();
        let future_spec = PartitionSpec::builder(Arc::new(future_schema.clone()))
            .add_partition_field("future", "future_partition", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let metadata = original
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(future_schema)
            .unwrap()
            .add_partition_spec(future_spec.into_unbound())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let evolved = with_metadata(&original, metadata);
        let read = build_read_snapshot_at(&evolved, 77).await.unwrap();
        assert_eq!(read.files.len(), 1);
        assert_eq!(read.files[0].path, "a");
        let domain = read.files[0].read_domain();
        assert!(domain.endpoint().schema().unwrap().field_by_id(3).is_none());
        assert_eq!(
            domain.endpoint().partition_type(1).unwrap().fields()[0]
                .field_type
                .as_ref(),
            &Type::Primitive(PrimitiveType::Int)
        );
        let dto = crate::typed_read::split::encode_read_domain(domain);
        assert_eq!(
            crate::typed_read::split::decode_read_domain(&dto).unwrap(),
            *domain
        );
        let mut absent = dto;
        absent.partition_type_jsons.clear();
        assert!(crate::typed_read::split::decode_read_domain(&absent).is_err());
    }

    #[tokio::test]
    async fn avro_dropped_partition_source_keeps_historical_type_and_promotes_old_tuple() {
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "region",
                    Type::Primitive(PrimitiveType::Int),
                )),
            ])
            .build()
            .unwrap();
        let physical = file(
            "old-int-data",
            DataContentType::Data,
            Struct::from_iter([Some(Literal::int(-7))]),
        )
        .build()
        .unwrap();
        let original = table_with_schema_and_delete_spec(
            vec![vec![(physical, 5)]],
            None,
            true,
            false,
            schema,
            Transform::Identity,
        )
        .await;
        let promoted = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "region",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .unwrap();
        let dropped = Schema::builder()
            .with_schema_id(2)
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let metadata = original
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(promoted)
            .unwrap()
            .add_partition_spec(PartitionSpec::unpartition_spec().into_unbound())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .add_current_schema(dropped)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let next = Snapshot::builder()
            .with_snapshot_id(78)
            .with_parent_snapshot_id(Some(77))
            .with_sequence_number(8)
            .with_timestamp_ms(metadata.last_updated_ms())
            .with_manifest_list(
                original
                    .metadata()
                    .snapshot_by_id(77)
                    .unwrap()
                    .manifest_list()
                    .to_string(),
            )
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema_id())
            .with_row_range(metadata.next_row_id(), 0)
            .build();
        let metadata = metadata
            .into_builder(None)
            .add_snapshot(next)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let encoded = serde_json::to_string(&metadata).unwrap();
        let evolved = with_metadata(&original, metadata);
        let read = build_read_snapshot_at(&evolved, 78).await.unwrap();
        let domain = read.files[0].read_domain();
        assert!(domain.endpoint().schema().unwrap().field_by_id(2).is_none());
        assert_eq!(
            read.files[0].partition_values.as_ref().unwrap(),
            &Struct::from_iter([Some(Literal::long(-7))])
        );
        assert_eq!(
            read.files[0]
                .logical_delete_set()
                .data()
                .partition()
                .values(),
            &[Some(crate::delete_semantics::CanonicalScalar::Long(-7))]
        );
        for _ in 0..16 {
            let metadata: TableMetadata = serde_json::from_str(&encoded).unwrap();
            let rebuilt = mint_read_domain(&metadata, 78, metadata.current_schema()).unwrap();
            assert_eq!(rebuilt.endpoint(), domain.endpoint());
        }
        let dto = crate::typed_read::split::encode_read_domain(domain);
        let decoded = crate::typed_read::split::decode_read_domain(&dto).unwrap();
        assert_eq!(&decoded, domain);
        // Exercise real FE split production and BE admission with the Avro facts.
        use crate::typed_read::delete_manager::{
            DeleteDomainBindings, DeleteEvaluationMode, DeleteManager,
        };
        use crate::typed_read::split_enumerator::{
            IcebergPlannedDataFile, IcebergSplitEnumerator, IcebergSplitEnumeratorOptions,
        };
        use crate::typed_read::table_handle::{IcebergTableHandle, IcebergTableHandleParams};
        use novarocks_connector_api::connector::read_stack::{
            ConnectorSplitEnumerator, DynamicFilterSnapshot, SchemaTableName,
        };
        let mut params = IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            snapshot_id: Some(78),
            read_domain: Some(domain.clone()),
            table_schema_json: domain.endpoint().schema_json().to_string(),
            spec_id: Some(evolved.metadata().default_partition_spec_id()),
            partition_spec_jsons: domain
                .endpoint()
                .partition_spec_jsons()
                .iter()
                .map(|(id, json)| (*id, json.to_string()))
                .collect(),
            format_version: 3,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: Default::default(),
            name_mapping_json: None,
            table_location: "memory:///table".to_owned(),
            storage_properties: Default::default(),
            pinned_data_files: None,
        };
        let handle = IcebergTableHandle::try_new(params.clone()).unwrap();
        let planned = IcebergPlannedDataFile {
            read_file: read.files[0].clone(),
            file_format: crate::typed_read::split::IcebergFileFormat::Parquet,
            split_offsets: Vec::new(),
            key_metadata: Vec::new(),
            file_statistics_domain: TupleDomain::all(),
            decryption_data: None,
        };
        let mut source = IcebergSplitEnumerator::try_new(
            &handle,
            vec![planned],
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .unwrap();
        let splits = source
            .next_batch(8, &DynamicFilterSnapshot::all_complete())
            .unwrap()
            .into_splits();
        assert_eq!(splits.len(), 1);
        assert!(
            DeleteManager::preview_hidden_columns(
                &splits[0],
                &domain.endpoint().schema().unwrap(),
                &DeleteDomainBindings::Single(domain.clone()),
                &DeleteEvaluationMode::ExcludeDeleted
            )
            .unwrap()
            .is_empty()
        );
        params.snapshot_id = None;
        params.read_domain = None;
        let empty = IcebergTableHandle::try_new(params).unwrap();
        let empty = IcebergSplitEnumerator::try_new(
            &empty,
            Vec::new(),
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .unwrap();
        assert!(empty.is_finished());
        let spec: PartitionSpec =
            serde_json::from_str(&domain.endpoint().partition_spec_jsons()[&0]).unwrap();
        let stored_type = decoded.endpoint().partition_type(0).unwrap();
        let tuple = crate::delete_semantics::decode_partition_data_json_with_type(
            &spec,
            &stored_type,
            &read.files[0]
                .logical_delete_set()
                .data()
                .partition()
                .to_json_string(),
        )
        .unwrap();
        assert_eq!(tuple, Struct::from_iter([Some(Literal::long(-7))]));
        let mut missing: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        for schema in missing["schemas"].as_array_mut().unwrap() {
            schema["fields"]
                .as_array_mut()
                .unwrap()
                .retain(|field| field["id"] != 2);
        }
        let missing: TableMetadata = serde_json::from_value(missing).unwrap();
        assert!(
            mint_read_domain(&missing, 78, missing.current_schema())
                .unwrap_err()
                .contains("no retained schema type evidence")
        );
        let mut incompatible: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        let historical_schema = incompatible["schemas"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|schema| schema["schema-id"] == 0)
            .unwrap();
        historical_schema["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|field| field["id"] == 2)
            .unwrap()["type"] = serde_json::json!("string");
        let incompatible: TableMetadata = serde_json::from_value(incompatible).unwrap();
        assert!(
            mint_read_domain(&incompatible, 78, incompatible.current_schema())
                .unwrap_err()
                .contains("incompatible retained types")
        );
    }

    #[tokio::test]
    async fn avro_historical_date_partition_survives_later_legal_v3_timestamp_schema() {
        let schema = |ty| {
            Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(2, "region", Type::Primitive(ty))),
                ])
                .build()
                .unwrap()
        };
        let old = file(
            "old-date-data",
            DataContentType::Data,
            Struct::from_iter([Some(Literal::int(-7))]),
        )
        .build()
        .unwrap();
        let original = table_with_schema_and_delete_spec(
            vec![vec![(old, 5)]],
            None,
            true,
            false,
            schema(PrimitiveType::Date),
            Transform::Day,
        )
        .await;
        for future_type in [PrimitiveType::Timestamp, PrimitiveType::TimestampNs] {
            // day(date) and day(timestamp) retain the same stored day value.
            let future_schema = schema(future_type);
            let future_hour_spec = PartitionSpec::builder(Arc::new(future_schema.clone()))
                .add_partition_field("region", "future_hour", Transform::Hour)
                .unwrap()
                .build()
                .unwrap();
            let metadata = original
                .metadata()
                .clone()
                .into_builder(None)
                .add_current_schema(future_schema)
                .unwrap()
                .add_partition_spec(future_hour_spec.into_unbound())
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            let evolved = with_metadata(&original, metadata);
            let read = build_read_snapshot_at(&evolved, 77).await.unwrap();
            assert_eq!(
                read.files[0]
                    .read_domain()
                    .endpoint()
                    .partition_type(1)
                    .unwrap()
                    .fields()[0]
                    .field_type
                    .as_ref(),
                &Type::Primitive(PrimitiveType::Int)
            );
            let wire = crate::typed_read::split::encode_read_domain(read.files[0].read_domain());
            assert_eq!(
                crate::typed_read::split::decode_read_domain(&wire).unwrap(),
                *read.files[0].read_domain()
            );
            assert_eq!(
                read.files[0].partition_values.as_ref().unwrap(),
                &Struct::from_iter([Some(Literal::int(-7))])
            );
            assert_eq!(
                read.files[0]
                    .read_domain()
                    .endpoint()
                    .schema()
                    .unwrap()
                    .field_by_id(2)
                    .unwrap()
                    .field_type
                    .as_ref(),
                &Type::Primitive(PrimitiveType::Date)
            );
        }
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V2,
                &PrimitiveType::Date,
                &PrimitiveType::Timestamp
            ),
            None
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Date,
                &PrimitiveType::Timestamptz
            ),
            None
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Date,
                &PrimitiveType::TimestamptzNs
            ),
            None
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Timestamp,
                &PrimitiveType::TimestampNs
            ),
            None
        );
    }

    #[test]
    fn partition_history_join_is_commutative_and_rejects_unproven_type_changes() {
        assert_eq!(
            legal_partition_type_join(FormatVersion::V3, &PrimitiveType::Int, &PrimitiveType::Long),
            Some(PrimitiveType::Long)
        );
        assert_eq!(
            legal_partition_type_join(FormatVersion::V3, &PrimitiveType::Long, &PrimitiveType::Int),
            Some(PrimitiveType::Long)
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Float,
                &PrimitiveType::Double
            ),
            Some(PrimitiveType::Double)
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Int,
                &PrimitiveType::String
            ),
            None
        );
        assert_eq!(
            legal_partition_type_join(
                FormatVersion::V3,
                &PrimitiveType::Decimal {
                    precision: 8,
                    scale: 2
                },
                &PrimitiveType::Decimal {
                    precision: 9,
                    scale: 3
                }
            ),
            None
        );
    }

    #[tokio::test]
    async fn equality_inventory_and_compaction_preserve_manifest_schema_capability() {
        let mut ty = Type::Primitive(PrimitiveType::Int);
        for id in (100..142).rev() {
            ty = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                id,
                format!("n{id}"),
                ty,
            ))]));
        }
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "id", PrimitiveType::Long.into())),
                Arc::new(NestedField::optional(2, "deep", ty)),
            ])
            .build()
            .unwrap();
        let table = table_with_schema_and_delete_spec(
            vec![vec![(equality("e"), 5)]],
            None,
            false,
            false,
            schema,
            Transform::Identity,
        )
        .await;
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_ref(
                "main",
                crate::iceberg::spec::SnapshotReference::new(
                    77,
                    crate::iceberg::spec::SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = with_metadata(&table, metadata);
        let inventory =
            crate::manifest::current_equality_delete_column_names_with_control(&table, None)
                .await
                .unwrap_err();
        let compact =
            crate::commit::current_live_data_file_compaction_stats(&table, table.file_io(), false)
                .await
                .unwrap_err();
        for error in [inventory, compact] {
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert_eq!(
                error.message(),
                crate::schema_capability::UNSUPPORTED_SCHEMA
            );
            assert!(std::error::Error::source(&error).is_some());
        }
    }

    #[tokio::test]
    async fn avro_same_commit_position_applies_and_equality_does_not() {
        let table = table(
            vec![
                vec![(data("a"), 5)],
                vec![(position("p", "a"), 5), (equality("e"), 5)],
            ],
            None,
            false,
        )
        .await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        let read = &snapshot.files[0];
        assert_eq!(read.logical_delete_set().member_count(), 1);
        assert_eq!(read.deletes.members().next().unwrap().address().path(), "p");
        assert_eq!(read.deletes.cost().visited_members, 0);
        assert_eq!(read.deletes.decision(), StatisticsDecision::Disabled);
    }

    #[tokio::test]
    async fn avro_distinct_puffin_blobs_keep_their_entry_facts() {
        use crate::typed_read::IcebergDeleteFile;

        let table = table(
            vec![
                vec![(data("a"), 5), (data("b"), 5)],
                vec![
                    (dv("shared.puffin", "a", 4, 2), 5),
                    (dv("shared.puffin", "b", 64, 7), 6),
                ],
            ],
            None,
            false,
        )
        .await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        for (read, offset, count) in [(&snapshot.files[0], 4, 2), (&snapshot.files[1], 64, 7)] {
            let member = read.deletes.members().next().unwrap();
            assert_eq!(member.read().record_count, count);
            let descriptor = IcebergDeleteFile::from_fact(member).unwrap();
            let decoded = IcebergDeleteFile::from_proto(&descriptor.to_proto()).unwrap();
            assert_eq!(decoded.path(), "shared.puffin");
            assert_eq!(decoded.added_snapshot_id(), Some(77));
            assert_eq!(
                decoded.content_offset(),
                Some(i64::try_from(offset).unwrap())
            );
            assert_eq!(decoded.content_size_in_bytes(), Some(32));
            assert!(
                matches!(member.address(),DeleteContentAddress::PuffinBlob{offset: found,..} if *found==offset)
            );
            assert!(matches!(
                read.logical_delete_set().position(),
                PositionSource::OneDv(_)
            ));
        }
    }

    /// Existing Avro owner, with entries whose inheritance is supplied by the
    /// list descriptor. Snapshot 77 retains existing rows from an expired
    /// predecessor, so each standalone historical descriptor is readable.
    pub(crate) async fn descriptor_context_table() -> (Table, ManifestFile) {
        let original = table(vec![vec![(data("a"), -1)]], None, false).await;
        let mut metadata = serde_json::to_value(original.metadata()).unwrap();
        metadata["last-sequence-number"] = serde_json::json!(8);
        metadata["next-row-id"] = serde_json::json!(110);
        let snapshot = &mut metadata["snapshots"][0];
        snapshot["sequence-number"] = serde_json::json!(8);
        snapshot["parent-snapshot-id"] = serde_json::json!(76);
        snapshot["first-row-id"] = serde_json::json!(110);
        snapshot["added-rows"] = serde_json::json!(0);
        let original = with_metadata(&original, serde_json::from_value(metadata).unwrap());
        let mut writer = ManifestWriterBuilder::new(
            original
                .file_io()
                .new_output("memory:///descriptor-context.avro")
                .unwrap(),
            None,
            original.metadata().current_schema().clone(),
            original
                .metadata()
                .default_partition_spec()
                .as_ref()
                .clone(),
        )
        .build_v3_data();
        writer.add_file(data("a"), -1).unwrap();
        let mut descriptor = writer.write_manifest_file().await.unwrap();
        descriptor.sequence_number = 6;
        descriptor.min_sequence_number = 6;
        descriptor.added_snapshot_id = 76;
        descriptor.first_row_id = Some(0);
        write_descriptor_references(&original, vec![descriptor.clone()]).await;
        (original, descriptor)
    }

    pub(crate) async fn write_descriptor_references(table: &Table, descriptors: Vec<ManifestFile>) {
        let snapshot = table.metadata().snapshot_by_id(77).unwrap();
        let mut writer = ManifestListWriter::v3(
            table
                .file_io()
                .new_output(snapshot.manifest_list())
                .unwrap()
                .writer()
                .await
                .unwrap(),
            77,
            Some(76),
            8,
            Some(110),
        );
        // All data first-row-ids are explicit before cloning. The SDK cannot
        // assign different row identities to two pending clones here.
        assert!(descriptors.iter().all(|entry| {
            entry.content == ManifestContentType::Deletes || entry.first_row_id.is_some()
        }));
        writer
            .add_manifests(descriptors.clone().into_iter())
            .unwrap();
        writer.close().await.unwrap();
        let actual =
            crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
                .await
                .unwrap();
        assert_eq!(
            actual.entries(),
            descriptors.as_slice(),
            "SDK preserved both exact descriptor contexts"
        );
    }

    async fn descriptor_observation_error<P: ObservedDataFileProjection + Send + 'static>(
        table: &Table,
    ) -> ReadFailure {
        let domain =
            mint_read_domain(table.metadata(), 77, table.metadata().current_schema()).unwrap();
        match observe_read_files::<P>(table, domain, None, None).await {
            Ok(_) => panic!("conflicting manifest reference was accepted"),
            Err(error) => error,
        }
    }
    fn assert_descriptor_conflict(error: ReadFailure) {
        let ReadFailure::Original(
            novarocks_connector_api::connector::ConnectorScopedBeginCause::Connector(error),
        ) = error
        else {
            panic!("descriptor conflict lost its typed Connector cause");
        };
        assert_eq!(
            error.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );
        assert_eq!(error.message(), CONFLICTING_MANIFEST_REFERENCE);
    }

    #[tokio::test]
    async fn avro_exact_data_manifest_repeat_keeps_one_explicit_inherited_row_identity() {
        let (table, descriptor) = descriptor_context_table().await;
        write_descriptor_references(&table, vec![descriptor.clone(), descriptor]).await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        assert_eq!(snapshot.files.len(), 1);
        assert_eq!(snapshot.files[0].first_row_id, Some(0));
        assert_eq!(snapshot.files[0].data_sequence_number, Some(6));
        let scoped = compare_scoped_extraction(&table).await;
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].first_row_id, Some(0));
    }

    #[tokio::test]
    async fn avro_conflicting_manifest_inheritance_is_rejected_in_both_orders() {
        for field in 0..3 {
            let (table, descriptor) = descriptor_context_table().await;
            let mut changed = descriptor.clone();
            match field {
                0 => {
                    changed.sequence_number = 7;
                    changed.min_sequence_number = 7;
                }
                1 => changed.added_snapshot_id = 75,
                2 => changed.first_row_id = Some(100),
                _ => unreachable!(),
            }
            for single in [&descriptor, &changed] {
                write_descriptor_references(&table, vec![single.clone()]).await;
                let read = build_read_snapshot_at(&table, 77).await.unwrap();
                assert_eq!(
                    read.files.len(),
                    1,
                    "each complete context is independently readable"
                );
                assert_eq!(
                    read.files[0].data_sequence_number,
                    Some(single.sequence_number)
                );
                assert_eq!(
                    read.files[0].first_row_id,
                    single.first_row_id.map(|id| i64::try_from(id).unwrap())
                );
                assert_eq!(compare_scoped_extraction(&table).await.len(), 1);
            }
            for reversed in [false, true] {
                let pair = if reversed {
                    vec![changed.clone(), descriptor.clone()]
                } else {
                    vec![descriptor.clone(), changed.clone()]
                };
                write_descriptor_references(&table, pair).await;
                assert_descriptor_conflict(descriptor_observation_error::<DataFile>(&table).await);
                assert_descriptor_conflict(
                    descriptor_observation_error::<FrozenScopedDataFileProjection>(&table).await,
                );
            }
        }
    }

    #[tokio::test]
    async fn avro_conflicting_manifest_spec_rejects_without_reordering_original_header_failure() {
        let (table, descriptor) = descriptor_context_table().await;
        let mut changed = descriptor.clone();
        changed.partition_spec_id += 1;
        write_descriptor_references(&table, vec![descriptor.clone(), changed.clone()]).await;
        assert_descriptor_conflict(descriptor_observation_error::<DataFile>(&table).await);
        assert_descriptor_conflict(
            descriptor_observation_error::<FrozenScopedDataFileProjection>(&table).await,
        );
        write_descriptor_references(&table, vec![changed, descriptor]).await;
        for error in [
            descriptor_observation_error::<DataFile>(&table).await,
            descriptor_observation_error::<FrozenScopedDataFileProjection>(&table).await,
        ] {
            let ReadFailure::Semantic(message) = error else {
                panic!("first manifest header failure was replaced by a later conflict");
            };
            assert!(message.contains("unknown spec"), "{message}");
        }
    }

    #[tokio::test]
    async fn avro_repeated_manifest_reference_is_deduplicated_before_dv_validation() {
        let table = table(
            vec![
                vec![(data("a"), 5)],
                vec![(dv("shared.puffin", "a", 4, 2), 5)],
            ],
            Some(1),
            false,
        )
        .await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        assert_eq!(snapshot.files[0].logical_delete_set().member_count(), 1);
    }

    #[tokio::test]
    async fn mv_content_target_validates_live_delete_content_without_narrowing_the_scan() {
        let target = table(
            vec![
                vec![(data("a"), 5)],
                vec![(dv("target.puffin", "a", 4, 2), 5)],
            ],
            Some(1),
            false,
        )
        .await;
        validate_mv_content_target_snapshot(&target, 77, ObservationSource::Control(None))
            .await
            .unwrap();

        // Legacy deletes lie outside this data file's sequence horizon.
        // They still describe live storage-side writes and cannot enter the
        // content target, even if a normal read never applies them.
        for legacy in [
            equality("legacy-equality.parquet"),
            position("legacy-position.parquet", "a"),
        ] {
            let target = table(
                vec![vec![(data("a"), 5)], vec![(legacy, 4)]],
                Some(1),
                false,
            )
            .await;
            assert_eq!(
                build_read_snapshot_at(&target, 77).await.unwrap().files[0]
                    .logical_delete_set()
                    .member_count(),
                0,
            );
            let error =
                validate_mv_content_target_snapshot(&target, 77, ObservationSource::Control(None))
                    .await
                    .unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
            assert!(error.message().contains("live equality or position delete"));
        }
    }

    #[tokio::test]
    async fn avro_duplicate_dv_entries_are_rejected_even_when_physically_equal() {
        for across_manifests in [false, true] {
            let delete = dv("shared.puffin", "a", 4, 2);
            let manifests = if across_manifests {
                vec![
                    vec![(data("a"), 5)],
                    vec![(delete.clone(), 5)],
                    vec![(delete, 5)],
                ]
            } else {
                vec![vec![(data("a"), 5)], vec![(delete.clone(), 5), (delete, 5)]]
            };
            let table = table(manifests, None, false).await;
            assert!(
                build_read_snapshot_at(&table, 77)
                    .await
                    .unwrap_err()
                    .message()
                    .contains("deletion vector")
            );
        }
    }

    #[tokio::test]
    async fn avro_equal_paths_preserve_distinct_equality_application_sequences() {
        let table = table(
            vec![
                vec![(data("a"), 5)],
                vec![(equality("shared"), 6), (equality("shared"), 7)],
            ],
            None,
            false,
        )
        .await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        assert_eq!(
            snapshot.files[0]
                .deletes
                .members()
                .map(|f| f.sequence().get())
                .collect::<Vec<_>>(),
            vec![6, 7]
        );
    }

    #[tokio::test]
    async fn avro_exact_position_target_rejects_a_different_delete_partition_tuple() {
        let data = file(
            "a",
            DataContentType::Data,
            Struct::from_iter([Some(Literal::string("emea"))]),
        )
        .build()
        .unwrap();
        let delete = file(
            "p",
            DataContentType::PositionDeletes,
            Struct::from_iter([Some(Literal::string("apac"))]),
        )
        .referenced_data_file(Some("a".to_string()))
        .build()
        .unwrap();
        let table = table(vec![vec![(data, 5)], vec![(delete, 5)]], None, true).await;
        let error = build_read_snapshot_at_from(&table, 77, ObservationSource::Control(None))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(error.message().contains("partition differs from target a"));
        assert!(error.message().contains("delete spec 0, data spec 0"));
    }

    #[tokio::test]
    async fn pinned_domain_is_shared_and_independent_observations_are_distinct() {
        let table = table(vec![vec![(data("a"), 5), (data("b"), 5)]], None, false).await;
        let domain =
            mint_read_domain(table.metadata(), 77, table.metadata().current_schema()).unwrap();
        let snapshot =
            build_read_snapshot_in_domain(&table, domain.clone(), ObservationSource::Control(None))
                .await
                .unwrap();
        assert!(
            snapshot
                .files
                .iter()
                .all(|f| Arc::ptr_eq(f.read_domain(), &domain))
        );
        let other =
            mint_read_domain(table.metadata(), 77, table.metadata().current_schema()).unwrap();
        assert_eq!(domain.endpoint(), other.endpoint());
        assert_ne!(domain.observation(), other.observation());
    }

    #[tokio::test]
    async fn avro_added_missing_sequence_inherits_manifest_sequence() {
        let table = table(
            vec![vec![(data("a"), 5)], vec![(position("p", "a"), -1)]],
            None,
            false,
        )
        .await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        assert_eq!(
            snapshot.files[0]
                .deletes
                .members()
                .next()
                .unwrap()
                .sequence()
                .get(),
            7
        );
    }

    #[tokio::test]
    async fn avro_stale_dv_fails_instead_of_becoming_an_empty_closure() {
        let table = table(
            vec![vec![(data("a"), 5)], vec![(dv("puffin", "a", 4, 2), 4)]],
            None,
            false,
        )
        .await;
        assert!(
            build_read_snapshot_at(&table, 77)
                .await
                .unwrap_err()
                .message()
                .contains("older")
        );
    }

    #[tokio::test]
    async fn avro_exact_target_rejects_different_delete_spec_for_positions_and_dvs() {
        for puffin in [false, true] {
            let values = Struct::from_iter([Some(Literal::string("emea"))]);
            let mut delete = file(
                "delete",
                DataContentType::PositionDeletes,
                Struct::from_iter([Some(Literal::string("ap"))]),
            );
            delete.referenced_data_file(Some("a".to_string()));
            if puffin {
                delete
                    .file_format(DataFileFormat::Puffin)
                    .content_offset(Some(4))
                    .content_size_in_bytes(Some(32));
            }
            let table = table_with_delete_spec(
                vec![
                    vec![(file("a", DataContentType::Data, values).build().unwrap(), 5)],
                    vec![(delete.build().unwrap(), 5)],
                ],
                None,
                true,
                true,
            )
            .await;
            let error = build_read_snapshot_at(&table, 77).await.unwrap_err();
            assert!(
                error.message().contains("partition differs from target a"),
                "{error}"
            );
            assert!(
                error.message().contains("delete spec 1, data spec 0"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn avro_no_statistics_keeps_shared_suffixes_without_member_visits() {
        let data_files = (0..32).map(|i| (data(&format!("data-{i}")), 5)).collect();
        let delete_files = (0..512)
            .map(|i| (equality(&format!("delete-{i}")), 6))
            .collect();
        let table = table(vec![data_files, delete_files], None, false).await;
        let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        let first = &snapshot.files[0].logical_delete_set().equality()[0];
        assert_eq!(first.bucket().members().len(), 512);
        for file in &snapshot.files {
            assert_eq!(file.logical_delete_set().member_count(), 512);
            assert_eq!(file.deletes.cost().visited_members, 0);
            let view = &file.logical_delete_set().equality()[0];
            assert!(Arc::ptr_eq(first.bucket(), view.bucket()));
        }
    }

    #[tokio::test]
    async fn avro_statistics_prune_loads_without_changing_logical_identity() {
        use crate::iceberg::spec::Datum;
        for known_null_counts in [true, false] {
            let mut data = file("a", DataContentType::Data, Struct::empty());
            data.value_counts(HashMap::from([(1, 10)]))
                .lower_bounds(HashMap::from([(1, Datum::long(0))]))
                .upper_bounds(HashMap::from([(1, Datum::long(10))]));
            let mut delete = file("eq", DataContentType::EqualityDeletes, Struct::empty());
            delete
                .equality_ids(Some(vec![1]))
                .value_counts(HashMap::from([(1, 10)]))
                .lower_bounds(HashMap::from([(1, Datum::long(20))]))
                .upper_bounds(HashMap::from([(1, Datum::long(30))]));
            if known_null_counts {
                data.null_value_counts(HashMap::from([(1, 0)]));
                delete.null_value_counts(HashMap::from([(1, 0)]));
            }
            let table = table(
                vec![
                    vec![(data.build().unwrap(), 5)],
                    vec![(delete.build().unwrap(), 6)],
                ],
                None,
                false,
            )
            .await;
            let snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
            let read = &snapshot.files[0];
            assert_eq!(read.logical_delete_set().member_count(), 1);
            assert_eq!(read.deletes.member_count(), usize::from(!known_null_counts));
            assert_eq!(read.deletes.cost().visited_members, 1);
        }
    }

    #[tokio::test]
    async fn metadata_content_identity_ignores_nested_map_insertion_order() {
        fn reverse_objects(value: &mut serde_json::Value) {
            match value {
                serde_json::Value::Object(object) => {
                    let mut members = std::mem::take(object).into_iter().collect::<Vec<_>>();
                    members.reverse();
                    for (key, mut value) in members {
                        reverse_objects(&mut value);
                        object.insert(key, value);
                    }
                }
                serde_json::Value::Array(values) => {
                    for value in values {
                        reverse_objects(value);
                    }
                }
                _ => {}
            }
        }
        let table = table(vec![vec![(data("a"), 5)]], None, false).await;
        let mut original = serde_json::to_value(table.metadata()).unwrap();
        original["properties"] = serde_json::json!({"z":"last","a":"first","m":"middle"});
        let mut reversed = original.clone();
        reverse_objects(&mut reversed);
        let a: TableMetadata = serde_json::from_value(original).unwrap();
        let b: TableMetadata = serde_json::from_value(reversed.clone()).unwrap();
        assert_eq!(
            metadata_identity(&a).unwrap(),
            metadata_identity(&b).unwrap()
        );
        reversed["properties"]["a"] = serde_json::json!("changed");
        let changed: TableMetadata = serde_json::from_value(reversed).unwrap();
        assert_ne!(
            metadata_identity(&a).unwrap(),
            metadata_identity(&changed).unwrap()
        );
    }

    #[tokio::test]
    async fn metadata_identity_is_stable_across_independent_sdk_map_and_set_rebuilds() {
        let table = table(vec![vec![(data("a"), 5)]], None, false).await;
        let mut value = serde_json::to_value(table.metadata()).unwrap();
        let mut schema = value["schemas"][0].clone();
        schema["fields"][1]["required"] = serde_json::json!(true);
        schema["identifier-field-ids"] = serde_json::json!([2, 1]);
        let mut newer = schema.clone();
        newer["schema-id"] = serde_json::json!(1);
        value["schemas"] = serde_json::json!([newer, schema]);
        value["current-schema-id"] = serde_json::json!(1);
        value["partition-specs"] = serde_json::json!([
            {"spec-id":1,"fields":[{"source-id":2,"field-id":1000,"name":"region_part","transform":"identity"}]},
            {"spec-id":0,"fields":[]}
        ]);
        value["last-partition-id"] = serde_json::json!(1000);
        value["sort-orders"] = serde_json::json!([
            {"order-id":1,"fields":[
                {"source-id":2,"transform":"identity","direction":"asc","null-order":"nulls-first"},
                {"source-id":1,"transform":"identity","direction":"desc","null-order":"nulls-last"}
            ]}, {"order-id":0,"fields":[]}
        ]);
        let mut next_snapshot = value["snapshots"][0].clone();
        next_snapshot["snapshot-id"] = serde_json::json!(78);
        next_snapshot["parent-snapshot-id"] = serde_json::json!(77);
        next_snapshot["sequence-number"] = serde_json::json!(8);
        next_snapshot["schema-id"] = serde_json::json!(1);
        next_snapshot["first-row-id"] = serde_json::json!(10);
        value["snapshots"]
            .as_array_mut()
            .unwrap()
            .push(next_snapshot);
        value["last-sequence-number"] = serde_json::json!(8);
        value["next-row-id"] = serde_json::json!(20);
        value["statistics"] = serde_json::json!([78, 77].map(|snapshot| serde_json::json!({
            "snapshot-id":snapshot,"statistics-path":format!("memory:///stats-{snapshot}.puffin"),
            "file-size-in-bytes":1024,"file-footer-size-in-bytes":128,
            "blob-metadata":[
                {"type":"first","snapshot-id":snapshot,"sequence-number":7,"fields":[2,1]},
                {"type":"second","snapshot-id":snapshot,"sequence-number":7,"fields":[1,2]}
            ]
        })));
        value["partition-statistics"] = serde_json::json!([78,77].map(|snapshot| serde_json::json!({
            "snapshot-id":snapshot,"statistics-path":format!("memory:///part-stats-{snapshot}.parquet"),"file-size-in-bytes":256
        })));
        value["encryption-keys"] = serde_json::json!([
            {"key-id":"second","encrypted-key-metadata":"Ag==","encrypted-by-id":null},
            {"key-id":"first","encrypted-key-metadata":"AQ==","encrypted-by-id":null}
        ]);
        let metadata: TableMetadata = serde_json::from_value(value.clone()).unwrap();
        let identity = metadata_identity(&metadata).unwrap();
        let expected_endpoint = PinnedEndpointFacts::try_new(
            metadata.uuid(),
            identity.clone(),
            78,
            metadata.current_schema(),
            &metadata
                .partition_specs_iter()
                .map(|spec| spec.as_ref().clone())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        for _ in 0..32 {
            for collection in [
                "schemas",
                "partition-specs",
                "sort-orders",
                "snapshots",
                "statistics",
                "partition-statistics",
                "encryption-keys",
            ] {
                value[collection].as_array_mut().unwrap().reverse();
            }
            for schema in value["schemas"].as_array_mut().unwrap() {
                schema["identifier-field-ids"]
                    .as_array_mut()
                    .unwrap()
                    .reverse();
            }
            // Deserialize anew to rebuild every SDK HashMap and HashSet.
            let rebuilt: TableMetadata = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(metadata_identity(&rebuilt).unwrap(), identity);
            let endpoint = PinnedEndpointFacts::try_new(
                rebuilt.uuid(),
                identity.clone(),
                78,
                rebuilt.current_schema(),
                &rebuilt
                    .partition_specs_iter()
                    .map(|spec| spec.as_ref().clone())
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            assert_eq!(endpoint, expected_endpoint);
            value = serde_json::to_value(rebuilt).unwrap();
        }
        value["statistics"][0]["blob-metadata"]
            .as_array_mut()
            .unwrap()
            .reverse();
        let changed: TableMetadata = serde_json::from_value(value).unwrap();
        assert_ne!(metadata_identity(&changed).unwrap(), identity);
    }

    #[test]
    fn v1_metadata_identifier_set_is_canonical_in_both_schema_projections() {
        let schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "a",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::required(
                    2,
                    "b",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .with_identifier_field_ids([2, 1])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "memory:///legacy".into(),
            FormatVersion::V1,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let expected = metadata_identity(&metadata).unwrap();
        for _ in 0..32 {
            let independently_decoded: TableMetadata =
                serde_json::from_slice(&serde_json::to_vec(&metadata).unwrap()).unwrap();
            assert_eq!(metadata_identity(&independently_decoded).unwrap(), expected);
        }
        let canonical: serde_json::Value = serde_json::from_slice(
            &crate::delete_semantics::canonical_metadata_json(&metadata).unwrap(),
        )
        .unwrap();
        assert_eq!(
            canonical["schema"]["identifier-field-ids"],
            serde_json::json!([1, 2])
        );
        assert_eq!(
            canonical["schemas"][0]["identifier-field-ids"],
            serde_json::json!([1, 2])
        );
    }

    fn assert_scoped_data_file_parity(
        ordinary: &crate::manifest::DataFileWithStats,
        scoped: &crate::manifest::DataFileWithStats,
    ) {
        assert_eq!(ordinary.path, scoped.path);
        assert_eq!(ordinary.size, scoped.size);
        assert_eq!(ordinary.record_count, scoped.record_count);
        assert_eq!(
            serde_json::to_value(&ordinary.column_stats).unwrap(),
            serde_json::to_value(&scoped.column_stats).unwrap()
        );
        assert_eq!(ordinary.partition_spec_id, scoped.partition_spec_id);
        assert_eq!(ordinary.partition_key, scoped.partition_key);
        assert_eq!(ordinary.partition_values, scoped.partition_values);
        assert_eq!(ordinary.manifest_path, scoped.manifest_path);
        assert_eq!(
            ordinary.partition_field_values,
            scoped.partition_field_values
        );
        assert_eq!(ordinary.first_row_id, scoped.first_row_id);
        assert_eq!(ordinary.data_sequence_number, scoped.data_sequence_number);
        assert_eq!(ordinary.delete_files, scoped.delete_files);
    }

    async fn compare_scoped_extraction(table: &Table) -> Vec<crate::manifest::DataFileWithStats> {
        let ordinary = crate::manifest::extract_data_files_with_stats_at(table, 77)
            .await
            .unwrap();
        let scoped = crate::manifest::extract_scoped_data_files_with_stats_at(table, 77)
            .await
            .unwrap();
        assert_eq!(ordinary.len(), scoped.len());
        for (ordinary, scoped) in ordinary.iter().zip(&scoped) {
            assert_scoped_data_file_parity(ordinary, scoped);
        }
        scoped
    }

    #[tokio::test]
    async fn scoped_extraction_matches_partition_statistics_and_attached_delete_facts() {
        use crate::iceberg::spec::Datum;
        let partition = || Struct::from_iter([Some(Literal::string("emea"))]);
        let mut a = file("a", DataContentType::Data, partition());
        a.value_counts(HashMap::from([(1, 10)]))
            .null_value_counts(HashMap::from([(1, 0)]))
            .column_sizes(HashMap::from([(1, 80)]))
            .lower_bounds(HashMap::from([(1, Datum::long(0))]))
            .upper_bounds(HashMap::from([(1, Datum::long(9))]))
            .key_metadata(Some(vec![9; 4096]))
            .split_offsets(Some(vec![0, 128, 512]));
        let b = file("b", DataContentType::Data, partition())
            .build()
            .unwrap();
        let mut position = file("position", DataContentType::PositionDeletes, partition());
        position.referenced_data_file(Some("a".to_owned()));
        let mut equality = file("equality", DataContentType::EqualityDeletes, partition());
        equality.equality_ids(Some(vec![1]));
        let mut vector = file("vector", DataContentType::PositionDeletes, partition());
        vector
            .file_format(DataFileFormat::Puffin)
            .referenced_data_file(Some("b".to_owned()))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(32));
        let table = table(
            vec![
                vec![(a.build().unwrap(), 5), (b, 5)],
                vec![
                    (position.build().unwrap(), 5),
                    (equality.build().unwrap(), 6),
                ],
                vec![(vector.build().unwrap(), 5)],
            ],
            Some(1),
            true,
        )
        .await;
        let files = compare_scoped_extraction(&table).await;
        assert_eq!(
            files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(files[0].delete_files.len(), 2);
        assert_eq!(files[1].delete_files.len(), 2);
        assert_eq!(files[0].partition_field_values[0].source_column, "region");
        assert_eq!(
            files[0].column_stats.as_ref().unwrap()["id"].lower_bound,
            Some(0_i64.to_le_bytes().to_vec())
        );
    }

    #[tokio::test]
    async fn scoped_extraction_keeps_all_live_files_and_inherited_first_row_ids() {
        let mut a = file("before", DataContentType::Data, Struct::empty());
        a.record_count(3);
        let mut b = file("after", DataContentType::Data, Struct::empty());
        b.record_count(7);
        let table = table(
            vec![vec![(a.build().unwrap(), 5), (b.build().unwrap(), 5)]],
            None,
            false,
        )
        .await;
        let files = compare_scoped_extraction(&table).await;
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].path, "before");
        assert_eq!(files[1].path, "after");
        assert_eq!(files[0].first_row_id, Some(0));
        assert_eq!(files[1].first_row_id, Some(3));
        assert_eq!(files[0].record_count, Some(3));
        assert_eq!(files[1].record_count, Some(7));
    }

    #[tokio::test]
    async fn scoped_extraction_retains_complete_attached_delete_validation_and_error_priority() {
        for (variant, expected) in [
            (0, "older"),
            (1, "deletion vector"),
            (2, "encrypted"),
            (3, "unsupported Iceberg delete format"),
        ] {
            let deletes = match variant {
                0 => vec![(dv("puffin", "a", 4, 2), 4)],
                1 => vec![(dv("puffin", "a", 4, 2), 5), (dv("puffin", "a", 4, 2), 5)],
                2 => vec![(
                    file(
                        "encrypted",
                        DataContentType::PositionDeletes,
                        Struct::empty(),
                    )
                    .referenced_data_file(Some("a".to_owned()))
                    .key_metadata(Some(vec![1]))
                    .build()
                    .unwrap(),
                    5,
                )],
                _ => vec![(
                    file(
                        "unsupported",
                        DataContentType::PositionDeletes,
                        Struct::empty(),
                    )
                    .referenced_data_file(Some("a".to_owned()))
                    .file_format(DataFileFormat::Avro)
                    .build()
                    .unwrap(),
                    5,
                )],
            };
            let table = table(
                vec![vec![(data("a"), 5), (data("other"), 5)], deletes],
                None,
                false,
            )
            .await;
            // Both extractors observe all entries before final projection.
            let ordinary = match crate::manifest::extract_data_files_with_stats_at(&table, 77).await
            {
                Err(error) => error,
                Ok(_) => panic!("ordinary extraction accepted invalid attached delete"),
            };
            let scoped =
                match crate::manifest::extract_scoped_data_files_with_stats_at(&table, 77).await {
                    Err(error) => error,
                    Ok(_) => panic!("scoped extraction accepted invalid attached delete"),
                };
            assert!(ordinary.contains(expected), "{ordinary}");
            assert_eq!(scoped, ordinary);
        }
    }

    #[test]
    fn scoped_borrowed_projection_owns_only_final_fields_and_keeps_raw_size_until_finish() {
        use crate::iceberg::spec::Datum;
        let original = file("borrowed", DataContentType::Data, Struct::empty())
            .file_size_in_bytes(u64::MAX)
            .value_counts(HashMap::from([(1, 10)]))
            .lower_bounds(HashMap::from([(1, Datum::long(0))]))
            .key_metadata(Some(vec![7; 8192]))
            .split_offsets(Some((0..1024).collect()))
            .build()
            .unwrap();
        let names = HashMap::from([(1, "id".to_owned())]);
        let projected = ScopedDataFileProjection::capture(&original, &names, None).unwrap();
        // Enumerating every stored field prevents silently retaining a DataFile
        // or scan metadata Arc in this projection in a later refactor.
        let ScopedDataFileProjection {
            path,
            file_size_in_bytes,
            record_count,
            column_stats: stats,
        } = projected;
        assert_eq!(path, original.file_path());
        assert_ne!(path.as_ptr(), original.file_path().as_ptr());
        assert_eq!(file_size_in_bytes, u64::MAX);
        assert_eq!(record_count, original.record_count());
        assert_eq!(
            serde_json::to_value(stats).unwrap(),
            serde_json::to_value(column_stats(&original, &names)).unwrap()
        );
        assert_eq!(original.key_metadata().unwrap(), &[7; 8192]);
        assert_eq!(original.split_offsets().unwrap().len(), 1024);
    }

    struct RejectFinalProjection;

    impl ObservedDataFileProjection for RejectFinalProjection {
        type File = ();

        fn capture(
            _df: &DataFile,
            _names: &HashMap<i32, String>,
            _capture: Option<&CaptureScope<'_>>,
        ) -> Result<Self, ReadFailure> {
            Ok(Self)
        }

        fn into_file(
            self,
            _facts: FinalReadFileFacts,
            _names: &HashMap<i32, String>,
        ) -> Result<Self::File, String> {
            Err("final projection canary".to_owned())
        }
    }

    #[tokio::test]
    async fn scoped_observation_preserves_delete_failure_before_fallible_final_projection() {
        let valid = table(vec![vec![(data("a"), 5)]], None, false).await;
        let domain =
            mint_read_domain(valid.metadata(), 77, valid.metadata().current_schema()).unwrap();
        let canary = observe_read_files::<RejectFinalProjection>(&valid, domain, None, None)
            .await
            .map_err(|e| e.to_string())
            .unwrap_err();
        assert_eq!(canary, "final projection canary");

        let invalid = table(
            vec![vec![(data("a"), 5)], vec![(dv("puffin", "a", 4, 2), 4)]],
            None,
            false,
        )
        .await;
        let domain =
            mint_read_domain(invalid.metadata(), 77, invalid.metadata().current_schema()).unwrap();
        let actual = observe_read_files::<RejectFinalProjection>(&invalid, domain, None, None)
            .await
            .map_err(|e| e.to_string())
            .unwrap_err();
        assert!(actual.contains("older"), "{actual}");
        assert_ne!(actual, canary);
    }

    fn final_facts_from_read(file: IcebergReadFile) -> FinalReadFileFacts {
        FinalReadFileFacts {
            partition_spec_id: file.partition_spec_id.unwrap(),
            data_sequence_number: file.data_sequence_number.unwrap(),
            added_snapshot_id: file.added_snapshot_id,
            partition_key: file.partition_key,
            partition_values: file.partition_values.unwrap(),
            manifest_path: file.manifest_path.unwrap(),
            first_row_id: file.first_row_id,
            deletes: file.deletes,
        }
    }

    #[tokio::test]
    async fn scoped_final_size_conversion_matches_original_without_early_rejection() {
        let table = table(vec![vec![(data("a"), 5)]], None, false).await;
        let mut snapshot = build_read_snapshot_at(&table, 77).await.unwrap();
        let read = snapshot.files.pop().unwrap();
        let original = file("a", DataContentType::Data, Struct::empty())
            .file_size_in_bytes(u64::MAX)
            .build()
            .unwrap();
        let names = HashMap::new();
        let captured = ScopedDataFileProjection::capture(&original, &names, None).unwrap();
        assert_eq!(captured.file_size_in_bytes, u64::MAX);
        let ordinary = original
            .into_file(final_facts_from_read(read.clone()), &names)
            .unwrap_err();
        let scoped = captured
            .into_file(final_facts_from_read(read), &names)
            .unwrap_err();
        assert_eq!(ordinary, "file size too large: a");
        assert_eq!(scoped, ordinary);
    }
}
