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

//! Server-composition-only projection of Iceberg MV storage facts.
//!
//! The inspector interprets an opaque table handle only while the caller
//! retains the exact control generation that loaded it. Its outputs contain
//! no Iceberg values, catalog clients, or application-owned MV types.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Instant;

use bytes::Bytes;
use serde::Deserialize;

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableMetadata,
    MvExactPartitionField, MvExactPartitionTransform,
};
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorSourceType, ConnectorTableObjectId,
    LakePublicationId,
};

use crate::iceberg::spec::{FormatVersion, TableMetadata, Transform};
use crate::scan_model::IcebergTableInfo;
use crate::source_type::project_source_type;

mod binding;
pub(crate) mod storage_mapping;

pub(crate) const MV_DESCRIPTOR_PACKAGE_ID_PROP: &str = "novarocks.mv.descriptor.package-id";
const MV_PUBLICATION_ID_PROP: &str = "novarocks.mv.publication_id";

const MAX_TARGET_FIELDS: usize = 4_096;
const MAX_PARTITION_FIELDS: usize = 4_096;
const MAX_TARGET_REFS: usize = 1_024;
const MAX_MAIN_ANCESTORS: usize = 100_000;
const MAX_MAINTENANCE_SNAPSHOTS: usize = 100_000;
/// Two `i64` values per projected snapshot, charged against the request budget.
const MAINTENANCE_SNAPSHOT_BYTES: usize = 16;

/// The branch every Iceberg table has by default. A ref with any other name is
/// a non-default reference as far as maintenance is concerned; this literal is
/// connector knowledge and never crosses the neutral observation boundary.
const DEFAULT_BRANCH_REF: &str = "main";

/// Iceberg snapshot-summary keys (string literals: the matching constants in
/// the vendored spec crate are private).
const TOTAL_DATA_FILES_SUMMARY_KEY: &str = "total-data-files";
const TOTAL_DELETE_FILES_SUMMARY_KEY: &str = "total-delete-files";
const TOTAL_FILES_SIZE_SUMMARY_KEY: &str = "total-files-size";

/// Table properties that declare maintenance policy values.
const MAINTENANCE_ENABLED_PROPERTY: &str = "novarocks.maintenance.enabled";
const EXPIRE_MAX_SNAPSHOT_AGE_PROPERTY: &str = "history.expire.max-snapshot-age-ms";
const EXPIRE_MIN_SNAPSHOTS_TO_KEEP_PROPERTY: &str = "history.expire.min-snapshots-to-keep";
const TARGET_FILE_SIZE_PROPERTY: &str = "write.target-file-size-bytes";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageTargetObservation {
    pub table_uuid: String,
    pub schema_id: i32,
    pub format_v3: bool,
    pub fields: Vec<IcebergStorageTargetField>,
    pub partition: IcebergStoragePartitionContract,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageTargetField {
    pub field_id: i32,
    pub name: String,
    pub source_type: ConnectorSourceType,
    pub nullable: bool,
}

/// Connector-owned Current or selected-To source schema facts from one frozen
/// Iceberg metadata document. The byte identity is emitted here, rather than by the
/// Coordinator, so consumers cannot manufacture a durable connector field ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageSourceSchemaObservation {
    pub object_id: ConnectorTableObjectId,
    pub schema_version: Bytes,
    pub format_version: FormatVersion,
    pub selected_snapshot_id: Option<i64>,
    pub selected_snapshot_has_row_range: bool,
    pub fields: Vec<IcebergStorageSourceField>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageSourceField {
    pub connector_field_id: Bytes,
    pub name: String,
    pub source_type: ConnectorSourceType,
    pub nullable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageExactSchemaObservation {
    pub object_id: ConnectorTableObjectId,
    pub metadata_version: ConnectorCommittedVersion,
    pub schema_version: Bytes,
    pub partition_spec_version: Bytes,
    pub sort_order_version: Bytes,
    pub format_v3: bool,
    pub fields: Vec<(u32, IcebergStorageSourceField)>,
    pub partition_fields: Vec<MvExactPartitionField>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStoragePartitionContract {
    pub target_spec_id: i32,
    pub fields: Vec<IcebergStoragePartitionField>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStoragePartitionField {
    pub partition_field_id: i32,
    pub partition_field_name: String,
    pub source_target_field_id: i32,
    pub source_column_name: String,
    pub transform: IcebergStoragePartitionTransform,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergStoragePartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket { num_buckets: u32 },
    Truncate { width: u32 },
    Void,
}

/// Narrow base-table facts projected from one frozen metadata document.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageRefreshBaseObservation {
    pub object_id: ConnectorTableObjectId,
    pub current_snapshot_id: Option<i64>,
}

/// Refresh-time facts of an MV target.
///
/// Distinct from [`IcebergStorageTargetObservation`]: apply needs snapshot and
/// ref identity but not the per-field schema payload. Storage layout facts the
/// physical writer needs — location, sequence numbers, partition spec objects —
/// stay inside this crate's write preparation and are deliberately absent here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageRefreshTargetObservation {
    pub table_uuid: String,
    pub schema_id: i32,
    pub partition: IcebergStoragePartitionContract,
    pub current_snapshot_id: Option<i64>,
    pub ref_snapshot_ids: BTreeMap<String, i64>,
    /// Target schema field IDs in schema order, positionally aligned with the
    /// Arrow schema the neutral metadata carries.
    pub field_ids: Vec<i32>,
    /// `main`'s snapshot chain, newest first. MV reconciliation classifies a
    /// staging snapshot by asking whether it is on this chain.
    pub main_ancestor_snapshot_ids: Vec<i64>,
    /// MV refresh marker carried by the current snapshot and by each ref tip,
    /// decoded from connector-private provenance. Snapshots without a marker are
    /// absent rather than present-and-empty.
    pub snapshot_markers: BTreeMap<i64, IcebergStorageRefreshMarker>,
}

/// The MV refresh identity a snapshot's provenance records.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageRefreshMarker {
    pub publication_id: LakePublicationId,
}

/// Pure `TableMetadata` projection of the facts MV maintenance policy needs.
///
/// Every value comes from the already-loaded metadata document. Facts that
/// require connector runtime IO — anything that has to read a manifest — are
/// deliberately absent: they carry a different cost profile and belong to a
/// separate observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergStorageMaintenanceMetadataObservation {
    pub current_snapshot_id: Option<i64>,
    /// Every snapshot the table still retains, sorted by snapshot ID.
    ///
    /// Projected from the snapshot set, never from the snapshot log: the log
    /// only records commits to the default branch, so a snapshot reachable
    /// only through another ref has a timestamp the log cannot report. A
    /// consumer that cannot resolve such a timestamp must treat retention as
    /// unresolved, so dropping those snapshots here would silently block it.
    pub snapshots: Vec<IcebergStorageSnapshotInfo>,
    /// Number of named refs other than the default branch.
    pub non_default_reference_count: usize,
    /// Current-snapshot summary counters. Absent when the table has no current
    /// snapshot, or the counter is missing or not a valid unsigned integer.
    pub total_data_files: Option<u64>,
    pub total_delete_files: Option<u64>,
    pub total_files_size_bytes: Option<u64>,
    /// Maintenance policy values exactly as the table declares them. Defaults
    /// and clamping belong to the policy owner, not to this projection.
    pub policy: IcebergStorageMaintenancePolicy,
}

/// One retained snapshot and the instant it was committed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergStorageSnapshotInfo {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
}

/// Typed maintenance policy values declared by table properties.
///
/// Each value is absent when its property is missing or cannot be parsed.
/// This projection applies no default and no clamping: it reports only what
/// the table actually declares.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IcebergStorageMaintenancePolicy {
    /// `Some(false)` only when the property explicitly spells `false`
    /// (case-insensitively, ignoring surrounding whitespace); any other
    /// declared value is `Some(true)`.
    pub maintenance_enabled: Option<bool>,
    pub expire_max_snapshot_age_ms: Option<i64>,
    pub expire_min_snapshots_to_keep: Option<u32>,
    pub target_file_size_bytes: Option<i64>,
}

/// Stateless inspector installed only by the Server composition root.
#[derive(Clone, Copy, Debug, Default)]
pub struct IcebergStorageInspector;

impl IcebergStorageInspector {
    pub fn observe_schema_validation(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageExactSchemaObservation, ConnectorError> {
        let (table, metadata_location) = decoded_table_generation(exact_lease, metadata, &context)?;
        let observed = exact_schema_observation(&table, metadata_location.as_deref(), &context)?;
        if metadata.version.as_ref() != Some(&observed.schema_version) {
            return Err(corrupt(
                "exact MV schema observation differs from the admitted metadata schema version",
            ));
        }
        Ok(observed)
    }

    pub fn observe_source_schema(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageSourceSchemaObservation, ConnectorError> {
        validate_context(&context)?;
        let owner = novarocks_connector_types::LocalConnectorBindingKey {
            catalog_name: exact_lease.binding().descriptor().catalog_name.clone(),
            incarnation: exact_lease.binding().incarnation(),
        };
        if let Some(marker) = metadata.source_read_facts() {
            marker.validate_owner(&owner)?;
        }
        let table = decoded_table(exact_lease, metadata, &context)?;
        source_schema_observation(&table, metadata, &owner, &context)
    }

    pub fn observe_created_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageTargetObservation, ConnectorError> {
        let table = decoded_table(exact_lease, metadata, &context)?;
        target_observation(&table, &context)
    }

    pub fn observe_refresh_base(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageRefreshBaseObservation, ConnectorError> {
        let table = decoded_table(exact_lease, metadata, &context)?;
        refresh_base_observation(&table, &context)
    }

    pub fn observe_refresh_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageRefreshTargetObservation, ConnectorError> {
        let table = decoded_table(exact_lease, metadata, &context)?;
        refresh_target_observation(&table, &context)
    }

    /// Project the maintenance facts carried by the table metadata itself.
    pub fn observe_maintenance_metadata(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<IcebergStorageMaintenanceMetadataObservation, ConnectorError> {
        let table = decoded_table(exact_lease, metadata, &context)?;
        maintenance_metadata_observation(&table, &context)
    }
}

fn refresh_base_observation(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageRefreshBaseObservation, ConnectorError> {
    let object_id = iceberg_object_id_from_uuid(table.uuid().to_string())?;
    let mut budget = 0_usize;
    reserve_bytes(context, &mut budget, object_id.as_bytes().len())?;
    validate_context(context)?;
    Ok(IcebergStorageRefreshBaseObservation {
        object_id,
        current_snapshot_id: table.current_snapshot_id(),
    })
}

fn maintenance_metadata_observation(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageMaintenanceMetadataObservation, ConnectorError> {
    if table.snapshots().len() > MAX_MAINTENANCE_SNAPSHOTS {
        return Err(exhausted(
            "Iceberg MV maintenance metadata exceeds the inspection snapshot limit",
        ));
    }
    let mut budget = 0_usize;
    let mut snapshots = Vec::with_capacity(table.snapshots().len());
    // `snapshots()`, never `history()`: the snapshot log only records commits
    // to the default branch, so any snapshot reachable through another ref has
    // a real timestamp that the log simply does not carry.
    for snapshot in table.snapshots() {
        reserve_bytes(context, &mut budget, MAINTENANCE_SNAPSHOT_BYTES)?;
        snapshots.push(IcebergStorageSnapshotInfo {
            snapshot_id: snapshot.snapshot_id(),
            timestamp_ms: snapshot.timestamp_ms(),
        });
    }
    // The snapshot set is stored by ID, so iteration order is unspecified.
    // Sort for a deterministic observation; this ordering carries no retention
    // meaning of its own.
    snapshots.sort_by_key(|snapshot| snapshot.snapshot_id);

    let non_default_reference_count = table
        .refs()
        .keys()
        .filter(|name| name.as_str() != DEFAULT_BRANCH_REF)
        .count();

    let summary = table
        .current_snapshot()
        .map(|snapshot| &snapshot.summary().additional_properties);

    validate_context(context)?;
    Ok(IcebergStorageMaintenanceMetadataObservation {
        current_snapshot_id: table.current_snapshot_id(),
        snapshots,
        non_default_reference_count,
        total_data_files: summary
            .and_then(|summary| summary_u64(summary, TOTAL_DATA_FILES_SUMMARY_KEY)),
        total_delete_files: summary
            .and_then(|summary| summary_u64(summary, TOTAL_DELETE_FILES_SUMMARY_KEY)),
        total_files_size_bytes: summary
            .and_then(|summary| summary_u64(summary, TOTAL_FILES_SIZE_SUMMARY_KEY)),
        policy: maintenance_policy(table.properties()),
    })
}

fn summary_u64(summary: &HashMap<String, String>, key: &str) -> Option<u64> {
    summary
        .get(key)
        .and_then(|value| value.trim().parse::<u64>().ok())
}

pub(crate) fn maintenance_property_enabled(value: &str) -> bool {
    !value.trim().eq_ignore_ascii_case("false")
}
pub(crate) fn target_file_size_property_value(value: &str) -> Option<i64> {
    value.trim().parse::<i64>().ok()
}

fn maintenance_policy(properties: &HashMap<String, String>) -> IcebergStorageMaintenancePolicy {
    IcebergStorageMaintenancePolicy {
        maintenance_enabled: properties
            .get(MAINTENANCE_ENABLED_PROPERTY)
            .map(|value| maintenance_property_enabled(value)),
        expire_max_snapshot_age_ms: parsed_property(properties, EXPIRE_MAX_SNAPSHOT_AGE_PROPERTY),
        expire_min_snapshots_to_keep: parsed_property(
            properties,
            EXPIRE_MIN_SNAPSHOTS_TO_KEEP_PROPERTY,
        ),
        target_file_size_bytes: properties
            .get(TARGET_FILE_SIZE_PROPERTY)
            .and_then(|value| target_file_size_property_value(value)),
    }
}

fn parsed_property<T: std::str::FromStr>(
    properties: &HashMap<String, String>,
    key: &str,
) -> Option<T> {
    properties
        .get(key)
        .and_then(|value| value.trim().parse::<T>().ok())
}

fn refresh_target_observation(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageRefreshTargetObservation, ConnectorError> {
    let schema = table.current_schema();
    let spec = table.default_partition_spec();
    if spec.fields().len() > MAX_PARTITION_FIELDS {
        return Err(exhausted(
            "Iceberg MV refresh target partition spec exceeds the inspection field limit",
        ));
    }
    let mut budget = 0_usize;
    let mut partition_fields = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        let source = schema.field_by_id(field.source_id).ok_or_else(|| {
            corrupt(format!(
                "Iceberg MV refresh target partition field {} references missing target field ID {}",
                field.name, field.source_id
            ))
        })?;
        reserve(context, &mut budget, &field.name)?;
        reserve(context, &mut budget, &source.name)?;
        partition_fields.push(IcebergStoragePartitionField {
            partition_field_id: field.field_id,
            partition_field_name: field.name.clone(),
            source_target_field_id: field.source_id,
            source_column_name: source.name.clone(),
            transform: partition_transform(&field.transform)?,
        });
    }

    let refs = table.refs();
    if refs.len() > MAX_TARGET_REFS {
        return Err(exhausted(
            "Iceberg MV refresh target exceeds the inspection ref limit",
        ));
    }
    let mut ref_snapshot_ids = BTreeMap::new();
    for (name, reference) in refs.iter() {
        reserve(context, &mut budget, name)?;
        ref_snapshot_ids.insert(name.clone(), reference.snapshot_id);
    }

    let current_snapshot_id = table
        .current_snapshot()
        .map(|snapshot| snapshot.snapshot_id());

    // `main`'s parent chain, newest first. Bounded so a pathological history
    // cannot produce an unbounded observation.
    let mut main_ancestor_snapshot_ids = Vec::new();
    let mut cursor = current_snapshot_id;
    while let Some(snapshot_id) = cursor {
        if main_ancestor_snapshot_ids.len() >= MAX_MAIN_ANCESTORS {
            return Err(exhausted(
                "Iceberg MV refresh target snapshot history exceeds the inspection limit",
            ));
        }
        main_ancestor_snapshot_ids.push(snapshot_id);
        cursor = table
            .snapshot_by_id(snapshot_id)
            .and_then(|snapshot| snapshot.parent_snapshot_id());
    }

    // Markers for `main`'s current snapshot and every ref tip. The opaque
    // application boundary receives only the one UUIDv7 publication identity;
    // it never parses the connector's provenance encoding.
    let mut snapshot_markers = BTreeMap::new();
    for snapshot_id in current_snapshot_id
        .into_iter()
        .chain(ref_snapshot_ids.values().copied())
    {
        if snapshot_markers.contains_key(&snapshot_id) {
            continue;
        }
        let Some(snapshot) = table.snapshot_by_id(snapshot_id) else {
            continue;
        };
        let props = &snapshot.summary().additional_properties;
        let Some(publication_id) = props
            .get(MV_PUBLICATION_ID_PROP)
            .and_then(|value| LakePublicationId::from_str(value).ok())
        else {
            continue;
        };
        snapshot_markers.insert(snapshot_id, IcebergStorageRefreshMarker { publication_id });
    }

    let field_ids: Vec<i32> = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.id)
        .collect();

    let table_uuid = table.uuid().to_string();
    reserve(context, &mut budget, &table_uuid)?;
    validate_context(context)?;
    Ok(IcebergStorageRefreshTargetObservation {
        table_uuid,
        schema_id: table.current_schema_id(),
        partition: IcebergStoragePartitionContract {
            target_spec_id: spec.spec_id(),
            fields: partition_fields,
        },
        current_snapshot_id,
        ref_snapshot_ids,
        field_ids,
        main_ancestor_snapshot_ids,
        snapshot_markers,
    })
}

fn target_observation(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageTargetObservation, ConnectorError> {
    let schema = table.current_schema();
    if schema.as_struct().fields().len() > MAX_TARGET_FIELDS {
        return Err(exhausted(
            "Iceberg MV target schema exceeds the inspection field limit",
        ));
    }
    let mut budget = 0_usize;
    let fields = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| {
            reserve(context, &mut budget, &field.name)?;
            let source_type = project_source_type(&field.field_type, context, |bytes| {
                reserve_bytes(context, &mut budget, bytes)
            })?;
            Ok(IcebergStorageTargetField {
                field_id: field.id,
                name: field.name.clone(),
                source_type,
                nullable: !field.required,
            })
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    let spec = table.default_partition_spec();
    if spec.fields().len() > MAX_PARTITION_FIELDS {
        return Err(exhausted(
            "Iceberg MV target partition spec exceeds the inspection field limit",
        ));
    }
    let mut partition_fields = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        let source = schema.field_by_id(field.source_id).ok_or_else(|| {
            corrupt(format!(
                "Iceberg MV target partition field {} references missing target field ID {}",
                field.name, field.source_id
            ))
        })?;
        reserve(context, &mut budget, &field.name)?;
        reserve(context, &mut budget, &source.name)?;
        partition_fields.push(IcebergStoragePartitionField {
            partition_field_id: field.field_id,
            partition_field_name: field.name.clone(),
            source_target_field_id: field.source_id,
            source_column_name: source.name.clone(),
            transform: partition_transform(&field.transform)?,
        });
    }
    let table_uuid = table.uuid().to_string();
    reserve(context, &mut budget, &table_uuid)?;
    validate_context(context)?;
    Ok(IcebergStorageTargetObservation {
        table_uuid,
        schema_id: table.current_schema_id(),
        format_v3: matches!(table.format_version(), FormatVersion::V3),
        fields,
        partition: IcebergStoragePartitionContract {
            target_spec_id: spec.spec_id(),
            fields: partition_fields,
        },
    })
}

fn create_source_observation(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageSourceSchemaObservation, ConnectorError> {
    let target = target_observation(table, context)?;
    let object_id = iceberg_object_id_from_uuid(target.table_uuid)?;
    let schema_version = exact_schema_version(target.schema_id);
    let fields = target
        .fields
        .into_iter()
        .map(|field| IcebergStorageSourceField {
            connector_field_id: Bytes::copy_from_slice(&field.field_id.to_be_bytes()),
            name: field.name,
            source_type: field.source_type,
            nullable: field.nullable,
        })
        .collect();
    Ok(IcebergStorageSourceSchemaObservation {
        object_id,
        schema_version,
        format_version: table.format_version(),
        selected_snapshot_id: table.current_snapshot_id(),
        selected_snapshot_has_row_range: table
            .current_snapshot()
            .is_some_and(|snapshot| snapshot.row_range().is_some()),
        fields,
    })
}

/// One source-schema projection; it carries no target partition/OCC contract.
/// `table` is the already-decoded frozen handle, not a fresh catalog load.
/// The public entrypoint supplies its exact retained lease binding.
pub(crate) fn source_schema_observation(
    table: &TableMetadata,
    admitted: &ConnectorTableMetadata,
    owner: &novarocks_connector_types::LocalConnectorBindingKey,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageSourceSchemaObservation, ConnectorError> {
    use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::{
        frozen_current_source_schema, frozen_snapshot_schema,
    };
    use crate::metadata::TableMetadataProjection;
    validate_context(context)?;
    if owner.catalog_name != admitted.identity.catalog_name
        || admitted.table.owner() != &admitted.identity.catalog_name
    {
        return Err(invalid(
            "source schema observation belongs to another connector",
        ));
    }
    let projection = retained_source_projection(table, admitted, owner)?;
    let observed = match projection {
        TableMetadataProjection::Current => return create_source_observation(table, context),
        TableMetadataProjection::SnapshotTo(snapshot) => {
            let schema = frozen_snapshot_schema(table, snapshot, table.current_schema_id())?;
            selected_source_schema_observation(table, &schema, snapshot, admitted, context)?
        }
        TableMetadataProjection::CurrentSnapshotTo(snapshot) => {
            let schema = frozen_current_source_schema(table, snapshot)?;
            selected_source_schema_observation(table, &schema, snapshot, admitted, context)?
        }
    };
    if admitted.version.as_ref() != Some(&observed.schema_version) {
        return Err(corrupt(
            "source schema observation differs from the admitted schema version",
        ));
    }
    Ok(observed)
}

fn retained_source_projection(
    table: &TableMetadata,
    admitted: &ConnectorTableMetadata,
    owner: &novarocks_connector_types::LocalConnectorBindingKey,
) -> Result<crate::metadata::TableMetadataProjection, ConnectorError> {
    use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;
    use crate::metadata::TableMetadataProjection;
    Ok(match admitted.source_read_facts() {
        Some(marker) => {
            marker.validate_owner(owner)?;
            let facts =
                marker.value::<IcebergObservedSourceReadFacts>(owner.catalog_name.as_str())?;
            if facts.access.identifier().namespace().to_url_string()
                != admitted.identity.namespace.as_ref()
                || facts.access.identifier().name() != admitted.identity.table.as_ref()
                || facts.access.metadata() != table
            {
                return Err(invalid(
                    "source schema provenance differs from its frozen table frame",
                ));
            }
            facts.projection
        }
        // An unmarked ordinary observation retains its original CREATE path.
        // Only the private SnapshotTo provenance selects a historical schema.
        None => TableMetadataProjection::Current,
    })
}

fn selected_source_schema_observation(
    table: &TableMetadata,
    schema: &crate::iceberg::spec::Schema,
    selected_snapshot_id: i64,
    admitted: &ConnectorTableMetadata,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageSourceSchemaObservation, ConnectorError> {
    if schema.as_struct().fields().len() > MAX_TARGET_FIELDS {
        return Err(exhausted(
            "Iceberg MV source schema exceeds the inspection field limit",
        ));
    }
    // Reuse the complete Connector schema/nominal author. An Arrow carrier or a
    // Current schema is not an alternate author of this selected To domain.
    let document =
        crate::schema_mapping::nominal_declaration::TableNominalDocument::from_metadata(table)?;
    let expected = crate::scalar_integer_domain::sql_schema_from_document(schema, &document)?;
    let mut pseudo_fields =
        crate::metadata::metadata_arrow_fields(&crate::metadata::metadata_column_names(table))?;
    if let Some(mutation) = crate::metadata::mutation_metadata_schema(table, schema)? {
        pseudo_fields.extend(mutation.arrow_fields()?);
    }
    if admitted.schema().fields().len() != expected.fields().len() + pseudo_fields.len() {
        return Err(corrupt(
            "source schema fields differ from the selected To projection",
        ));
    }
    let mut budget = 0_usize;
    let mut fields = Vec::with_capacity(schema.as_struct().fields().len());
    for (ordinal, field) in schema.as_struct().fields().iter().enumerate() {
        validate_context(context)?;
        let actual = admitted.schema().field(ordinal);
        let expected = expected.field(ordinal);
        let expected_type = novarocks_scalar_types::FunctionValueType::try_from_field(expected)
            .map_err(|cause| {
                ConnectorError::from_domain_static(
                    ConnectorErrorKind::CorruptData,
                    cause,
                    "selected source schema has an invalid complete type",
                )
            })?;
        let actual_type = novarocks_scalar_types::FunctionValueType::try_from_field(actual)
            .map_err(|cause| {
                ConnectorError::from_domain_static(
                    ConnectorErrorKind::CorruptData,
                    cause,
                    "admitted source schema has an invalid complete type",
                )
            })?;
        if actual.name() != &field.name || expected_type != actual_type {
            return Err(corrupt(
                "source schema field differs from its selected To declaration",
            ));
        }
        reserve(context, &mut budget, &field.name)?;
        let source_type = project_source_type(&field.field_type, context, |bytes| {
            reserve_bytes(context, &mut budget, bytes)
        })?;
        fields.push(IcebergStorageSourceField {
            connector_field_id: Bytes::copy_from_slice(&field.id.to_be_bytes()),
            name: field.name.clone(),
            source_type,
            nullable: !field.required,
        });
    }
    for (ordinal, expected) in pseudo_fields.iter().enumerate() {
        validate_context(context)?;
        if admitted.schema().field(fields.len() + ordinal) != expected.as_ref() {
            return Err(corrupt(
                "source schema metadata suffix differs from its Connector author",
            ));
        }
    }
    let uuid = table.uuid().to_string();
    reserve(context, &mut budget, &uuid)?;
    validate_context(context)?;
    Ok(IcebergStorageSourceSchemaObservation {
        object_id: iceberg_object_id_from_uuid(uuid)?,
        schema_version: exact_schema_version(schema.schema_id()),
        format_version: table.format_version(),
        selected_snapshot_id: Some(selected_snapshot_id),
        selected_snapshot_has_row_range: table
            .snapshot_by_id(selected_snapshot_id)
            .ok_or_else(|| corrupt("selected MV source snapshot is absent"))?
            .row_range()
            .is_some(),
        fields,
    })
}

fn exact_schema_observation(
    table: &TableMetadata,
    metadata_location: Option<&str>,
    context: &ConnectorRequestContext,
) -> Result<IcebergStorageExactSchemaObservation, ConnectorError> {
    let metadata_location = metadata_location
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            corrupt("exact MV schema observation requires a committed metadata location")
        })?;
    let target = target_observation(table, context)?;
    let object_id = iceberg_object_id_from_uuid(target.table_uuid)?;
    let metadata_version = crate::document_storage::observation::committed_version_from_metadata(
        table,
        Some(metadata_location),
    )?;
    let mut budget = object_id.as_bytes().len();
    reserve_bytes(context, &mut budget, metadata_version.payload().len())?;
    // Match the existing admitted metadata/CREATE identity encodings. These
    // bytes remain connector-owned; consumers only compare them for equality.
    let schema_version = exact_schema_version(target.schema_id);
    let partition_spec_version = exact_partition_spec_version(target.partition.target_spec_id);
    let sort_order_version = exact_sort_order_version(table.default_sort_order_id());
    reserve_bytes(context, &mut budget, schema_version.len())?;
    reserve_bytes(context, &mut budget, partition_spec_version.len())?;
    reserve_bytes(context, &mut budget, sort_order_version.len())?;
    let fields = target
        .fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let connector_field_id = Bytes::copy_from_slice(&field.field_id.to_be_bytes());
            reserve_bytes(context, &mut budget, 32)?;
            reserve_bytes(context, &mut budget, connector_field_id.len())?;
            reserve(context, &mut budget, &field.name)?;
            reserve_bytes(context, &mut budget, field.source_type.retained_bytes())?;
            Ok((
                u32::try_from(ordinal)
                    .map_err(|_| exhausted("MV physical field ordinal exceeds u32"))?,
                IcebergStorageSourceField {
                    connector_field_id,
                    name: field.name,
                    source_type: field.source_type,
                    nullable: field.nullable,
                },
            ))
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    let partition_fields = exact_partition_fields(&target.partition)?;
    for field in &partition_fields {
        reserve_bytes(context, &mut budget, 48)?;
        reserve_bytes(context, &mut budget, field.partition_field_id().len())?;
        reserve_bytes(context, &mut budget, field.source_target_field_id().len())?;
    }
    validate_context(context)?;
    Ok(IcebergStorageExactSchemaObservation {
        object_id,
        metadata_version,
        schema_version,
        partition_spec_version,
        sort_order_version,
        format_v3: target.format_v3,
        fields,
        partition_fields,
    })
}

pub(crate) fn prepared_create_partition_fields(
    table: &TableMetadata,
    context: &ConnectorRequestContext,
) -> Result<Vec<MvExactPartitionField>, ConnectorError> {
    let observed = target_observation(table, context)?;
    exact_partition_fields(&observed.partition)
}

fn exact_partition_fields(
    partition: &IcebergStoragePartitionContract,
) -> Result<Vec<MvExactPartitionField>, ConnectorError> {
    partition
        .fields
        .iter()
        .map(|field| {
            let transform = match &field.transform {
                IcebergStoragePartitionTransform::Identity => MvExactPartitionTransform::Identity,
                IcebergStoragePartitionTransform::Year => MvExactPartitionTransform::Year,
                IcebergStoragePartitionTransform::Month => MvExactPartitionTransform::Month,
                IcebergStoragePartitionTransform::Day => MvExactPartitionTransform::Day,
                IcebergStoragePartitionTransform::Hour => MvExactPartitionTransform::Hour,
                IcebergStoragePartitionTransform::Bucket { num_buckets } => {
                    MvExactPartitionTransform::Bucket {
                        num_buckets: *num_buckets,
                    }
                }
                IcebergStoragePartitionTransform::Truncate { width } => {
                    MvExactPartitionTransform::Truncate { width: *width }
                }
                IcebergStoragePartitionTransform::Void => MvExactPartitionTransform::Void,
            };
            MvExactPartitionField::try_new(
                Bytes::copy_from_slice(&field.partition_field_id.to_be_bytes()),
                Bytes::copy_from_slice(&field.source_target_field_id.to_be_bytes()),
                transform,
            )
        })
        .collect()
}

/// Iceberg's admitted metadata version is little-endian. CREATE and later
/// exact observations must persist and compare this same connector encoding.
pub(crate) fn exact_schema_version(schema_id: i32) -> Bytes {
    Bytes::copy_from_slice(&schema_id.to_le_bytes())
}

pub(crate) fn exact_partition_spec_version(spec_id: i32) -> Bytes {
    Bytes::copy_from_slice(&spec_id.to_le_bytes())
}

pub(crate) fn exact_sort_order_version(sort_order_id: i64) -> Bytes {
    Bytes::copy_from_slice(&sort_order_id.to_le_bytes())
}

#[derive(Deserialize)]
struct TableHandlePayload {
    namespace: String,
    table: String,
    metadata_location: Option<String>,
    table_info: Option<IcebergTableInfo>,
}

fn decoded_table(
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: &ConnectorRequestContext,
) -> Result<TableMetadata, ConnectorError> {
    decoded_table_generation(exact_lease, metadata, context).map(|(table, _)| table)
}

fn decoded_table_generation(
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: &ConnectorRequestContext,
) -> Result<(TableMetadata, Option<String>), ConnectorError> {
    validate_context(context)?;
    if exact_lease.binding().descriptor().catalog_name != metadata.identity.catalog_name
        || metadata.table.owner() != &metadata.identity.catalog_name
    {
        return Err(invalid(
            "Iceberg storage inspection metadata does not belong to the retained generation",
        ));
    }
    let payload: TableHandlePayload = crate::metadata_json::from_slice(metadata.table.payload())
        .map_err(|error| {
            corrupt(format!(
                "decode Iceberg table handle for storage inspection: {error}"
            ))
        })?;
    if payload.namespace != metadata.identity.namespace.as_ref()
        || payload.table != metadata.identity.table.as_ref()
    {
        return Err(corrupt(
            "Iceberg storage inspection table handle identity does not match loaded metadata",
        ));
    }
    let table_info = payload
        .table_info
        .ok_or_else(|| corrupt("Iceberg storage inspection handle has no frozen table metadata"))?;
    if table_info.namespace != payload.namespace || table_info.table != payload.table {
        return Err(corrupt(
            "Iceberg storage inspection frozen table identity is inconsistent",
        ));
    }
    let serialized = table_info.serialized_metadata.ok_or_else(|| {
        corrupt("Iceberg storage inspection handle has no serialized table metadata")
    })?;
    if serialized.len() > context.max_total_payload_bytes() {
        return Err(exhausted(
            "Iceberg storage inspection metadata exceeds the request payload budget",
        ));
    }
    let table = crate::metadata_json::from_metadata_str(&serialized).map_err(|error| {
        corrupt(format!(
            "decode Iceberg storage inspection metadata: {error}"
        ))
    })?;
    Ok((table, payload.metadata_location))
}

fn partition_transform(
    transform: &Transform,
) -> Result<IcebergStoragePartitionTransform, ConnectorError> {
    match transform {
        Transform::Identity => Ok(IcebergStoragePartitionTransform::Identity),
        Transform::Year => Ok(IcebergStoragePartitionTransform::Year),
        Transform::Month => Ok(IcebergStoragePartitionTransform::Month),
        Transform::Day => Ok(IcebergStoragePartitionTransform::Day),
        Transform::Hour => Ok(IcebergStoragePartitionTransform::Hour),
        Transform::Bucket(num_buckets) => Ok(IcebergStoragePartitionTransform::Bucket {
            num_buckets: *num_buckets,
        }),
        Transform::Truncate(width) => {
            Ok(IcebergStoragePartitionTransform::Truncate { width: *width })
        }
        Transform::Void => Ok(IcebergStoragePartitionTransform::Void),
        Transform::Unknown => Err(corrupt(
            "Iceberg storage inspection cannot project an unknown partition transform",
        )),
    }
}

fn validate_context(context: &ConnectorRequestContext) -> Result<(), ConnectorError> {
    if context.is_cancelled() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Cancelled,
            "Iceberg storage inspection request was cancelled",
        ));
    }
    if Instant::now() >= context.deadline() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::DeadlineExceeded,
            "Iceberg storage inspection request deadline elapsed",
        ));
    }
    Ok(())
}

fn reserve(
    context: &ConnectorRequestContext,
    budget: &mut usize,
    value: &str,
) -> Result<(), ConnectorError> {
    reserve_bytes(context, budget, value.len())
}

pub(crate) fn reserve_bytes(
    context: &ConnectorRequestContext,
    budget: &mut usize,
    additional: usize,
) -> Result<(), ConnectorError> {
    *budget = budget
        .checked_add(additional)
        .ok_or_else(|| exhausted("Iceberg storage inspection payload accounting overflowed"))?;
    if *budget > context.max_total_payload_bytes() {
        return Err(exhausted(
            "Iceberg storage inspection facts exceed the request payload budget",
        ));
    }
    Ok(())
}

fn iceberg_object_id_from_uuid(uuid: String) -> Result<ConnectorTableObjectId, ConnectorError> {
    ConnectorTableObjectId::try_new(Bytes::from(uuid)).map_err(|error| {
        ConnectorError::new(
            error.kind(),
            format!("Iceberg table UUID cannot form an object ID: {error}"),
        )
    })
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn exhausted(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use novarocks_connector_types::ConnectorErrorKind;

    use crate::iceberg::spec::{
        FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
    };

    use super::*;

    fn context(max_total_payload_bytes: usize) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            max_total_payload_bytes.min(1024),
            max_total_payload_bytes,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    fn metadata(properties: HashMap<String, String>) -> TableMetadata {
        metadata_with_format(FormatVersion::V2, properties)
    }

    fn metadata_with_format(
        format_version: FormatVersion,
        properties: HashMap<String, String>,
    ) -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema");
        TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///storage-inspector-test".to_string(),
            format_version,
            properties,
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata
    }

    #[test]
    fn target_projection_preserves_field_identity_and_nullability() {
        let observed = target_observation(&metadata(HashMap::new()), &context(4096))
            .expect("target observation");
        assert_eq!(observed.fields.len(), 2);
        assert_eq!(observed.fields[0].field_id, 1);
        assert_eq!(observed.fields[0].name, "id");
        use novarocks_connector_types::{IcebergSourcePrimitive, IcebergSourceTypeNode};
        let ConnectorSourceType::Iceberg(source_type) = &observed.fields[0].source_type;
        assert_eq!(
            source_type.nodes(),
            &[IcebergSourceTypeNode::Primitive(
                IcebergSourcePrimitive::Long
            )],
        );
        assert!(!observed.fields[0].nullable);
        assert_eq!(observed.fields[1].name, "name");
        assert!(observed.fields[1].nullable);
        assert!(observed.partition.fields.is_empty());
        assert!(!observed.format_v3);
    }

    #[test]
    fn create_source_projection_keeps_opaque_connector_field_ids() {
        let observed = create_source_observation(&metadata(HashMap::new()), &context(4096))
            .expect("source observation");
        assert_eq!(observed.fields.len(), 2);
        assert_eq!(
            observed.fields[0].connector_field_id,
            Bytes::copy_from_slice(&1_i32.to_be_bytes())
        );
        assert_eq!(
            observed.fields[1].connector_field_id,
            Bytes::copy_from_slice(&2_i32.to_be_bytes())
        );
        assert!(!observed.schema_version.is_empty());
    }

    #[test]
    fn exact_partition_fields_preserve_opaque_ids_and_typed_transforms() {
        let partition = IcebergStoragePartitionContract {
            target_spec_id: 19,
            fields: vec![
                IcebergStoragePartitionField {
                    partition_field_id: 1002,
                    partition_field_name: "by_id".into(),
                    source_target_field_id: 7,
                    source_column_name: "id".into(),
                    transform: IcebergStoragePartitionTransform::Bucket { num_buckets: 8 },
                },
                IcebergStoragePartitionField {
                    partition_field_id: 1003,
                    partition_field_name: "retired".into(),
                    source_target_field_id: 9,
                    source_column_name: "old".into(),
                    transform: IcebergStoragePartitionTransform::Void,
                },
            ],
        };
        let fields = exact_partition_fields(&partition).unwrap();
        assert_eq!(
            fields[0].partition_field_id(),
            &Bytes::copy_from_slice(&1002_i32.to_be_bytes())
        );
        assert_eq!(
            fields[0].source_target_field_id(),
            &Bytes::copy_from_slice(&7_i32.to_be_bytes())
        );
        assert_eq!(
            fields[0].transform(),
            &MvExactPartitionTransform::Bucket { num_buckets: 8 }
        );
        assert_eq!(fields[1].transform(), &MvExactPartitionTransform::Void);
    }

    #[test]
    fn exact_schema_uses_the_same_metadata_version_as_document_observation() {
        let table = metadata(HashMap::new());
        let location = "file:///warehouse/db/t/metadata/v7.metadata.json";
        let observed = exact_schema_observation(&table, Some(location), &context(4096)).unwrap();
        let source = create_source_observation(&table, &context(4096)).unwrap();
        assert_eq!(
            observed.metadata_version,
            crate::document_storage::observation::committed_version_from_metadata(
                &table,
                Some(location)
            )
            .unwrap()
        );
        assert_eq!(observed.object_id, source.object_id);
        assert_eq!(observed.schema_version, source.schema_version);
        assert_eq!(
            observed.partition_spec_version,
            Bytes::copy_from_slice(&table.default_partition_spec().spec_id().to_le_bytes())
        );
        for ((ordinal, actual), expected) in observed.fields.iter().zip(&source.fields) {
            assert_eq!(actual, expected);
            assert_eq!(
                *ordinal as usize,
                observed
                    .fields
                    .iter()
                    .position(|(_, field)| field == actual)
                    .unwrap()
            );
        }
        let later = exact_schema_observation(
            &table,
            Some("file:///warehouse/db/t/metadata/v8.metadata.json"),
            &context(4096),
        )
        .unwrap();
        assert_ne!(observed.metadata_version, later.metadata_version);
        assert_eq!(observed.schema_version, later.schema_version);
    }

    #[test]
    fn nonzero_create_versions_match_the_admitted_exact_schema_encoding() {
        let schema_id = 0x0102_0304_i32;
        let spec_id = 0x0506_0708_i32;
        assert_eq!(
            exact_schema_version(schema_id),
            Bytes::from_static(&[4, 3, 2, 1])
        );
        assert_eq!(
            exact_partition_spec_version(spec_id),
            Bytes::from_static(&[8, 7, 6, 5])
        );
        assert_eq!(
            exact_sort_order_version(0x0102_0304_0506_0708_i64),
            Bytes::from_static(&[8, 7, 6, 5, 4, 3, 2, 1])
        );
    }

    #[test]
    fn exact_layout_observation_tracks_a_sort_only_change() {
        use crate::iceberg::spec::{NullOrder, SortDirection, SortField, Transform};

        let table = metadata(HashMap::new());
        let sort = SortOrder::builder()
            .with_sort_field(SortField {
                source_id: 1,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::Last,
            })
            .build(table.current_schema())
            .unwrap();
        let sorted = table
            .clone()
            .into_builder(None)
            .add_sort_order(sort)
            .and_then(|builder| builder.set_default_sort_order(-1))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let before =
            exact_schema_observation(&table, Some("file:///v1.json"), &context(4096)).unwrap();
        let after =
            exact_schema_observation(&sorted, Some("file:///v2.json"), &context(4096)).unwrap();
        assert_eq!(before.object_id, after.object_id);
        assert_eq!(before.schema_version, after.schema_version);
        assert_eq!(before.partition_spec_version, after.partition_spec_version);
        assert_eq!(
            before.sort_order_version,
            Bytes::copy_from_slice(&0_i64.to_le_bytes())
        );
        assert_eq!(
            after.sort_order_version,
            Bytes::copy_from_slice(&sorted.default_sort_order_id().to_le_bytes())
        );
        assert_ne!(before.sort_order_version, after.sort_order_version);
    }

    #[test]
    fn exact_schema_rejects_uncommitted_handles_and_budget_exhaustion() {
        let table = metadata(HashMap::new());
        for location in [None, Some("")] {
            assert_eq!(
                exact_schema_observation(&table, location, &context(4096))
                    .unwrap_err()
                    .kind(),
                ConnectorErrorKind::CorruptData
            );
        }
        assert_eq!(
            exact_schema_observation(&table, Some("file:///v1.metadata.json"), &context(1))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn target_format_is_independent_of_row_lineage_property() {
        for properties in [
            HashMap::new(),
            HashMap::from([("write.row-lineage".to_string(), "false".to_string())]),
        ] {
            let observed = target_observation(
                &metadata_with_format(FormatVersion::V3, properties),
                &context(4096),
            )
            .expect("v3 target observation");
            assert!(observed.format_v3);
        }
    }

    #[test]
    fn upgraded_source_retains_the_pre_v3_snapshot_without_a_row_range() {
        let table = maintenance_metadata(
            vec![SnapshotFixture::new(11, 1_700_000_001_000).on_main()],
            HashMap::from([("write.row-lineage".to_string(), "true".to_string())]),
        )
        .into_builder(None)
        .upgrade_format_version(FormatVersion::V3)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let observation = create_source_observation(&table, &context(4096)).unwrap();
        assert_eq!(observation.format_version, FormatVersion::V3);
        assert_eq!(observation.selected_snapshot_id, Some(11));
        assert!(!observation.selected_snapshot_has_row_range);
    }

    #[test]
    fn unknown_partition_transform_fails_closed() {
        let error = partition_transform(&Transform::Unknown).expect_err("unknown transform");
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn refresh_base_projection_keeps_object_id_and_snapshot_from_one_metadata_value() {
        let table = maintenance_metadata(
            vec![SnapshotFixture::new(11, 1_700_000_001_000).on_main()],
            HashMap::new(),
        );
        let observed =
            refresh_base_observation(&table, &context(4096)).expect("refresh base observation");
        assert_eq!(
            observed.object_id.as_bytes().as_ref(),
            table.uuid().to_string().as_bytes()
        );
        assert_eq!(observed.current_snapshot_id, Some(11));
    }

    /// One snapshot to install, plus the ref (if any) that should point at it.
    ///
    /// A ref named `main` is what puts a snapshot into the snapshot log; every
    /// other ref leaves the snapshot reachable but unlogged.
    struct SnapshotFixture {
        snapshot_id: i64,
        timestamp_ms: i64,
        summary: Vec<(&'static str, &'static str)>,
        reference: Option<(&'static str, SnapshotRetention)>,
    }

    impl SnapshotFixture {
        fn new(snapshot_id: i64, timestamp_ms: i64) -> Self {
            Self {
                snapshot_id,
                timestamp_ms,
                summary: Vec::new(),
                reference: None,
            }
        }

        fn with_summary(mut self, summary: Vec<(&'static str, &'static str)>) -> Self {
            self.summary = summary;
            self
        }

        fn with_reference(mut self, name: &'static str, retention: SnapshotRetention) -> Self {
            self.reference = Some((name, retention));
            self
        }

        fn on_main(self) -> Self {
            self.with_reference("main", SnapshotRetention::branch(None, None, None))
        }
    }

    fn maintenance_metadata(
        snapshots: Vec<SnapshotFixture>,
        properties: HashMap<String, String>,
    ) -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let mut builder = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///maintenance-inspector-test".to_string(),
            FormatVersion::V2,
            properties,
        )
        .expect("metadata builder");

        for (index, fixture) in snapshots.into_iter().enumerate() {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(fixture.snapshot_id)
                .with_parent_snapshot_id(None)
                .with_sequence_number(index as i64 + 1)
                .with_timestamp_ms(fixture.timestamp_ms)
                .with_manifest_list(format!(
                    "file:///maintenance-inspector-test/metadata/snap-{}.avro",
                    fixture.snapshot_id
                ))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: fixture
                        .summary
                        .into_iter()
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .collect(),
                })
                .build();
            builder = builder.add_snapshot(snapshot).expect("add snapshot");
            if let Some((name, retention)) = fixture.reference {
                builder = builder
                    .set_ref(name, SnapshotReference::new(fixture.snapshot_id, retention))
                    .expect("set ref");
            }
        }

        builder.build().expect("build").metadata
    }

    /// The regression this projection exists to prevent: the snapshot log only
    /// records the default branch, so projecting it would drop the timestamp of
    /// every snapshot reachable only through another ref.
    #[test]
    fn maintenance_projection_reports_snapshots_missing_from_the_snapshot_log() {
        let table = maintenance_metadata(
            vec![
                SnapshotFixture::new(11, 1_700_000_001_000).on_main(),
                SnapshotFixture::new(22, 1_700_000_002_000)
                    .with_reference("audit", SnapshotRetention::branch(None, None, None)),
                SnapshotFixture::new(33, 1_700_000_003_000).with_reference(
                    "release",
                    SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                ),
            ],
            HashMap::new(),
        );

        // The fixture really does exercise the gap: the log knows only `main`.
        let logged: Vec<i64> = table
            .history()
            .iter()
            .map(|entry| entry.snapshot_id)
            .collect();
        assert_eq!(logged, vec![11]);

        let observed =
            maintenance_metadata_observation(&table, &context(4096)).expect("maintenance");
        assert_eq!(
            observed.snapshots,
            vec![
                IcebergStorageSnapshotInfo {
                    snapshot_id: 11,
                    timestamp_ms: 1_700_000_001_000,
                },
                IcebergStorageSnapshotInfo {
                    snapshot_id: 22,
                    timestamp_ms: 1_700_000_002_000,
                },
                IcebergStorageSnapshotInfo {
                    snapshot_id: 33,
                    timestamp_ms: 1_700_000_003_000,
                },
            ]
        );
        assert_eq!(observed.current_snapshot_id, Some(11));
    }

    #[test]
    fn maintenance_projection_counts_only_non_default_references() {
        let default_only = maintenance_metadata(
            vec![SnapshotFixture::new(11, 1_700_000_001_000).on_main()],
            HashMap::new(),
        );
        let observed =
            maintenance_metadata_observation(&default_only, &context(4096)).expect("maintenance");
        assert_eq!(observed.non_default_reference_count, 0);

        let with_extra_refs = maintenance_metadata(
            vec![
                SnapshotFixture::new(11, 1_700_000_001_000).on_main(),
                SnapshotFixture::new(22, 1_700_000_002_000)
                    .with_reference("audit", SnapshotRetention::branch(None, None, None)),
                SnapshotFixture::new(33, 1_700_000_003_000).with_reference(
                    "release",
                    SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                ),
            ],
            HashMap::new(),
        );
        let observed = maintenance_metadata_observation(&with_extra_refs, &context(4096))
            .expect("maintenance");
        assert_eq!(observed.non_default_reference_count, 2);
    }

    #[test]
    fn maintenance_projection_has_no_summary_counters_without_a_current_snapshot() {
        let table = maintenance_metadata(Vec::new(), HashMap::new());
        let observed =
            maintenance_metadata_observation(&table, &context(4096)).expect("maintenance");
        assert_eq!(observed.current_snapshot_id, None);
        assert!(observed.snapshots.is_empty());
        assert_eq!(observed.non_default_reference_count, 0);
        assert_eq!(observed.total_data_files, None);
        assert_eq!(observed.total_delete_files, None);
        assert_eq!(observed.total_files_size_bytes, None);
    }

    #[test]
    fn maintenance_projection_reads_summary_counters_and_ignores_unparsable_values() {
        let missing = maintenance_metadata(
            vec![SnapshotFixture::new(11, 1_700_000_001_000).on_main()],
            HashMap::new(),
        );
        let observed =
            maintenance_metadata_observation(&missing, &context(4096)).expect("maintenance");
        assert_eq!(observed.total_data_files, None);
        assert_eq!(observed.total_delete_files, None);
        assert_eq!(observed.total_files_size_bytes, None);

        let unparsable = maintenance_metadata(
            vec![
                SnapshotFixture::new(11, 1_700_000_001_000)
                    .with_summary(vec![
                        ("total-data-files", "many"),
                        ("total-delete-files", "-1"),
                        ("total-files-size", ""),
                    ])
                    .on_main(),
            ],
            HashMap::new(),
        );
        let observed =
            maintenance_metadata_observation(&unparsable, &context(4096)).expect("maintenance");
        assert_eq!(observed.total_data_files, None);
        assert_eq!(observed.total_delete_files, None);
        assert_eq!(observed.total_files_size_bytes, None);

        let valid = maintenance_metadata(
            vec![
                SnapshotFixture::new(11, 1_700_000_001_000)
                    .with_summary(vec![
                        ("total-data-files", "42"),
                        ("total-delete-files", " 7 "),
                        ("total-files-size", "104857600"),
                    ])
                    .on_main(),
            ],
            HashMap::new(),
        );
        let observed =
            maintenance_metadata_observation(&valid, &context(4096)).expect("maintenance");
        assert_eq!(observed.total_data_files, Some(42));
        assert_eq!(observed.total_delete_files, Some(7));
        assert_eq!(observed.total_files_size_bytes, Some(104_857_600));
    }

    fn observed_policy(properties: Vec<(&str, &str)>) -> IcebergStorageMaintenancePolicy {
        let table = maintenance_metadata(
            vec![SnapshotFixture::new(11, 1_700_000_001_000).on_main()],
            properties
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        );
        maintenance_metadata_observation(&table, &context(4096))
            .expect("maintenance")
            .policy
    }

    #[test]
    fn maintenance_policy_projection_distinguishes_absent_unparsable_and_declared_values() {
        assert_eq!(
            observed_policy(Vec::new()),
            IcebergStorageMaintenancePolicy::default()
        );

        let unparsable = observed_policy(vec![
            ("history.expire.max-snapshot-age-ms", "soon"),
            ("history.expire.min-snapshots-to-keep", "-1"),
            ("write.target-file-size-bytes", ""),
        ]);
        assert_eq!(unparsable.expire_max_snapshot_age_ms, None);
        assert_eq!(unparsable.expire_min_snapshots_to_keep, None);
        assert_eq!(unparsable.target_file_size_bytes, None);

        let declared = observed_policy(vec![
            ("history.expire.max-snapshot-age-ms", " 900000 "),
            ("history.expire.min-snapshots-to-keep", "3"),
            ("write.target-file-size-bytes", "268435456"),
        ]);
        assert_eq!(declared.expire_max_snapshot_age_ms, Some(900_000));
        assert_eq!(declared.expire_min_snapshots_to_keep, Some(3));
        assert_eq!(declared.target_file_size_bytes, Some(268_435_456));

        // The projection reports what the table declares. Clamping a zero up to
        // a usable minimum is the policy owner's job, not the observer's.
        let zeroed = observed_policy(vec![
            ("history.expire.max-snapshot-age-ms", "0"),
            ("history.expire.min-snapshots-to-keep", "0"),
            ("write.target-file-size-bytes", "0"),
        ]);
        assert_eq!(zeroed.expire_max_snapshot_age_ms, Some(0));
        assert_eq!(zeroed.expire_min_snapshots_to_keep, Some(0));
        assert_eq!(zeroed.target_file_size_bytes, Some(0));
    }

    #[test]
    fn maintenance_enabled_projection_treats_only_an_explicit_false_as_disabled() {
        assert_eq!(observed_policy(Vec::new()).maintenance_enabled, None);
        for disabled in ["false", "FALSE", " false ", "\tFalse\n"] {
            assert_eq!(
                observed_policy(vec![("novarocks.maintenance.enabled", disabled)])
                    .maintenance_enabled,
                Some(false),
                "`{disabled}` must read as disabled"
            );
        }
        for enabled in ["true", "TRUE", "", "no", "0"] {
            assert_eq!(
                observed_policy(vec![("novarocks.maintenance.enabled", enabled)])
                    .maintenance_enabled,
                Some(true),
                "`{enabled}` must read as enabled"
            );
        }
    }
}
