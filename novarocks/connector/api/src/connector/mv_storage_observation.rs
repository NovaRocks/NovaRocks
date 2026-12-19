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

//! Sealed, connector-neutral observations for materialized-view storage facts.
//!
//! A caller supplies a retained exact planning pin and the metadata loaded
//! through that lease. Implementations must project that already-sealed value;
//! they must not acquire a current generation, resolve a second table, or turn
//! this read-only observation into connector runtime IO. The consumer owns
//! durable decoding and policy. Connectors own their handles and provenance
//! encodings.

use std::collections::{BTreeMap, HashSet};

use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::{
    CatalogName, ConnectorCommittedVersion, ConnectorControlPlanningPin, ConnectorError,
    ConnectorErrorKind, ConnectorRequestContext, ConnectorSourceType, ConnectorTableIdentity,
    ConnectorTableMetadata, ConnectorTableObjectId,
};

pub const MAX_MV_OBSERVATION_FIELDS: usize = 4_096;
pub const MAX_MV_OBSERVATION_PARTITION_FIELDS: usize = 4_096;
pub const MAX_MV_OBSERVATION_REFS: usize = 1_024;
pub const MAX_MV_OBSERVATION_SNAPSHOTS: usize = 100_000;

const FIELD_FIXED_BYTES: usize = 32;
const PARTITION_FIELD_FIXED_BYTES: usize = 48;
const SNAPSHOT_BYTES: usize = 16;
const REF_FIXED_BYTES: usize = 16;
const MARKER_FIXED_BYTES: usize = 24;
const MAX_MV_SOURCE_FIELD_ID_BYTES: usize = 1024;

/// One coordinate in the analyzed source schema. The name verifies that the
/// original ordinal still selects the same field. Neither enters fact bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceFieldCoordinate {
    pub ordinal: u32,
    pub name: String,
}

/// A field or a whole subtree consumed by one analyzed relation occurrence.
/// Paths descend through structs. Lists/maps used as values are requested as a
/// whole subtree, including when SQL indexes or applies a lambda to them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceFieldPath {
    pub fields: Vec<MvSourceFieldCoordinate>,
    pub whole_subtree: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvSourceObjectKind {
    Table,
    MaterializedView,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvSourceFieldKind {
    Scalar,
    Struct,
    List,
    Map,
}

/// Only the selected path is described here. A struct header carries no child
/// count. Exact leaf parameters and any consumed subtree are in `leaf_type`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceFieldBinding {
    pub connector_field_id: Bytes,
    pub required: bool,
    pub kind: MvSourceFieldKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourcePathBinding {
    pub fields: Vec<MvSourceFieldBinding>,
    pub leaf_type: ConnectorSourceType,
    pub whole_subtree: bool,
    pub read_declaration: MvSourceBindingFact,
}

/// Row visibility evidence for the observed endpoint. A nonempty endpoint
/// requires the physical read/delete closure to prove mapping equivalence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvSourceEndpointVisibility {
    NoSnapshot,
    Unproven { snapshot_id: i64 },
}

/// The original Connector authors the domain, version and bytes. The digest
/// always describes these exact bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceBindingFact {
    bytes: Bytes,
    digest: [u8; 32],
}

impl MvSourceBindingFact {
    pub fn from_canonical_bytes(bytes: Vec<u8>) -> Self {
        let digest = Sha256::digest(&bytes).into();
        Self {
            bytes: Bytes::from(bytes),
            digest,
        }
    }

    pub fn canonical_bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub const fn sub_digest(&self) -> &[u8; 32] {
        &self.digest
    }
}

/// A1–A4 for one source occurrence. Response paths correspond exactly to the
/// request order. The Connector separately canonicalizes the unordered set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceBindingObservation {
    pub catalog_instance: CatalogName,
    pub object_id: ConnectorTableObjectId,
    pub object_kind: MvSourceObjectKind,
    pub paths: Vec<MvSourcePathBinding>,
    pub object_fact: MvSourceBindingFact,
    pub path_fact: MvSourceBindingFact,
    pub type_fact: MvSourceBindingFact,
    pub read_declarations_fact: MvSourceBindingFact,
    /// The complete Connector mapping, including hidden equality-delete keys.
    pub complete_name_mapping: Option<MvSourceBindingFact>,
    pub endpoint_visibility: MvSourceEndpointVisibility,
}

/// One source-schema field whose connector-owned identity is safe to persist
/// only through a consumer-owned document. The field's position in the
/// enclosing observation is a CREATE-time join coordinate, never an identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservedSourceField {
    connector_field_id: Bytes,
    name: String,
    source_type: ConnectorSourceType,
    nullable: bool,
}

/// One partition field from the same exact connector metadata generation as
/// the physical schema. Both identities remain connector-opaque to consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvExactPartitionField {
    partition_field_id: Bytes,
    source_target_field_id: Bytes,
    transform: MvExactPartitionTransform,
}

impl MvExactPartitionField {
    pub fn try_new(
        partition_field_id: Bytes,
        source_target_field_id: Bytes,
        transform: MvExactPartitionTransform,
    ) -> Result<Self, ConnectorError> {
        if partition_field_id.is_empty()
            || source_target_field_id.is_empty()
            || partition_field_id.len() > MAX_MV_SOURCE_FIELD_ID_BYTES
            || source_target_field_id.len() > MAX_MV_SOURCE_FIELD_ID_BYTES
        {
            return corrupt("MV exact partition field has an empty or oversized identity");
        }
        if matches!(
            transform,
            MvExactPartitionTransform::Bucket { num_buckets: 0 }
                | MvExactPartitionTransform::Truncate { width: 0 }
        ) {
            return corrupt("MV exact partition field has an invalid transform parameter");
        }
        Ok(Self {
            partition_field_id,
            source_target_field_id,
            transform,
        })
    }

    pub const fn partition_field_id(&self) -> &Bytes {
        &self.partition_field_id
    }

    pub const fn source_target_field_id(&self) -> &Bytes {
        &self.source_target_field_id
    }

    pub const fn transform(&self) -> &MvExactPartitionTransform {
        &self.transform
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvExactPartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket { num_buckets: u32 },
    Truncate { width: u32 },
    Void,
}

impl MvObservedSourceField {
    pub fn try_new(
        connector_field_id: Bytes,
        name: String,
        source_type: ConnectorSourceType,
        nullable: bool,
    ) -> Result<Self, ConnectorError> {
        if connector_field_id.is_empty()
            || connector_field_id.len() > MAX_MV_SOURCE_FIELD_ID_BYTES
            || name.trim().is_empty()
        {
            return corrupt(
                "MV source field observation has an empty or oversized identity or schema fact",
            );
        }
        Ok(Self {
            connector_field_id,
            name,
            source_type,
            nullable,
        })
    }

    pub const fn connector_field_id(&self) -> &Bytes {
        &self.connector_field_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn source_type(&self) -> &ConnectorSourceType {
        &self.source_type
    }

    fn retained_type_bytes(&self) -> usize {
        self.source_type.retained_bytes()
    }

    pub const fn nullable(&self) -> bool {
        self.nullable
    }
}

/// Exact table format observed by the source connector.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvSourceFormatVersion {
    V1,
    V2,
    V3,
}

/// A connector projection from the same exact planning pin and metadata
/// generation and its selected source schema. Target partition layout and OCC
/// are separate observations. Coordinator stamps SQL relation occurrences onto
/// these fields; connectors never receive or infer SQL aliases.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSourceSchemaObservation {
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
    schema_version: Bytes,
    format_version: MvSourceFormatVersion,
    selected_snapshot_id: Option<i64>,
    selected_snapshot_has_row_range: bool,
    fields: Vec<MvObservedSourceField>,
}

impl MvSourceSchemaObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
        schema_version: Bytes,
        format_version: MvSourceFormatVersion,
        selected_snapshot_id: Option<i64>,
        selected_snapshot_has_row_range: bool,
        fields: Vec<MvObservedSourceField>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        validate_table(&table, "MV source schema")?;
        if selected_snapshot_has_row_range && format_version != MvSourceFormatVersion::V3 {
            return corrupt("MV source snapshot row range requires its observed v3 format");
        }
        if selected_snapshot_id.is_some_and(|id| id < 0)
            || (selected_snapshot_has_row_range && selected_snapshot_id.is_none())
        {
            return corrupt("MV source snapshot row range has no valid selected snapshot ID");
        }
        if schema_version.is_empty() || fields.is_empty() {
            return corrupt("MV CREATE source observation has no schema version or fields");
        }
        if fields.len() > MAX_MV_OBSERVATION_FIELDS {
            return exhausted("MV CREATE source observation exceeds the field limit");
        }
        let mut used = 0usize;
        reserve(
            &mut used,
            object_id.as_bytes().len(),
            context,
            "MV CREATE source",
        )?;
        reserve(&mut used, schema_version.len(), context, "MV CREATE source")?;
        let mut identities = HashSet::with_capacity(fields.len());
        for field in &fields {
            if !identities.insert(field.connector_field_id().as_ref()) {
                return corrupt(
                    "MV CREATE source observation has duplicate connector field identities",
                );
            }
            reserve(
                &mut used,
                FIELD_FIXED_BYTES
                    .saturating_add(field.connector_field_id().len())
                    .saturating_add(field.name().len())
                    .saturating_add(field.retained_type_bytes()),
                context,
                "MV CREATE source",
            )?;
        }
        validate_context(context)?;
        Ok(Self {
            table,
            object_id,
            schema_version,
            format_version,
            selected_snapshot_id,
            selected_snapshot_has_row_range,
            fields,
        })
    }

    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub const fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }

    pub const fn schema_version(&self) -> &Bytes {
        &self.schema_version
    }

    pub const fn format_version(&self) -> MvSourceFormatVersion {
        self.format_version
    }

    /// The exact selected source snapshot; `None` means no snapshot exists.
    pub const fn selected_snapshot_id(&self) -> Option<i64> {
        self.selected_snapshot_id
    }

    /// Whether that snapshot records its v3 row-ID allocation range.
    pub const fn selected_snapshot_has_row_range(&self) -> bool {
        self.selected_snapshot_has_row_range
    }

    pub fn fields(&self) -> &[MvObservedSourceField] {
        &self.fields
    }
}

/// One target-schema field projected from sealed connector metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservedField {
    field_id: i32,
    name: String,
    source_type: ConnectorSourceType,
    nullable: bool,
}

impl MvObservedField {
    pub fn new(
        field_id: i32,
        name: String,
        source_type: ConnectorSourceType,
        nullable: bool,
    ) -> Self {
        Self {
            field_id,
            name,
            source_type,
            nullable,
        }
    }

    pub const fn field_id(&self) -> i32 {
        self.field_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn source_type(&self) -> &ConnectorSourceType {
        &self.source_type
    }

    fn retained_type_bytes(&self) -> usize {
        self.source_type.retained_bytes()
    }

    pub const fn nullable(&self) -> bool {
        self.nullable
    }
}

/// Connector-neutral partition transform consumed by the coordinator converter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvObservedPartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket {
        num_buckets: u32,
    },
    Truncate {
        width: u32,
    },
    Void,
    /// Preserved exactly so the consumer can reject an unsupported transform.
    Unsupported(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservedPartitionField {
    partition_field_id: i32,
    partition_field_name: String,
    source_target_field_id: i32,
    source_column_name: String,
    transform: MvObservedPartitionTransform,
}

impl MvObservedPartitionField {
    pub fn new(
        partition_field_id: i32,
        partition_field_name: String,
        source_target_field_id: i32,
        source_column_name: String,
        transform: MvObservedPartitionTransform,
    ) -> Self {
        Self {
            partition_field_id,
            partition_field_name,
            source_target_field_id,
            source_column_name,
            transform,
        }
    }

    pub const fn partition_field_id(&self) -> i32 {
        self.partition_field_id
    }

    pub fn partition_field_name(&self) -> &str {
        &self.partition_field_name
    }

    pub const fn source_target_field_id(&self) -> i32 {
        self.source_target_field_id
    }

    pub fn source_column_name(&self) -> &str {
        &self.source_column_name
    }

    pub const fn transform(&self) -> &MvObservedPartitionTransform {
        &self.transform
    }
}

/// Default partition specification observed with a target schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservedPartitionSpec {
    spec_id: i32,
    fields: Vec<MvObservedPartitionField>,
}

impl MvObservedPartitionSpec {
    pub fn new(spec_id: i32, fields: Vec<MvObservedPartitionField>) -> Self {
        Self { spec_id, fields }
    }

    pub const fn spec_id(&self) -> i32 {
        self.spec_id
    }

    pub fn fields(&self) -> &[MvObservedPartitionField] {
        &self.fields
    }
}

/// Exact target facts observed immediately after creation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvCreatedTargetObservation {
    table: ConnectorTableIdentity,
    table_uuid: String,
    schema_id: i32,
    fields: Vec<MvObservedField>,
    partition: MvObservedPartitionSpec,
}

impl MvCreatedTargetObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        table_uuid: String,
        schema_id: i32,
        fields: Vec<MvObservedField>,
        partition: MvObservedPartitionSpec,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        validate_table(&table, "created MV target")?;
        require_non_empty(&table_uuid, "created MV target UUID")?;
        if schema_id < 0 {
            return corrupt("created MV target observation has a negative schema ID");
        }
        validate_fields_and_partition(&fields, &partition, context, "created MV target")?;
        Ok(Self {
            table,
            table_uuid,
            schema_id,
            fields,
            partition,
        })
    }

    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn table_uuid(&self) -> &str {
        &self.table_uuid
    }
    pub const fn schema_id(&self) -> i32 {
        self.schema_id
    }
    pub fn fields(&self) -> &[MvObservedField] {
        &self.fields
    }
    pub const fn partition(&self) -> &MvObservedPartitionSpec {
        &self.partition
    }
}

/// Exact physical layout facts from one retained metadata handle. Opaque
/// identities must use the same connector encoding as CREATE source bindings.
/// Each field carries its connector physical ordinal; consumers must not infer
/// identity or ordinal from a name, numeric field ID, or enumeration order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvSchemaValidationObservation {
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
    metadata_version: ConnectorCommittedVersion,
    schema_version: Bytes,
    partition_spec_version: Bytes,
    sort_order_version: Bytes,
    format_v3: bool,
    fields: Vec<(u32, MvObservedSourceField)>,
    partition_fields: Vec<MvExactPartitionField>,
}

impl MvSchemaValidationObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
        metadata_version: ConnectorCommittedVersion,
        schema_version: Bytes,
        partition_spec_version: Bytes,
        sort_order_version: Bytes,
        format_v3: bool,
        fields: Vec<(u32, MvObservedSourceField)>,
        partition_fields: Vec<MvExactPartitionField>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        validate_table(&table, "MV exact schema")?;
        metadata_version.validate()?;
        if schema_version.is_empty()
            || partition_spec_version.is_empty()
            || sort_order_version.is_empty()
            || fields.is_empty()
        {
            return corrupt(
                "MV exact layout observation has missing schema, partition, sort order, or field facts",
            );
        }
        if fields.len() > MAX_MV_OBSERVATION_FIELDS {
            return exhausted("MV exact schema observation exceeds the field limit");
        }
        if partition_fields.len() > MAX_MV_OBSERVATION_PARTITION_FIELDS {
            return exhausted("MV exact schema observation exceeds the partition field limit");
        }
        let mut used = 0;
        for size in [
            object_id.as_bytes().len(),
            metadata_version.payload().len(),
            schema_version.len(),
            partition_spec_version.len(),
            sort_order_version.len(),
        ] {
            reserve(&mut used, size, context, "MV exact schema")?;
        }
        let mut ids = HashSet::new();
        let mut ordinals = HashSet::new();
        let mut names = HashSet::new();
        for (ordinal, field) in &fields {
            if !ids.insert(field.connector_field_id())
                || !ordinals.insert(*ordinal)
                || !names.insert(field.name().to_ascii_lowercase())
            {
                return corrupt(
                    "MV exact schema observation has duplicate field identity, ordinal, or name",
                );
            }
            reserve(
                &mut used,
                FIELD_FIXED_BYTES
                    .saturating_add(field.connector_field_id().len())
                    .saturating_add(field.name().len())
                    .saturating_add(field.retained_type_bytes()),
                context,
                "MV exact schema",
            )?;
        }
        let mut partition_ids = HashSet::with_capacity(partition_fields.len());
        for partition_field in &partition_fields {
            if !partition_ids.insert(partition_field.partition_field_id())
                || !ids.contains(partition_field.source_target_field_id())
            {
                return corrupt(
                    "MV exact schema observation has a duplicate partition identity or missing source field",
                );
            }
            reserve(
                &mut used,
                PARTITION_FIELD_FIXED_BYTES
                    .saturating_add(partition_field.partition_field_id().len())
                    .saturating_add(partition_field.source_target_field_id().len()),
                context,
                "MV exact schema",
            )?;
        }
        validate_context(context)?;
        Ok(Self {
            table,
            object_id,
            metadata_version,
            schema_version,
            partition_spec_version,
            sort_order_version,
            format_v3,
            fields,
            partition_fields,
        })
    }

    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }
    pub fn metadata_version(&self) -> &ConnectorCommittedVersion {
        &self.metadata_version
    }
    pub fn schema_version(&self) -> &Bytes {
        &self.schema_version
    }
    pub fn partition_spec_version(&self) -> &Bytes {
        &self.partition_spec_version
    }
    pub fn sort_order_version(&self) -> &Bytes {
        &self.sort_order_version
    }
    pub const fn is_format_v3(&self) -> bool {
        self.format_v3
    }
    pub fn fields(&self) -> &[(u32, MvObservedSourceField)] {
        &self.fields
    }
    pub fn partition_fields(&self) -> &[MvExactPartitionField] {
        &self.partition_fields
    }
}

/// Opaque physical identity and current snapshot projected from one exact base
/// metadata value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvRefreshBaseObservation {
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
    current_snapshot_id: Option<i64>,
}

impl MvRefreshBaseObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
        current_snapshot_id: Option<i64>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        validate_table(&table, "MV refresh base")?;
        if current_snapshot_id.is_some_and(|id| id < 0) {
            return corrupt("MV refresh base observation has a negative current snapshot ID");
        }
        Ok(Self {
            table,
            object_id,
            current_snapshot_id,
        })
    }
    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub const fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }
    pub const fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvObservedRefreshMarker {
    pub publication_id: super::LakePublicationId,
}

/// Exact target facts required by refresh application.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvRefreshTargetObservation {
    table: ConnectorTableIdentity,
    table_uuid: String,
    schema_id: i32,
    partition: MvObservedPartitionSpec,
    current_snapshot_id: Option<i64>,
    ref_snapshot_ids: BTreeMap<String, i64>,
    field_ids: Vec<i32>,
    main_ancestor_snapshot_ids: Vec<i64>,
    snapshot_markers: BTreeMap<i64, MvObservedRefreshMarker>,
}

impl MvRefreshTargetObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        table_uuid: String,
        schema_id: i32,
        partition: MvObservedPartitionSpec,
        current_snapshot_id: Option<i64>,
        ref_snapshot_ids: BTreeMap<String, i64>,
        field_ids: Vec<i32>,
        main_ancestor_snapshot_ids: Vec<i64>,
        snapshot_markers: BTreeMap<i64, MvObservedRefreshMarker>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        validate_table(&table, "MV refresh target")?;
        require_non_empty(&table_uuid, "MV refresh target UUID")?;
        if schema_id < 0 || current_snapshot_id.is_some_and(|id| id < 0) {
            return corrupt("MV refresh target observation has a negative schema or snapshot ID");
        }
        if ref_snapshot_ids.len() > MAX_MV_OBSERVATION_REFS {
            return exhausted("MV refresh target observation exceeds the ref bound");
        }
        if field_ids.len() > MAX_MV_OBSERVATION_FIELDS
            || main_ancestor_snapshot_ids.len() > MAX_MV_OBSERVATION_SNAPSHOTS
            || snapshot_markers.len() > MAX_MV_OBSERVATION_SNAPSHOTS
        {
            return exhausted("MV refresh target observation exceeds a collection bound");
        }
        let mut used = 0;
        let mut ids = HashSet::with_capacity(field_ids.len());
        for field_id in &field_ids {
            if !ids.insert(*field_id) {
                return corrupt("MV refresh target observation has duplicate field IDs");
            }
        }
        for (name, snapshot_id) in &ref_snapshot_ids {
            require_non_empty(name, "MV refresh target ref name")?;
            if *snapshot_id < 0 {
                return corrupt("MV refresh target ref has a negative snapshot ID");
            }
            reserve(
                &mut used,
                REF_FIXED_BYTES + name.len(),
                context,
                "MV refresh target refs",
            )?;
        }
        for snapshot_id in &main_ancestor_snapshot_ids {
            if *snapshot_id < 0 {
                return corrupt("MV refresh target lineage has a negative snapshot ID");
            }
            reserve(&mut used, 8, context, "MV refresh target lineage")?;
        }
        for snapshot_id in snapshot_markers.keys() {
            if *snapshot_id < 0 {
                return corrupt("MV refresh target marker has a negative snapshot ID");
            }
            reserve(
                &mut used,
                MARKER_FIXED_BYTES,
                context,
                "MV refresh target markers",
            )?;
        }
        Ok(Self {
            table,
            table_uuid,
            schema_id,
            partition,
            current_snapshot_id,
            ref_snapshot_ids,
            field_ids,
            main_ancestor_snapshot_ids,
            snapshot_markers,
        })
    }
    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn table_uuid(&self) -> &str {
        &self.table_uuid
    }
    pub const fn schema_id(&self) -> i32 {
        self.schema_id
    }
    pub const fn partition(&self) -> &MvObservedPartitionSpec {
        &self.partition
    }
    pub const fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
    pub fn ref_snapshot_ids(&self) -> &BTreeMap<String, i64> {
        &self.ref_snapshot_ids
    }
    pub fn field_ids(&self) -> &[i32] {
        &self.field_ids
    }
    pub fn main_ancestor_snapshot_ids(&self) -> &[i64] {
        &self.main_ancestor_snapshot_ids
    }
    pub fn snapshot_marker(&self, snapshot_id: i64) -> Option<&MvObservedRefreshMarker> {
        self.snapshot_markers.get(&snapshot_id)
    }

    /// All refresh markers carried by this bounded observation.
    ///
    /// The coordinator converts these connector-neutral facts into its durable
    /// refresh application representation; it does not resolve any additional
    /// metadata while doing so.
    pub fn snapshot_markers(&self) -> &BTreeMap<i64, MvObservedRefreshMarker> {
        &self.snapshot_markers
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MvObservedSnapshot {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
}

/// Exact declared values. The consumer, never a connector projection, supplies
/// defaults and policy clamping.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MvObservedMaintenancePolicy {
    pub maintenance_enabled: Option<bool>,
    pub expire_max_snapshot_age_ms: Option<i64>,
    pub expire_min_snapshots_to_keep: Option<u32>,
    pub target_file_size_bytes: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvMaintenanceMetadataObservation {
    current_snapshot_id: Option<i64>,
    snapshots: Vec<MvObservedSnapshot>,
    non_default_reference_count: usize,
    total_data_files: Option<u64>,
    total_delete_files: Option<u64>,
    total_files_size_bytes: Option<u64>,
    policy: MvObservedMaintenancePolicy,
}

impl MvMaintenanceMetadataObservation {
    pub fn try_new(
        current_snapshot_id: Option<i64>,
        snapshots: Vec<MvObservedSnapshot>,
        non_default_reference_count: usize,
        total_data_files: Option<u64>,
        total_delete_files: Option<u64>,
        total_files_size_bytes: Option<u64>,
        policy: MvObservedMaintenancePolicy,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_context(context)?;
        if snapshots.len() > MAX_MV_OBSERVATION_SNAPSHOTS {
            return exhausted("MV maintenance observation exceeds the snapshot bound");
        }
        if current_snapshot_id.is_some_and(|id| id < 0) {
            return corrupt("MV maintenance observation has a negative current snapshot ID");
        }
        let mut ids = HashSet::with_capacity(snapshots.len());
        let mut used = 0;
        for snapshot in &snapshots {
            if snapshot.snapshot_id < 0 || !ids.insert(snapshot.snapshot_id) {
                return corrupt("MV maintenance observation has an invalid snapshot ID");
            }
            reserve(
                &mut used,
                SNAPSHOT_BYTES,
                context,
                "MV maintenance observation",
            )?;
        }
        if let Some(id) = current_snapshot_id
            && !ids.contains(&id)
        {
            return corrupt("MV maintenance observation current snapshot is not retained");
        }
        Ok(Self {
            current_snapshot_id,
            snapshots,
            non_default_reference_count,
            total_data_files,
            total_delete_files,
            total_files_size_bytes,
            policy,
        })
    }
    pub const fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
    pub fn snapshots(&self) -> &[MvObservedSnapshot] {
        &self.snapshots
    }
    pub const fn non_default_reference_count(&self) -> usize {
        self.non_default_reference_count
    }
    pub const fn total_data_files(&self) -> Option<u64> {
        self.total_data_files
    }
    pub const fn total_delete_files(&self) -> Option<u64> {
        self.total_delete_files
    }
    pub const fn total_files_size_bytes(&self) -> Option<u64> {
        self.total_files_size_bytes
    }
    pub const fn policy(&self) -> &MvObservedMaintenancePolicy {
        &self.policy
    }
}

/// Consumer-owned port physically published by SPI. An implementation must
/// answer from the supplied exact lease and sealed metadata only.
// Design: ADR-0086 (docs/adr/ADR-0086-frontend-mv-storage-observation-spi-relocation.md)
pub trait MvStorageObservationPort: Send + Sync {
    fn map_prepared_storage(
        &self,
        _target: &super::ConnectorPreparedCreateDocumentTarget,
        _columns: &[novarocks_connector_types::MvStorageColumnRequest],
        _context: ConnectorRequestContext,
    ) -> Result<Vec<novarocks_connector_types::MvObservedStorageMapping>, ConnectorError> {
        Err(unavailable())
    }

    fn map_reset_storage(
        &self,
        _target: &super::ConnectorPreparedMvStorageReset,
        _columns: &[novarocks_connector_types::MvStorageColumnRequest],
        _context: ConnectorRequestContext,
    ) -> Result<Vec<novarocks_connector_types::MvObservedStorageMapping>, ConnectorError> {
        Err(unavailable())
    }

    fn observe_current_storage_mapping(
        &self,
        _exact_lease: &ConnectorControlPlanningPin,
        _metadata: &ConnectorTableMetadata,
        _columns: &[novarocks_connector_types::MvStorageColumnRequest],
        _context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::MvCurrentStorageMapping, ConnectorError> {
        Err(unavailable())
    }

    /// Projects storage declarations from an already selected historical schema.
    fn observe_snapshot_storage_mapping(
        &self,
        _exact_lease: &ConnectorControlPlanningPin,
        _metadata: &ConnectorTableMetadata,
        _snapshot: i64,
        _columns: &[novarocks_connector_types::MvStorageColumnRequest],
        _context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::MvCurrentStorageMapping, ConnectorError> {
        Err(unavailable())
    }

    /// Projects A1–A4 from the original observed table generation, without
    /// resolving another table or acquiring any I/O capability.
    fn observe_source_binding(
        &self,
        _exact_lease: &ConnectorControlPlanningPin,
        _metadata: &ConnectorTableMetadata,
        _paths: &[MvSourceFieldPath],
        _context: ConnectorRequestContext,
    ) -> Result<MvSourceBindingObservation, ConnectorError> {
        Err(unavailable())
    }

    /// Projects opaque source identities from the same retained generation as
    /// `metadata`. A caller must reject this observation if its table or schema
    /// version does not exactly match that admitted metadata.
    fn observe_source_schema(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, ConnectorError>;
    fn observe_created_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvCreatedTargetObservation, ConnectorError>;
    fn observe_schema_validation(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvSchemaValidationObservation, ConnectorError>;
    fn observe_refresh_base(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvRefreshBaseObservation, ConnectorError>;
    fn observe_refresh_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvRefreshTargetObservation, ConnectorError>;
    fn observe_maintenance_metadata(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvMaintenanceMetadataObservation, ConnectorError>;
}

/// Fail-closed composition default.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnavailableMvStorageObservationPort;

fn unavailable() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "MV storage observation port is not installed",
    )
}

impl MvStorageObservationPort for UnavailableMvStorageObservationPort {
    fn observe_source_schema(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, ConnectorError> {
        Err(unavailable())
    }
    fn observe_created_target(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvCreatedTargetObservation, ConnectorError> {
        Err(unavailable())
    }
    fn observe_schema_validation(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvSchemaValidationObservation, ConnectorError> {
        Err(unavailable())
    }
    fn observe_refresh_base(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvRefreshBaseObservation, ConnectorError> {
        Err(unavailable())
    }
    fn observe_refresh_target(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvRefreshTargetObservation, ConnectorError> {
        Err(unavailable())
    }
    fn observe_maintenance_metadata(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvMaintenanceMetadataObservation, ConnectorError> {
        Err(unavailable())
    }
}

fn validate_context(context: &ConnectorRequestContext) -> Result<(), ConnectorError> {
    if context.is_cancelled() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Cancelled,
            "MV storage observation request was cancelled",
        ));
    }
    if std::time::Instant::now() >= context.deadline() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::DeadlineExceeded,
            "MV storage observation request deadline elapsed",
        ));
    }
    Ok(())
}

fn validate_table(table: &ConnectorTableIdentity, subject: &str) -> Result<(), ConnectorError> {
    if table.namespace.trim().is_empty() || table.table.trim().is_empty() {
        return corrupt(format!("{subject} has an empty table identity"));
    }
    Ok(())
}

fn validate_fields_and_partition(
    fields: &[MvObservedField],
    partition: &MvObservedPartitionSpec,
    context: &ConnectorRequestContext,
    subject: &str,
) -> Result<(), ConnectorError> {
    if fields.is_empty() {
        return corrupt(format!("{subject} observation has no schema fields"));
    }
    if fields.len() > MAX_MV_OBSERVATION_FIELDS
        || partition.fields.len() > MAX_MV_OBSERVATION_PARTITION_FIELDS
    {
        return exhausted(format!("{subject} observation exceeds a field bound"));
    }
    if partition.spec_id < 0 {
        return corrupt(format!("{subject} partition has a negative spec ID"));
    }
    let mut used = 0;
    let mut ids = HashSet::with_capacity(fields.len());
    let mut names = HashSet::with_capacity(fields.len());
    for field in fields {
        require_non_empty(&field.name, "MV observed field name")?;
        if !ids.insert(field.field_id) || !names.insert(field.name.to_ascii_lowercase()) {
            return corrupt(format!("{subject} observation has duplicate schema fields"));
        }
        reserve(
            &mut used,
            FIELD_FIXED_BYTES
                .saturating_add(field.name.len())
                .saturating_add(field.retained_type_bytes()),
            context,
            subject,
        )?;
    }
    let mut partition_ids = HashSet::with_capacity(partition.fields.len());
    let mut partition_names = HashSet::with_capacity(partition.fields.len());
    for field in &partition.fields {
        require_non_empty(&field.partition_field_name, "MV partition field name")?;
        require_non_empty(&field.source_column_name, "MV partition source column name")?;
        if !partition_ids.insert(field.partition_field_id)
            || !partition_names.insert(field.partition_field_name.to_ascii_lowercase())
            || !ids.contains(&field.source_target_field_id)
        {
            return corrupt(format!(
                "{subject} partition is inconsistent with its schema"
            ));
        }
        match &field.transform {
            MvObservedPartitionTransform::Bucket { num_buckets: 0 }
            | MvObservedPartitionTransform::Truncate { width: 0 } => {
                return corrupt(format!(
                    "{subject} partition has a zero transform parameter"
                ));
            }
            MvObservedPartitionTransform::Unsupported(name) => {
                require_non_empty(name, "MV unsupported partition transform")?
            }
            _ => {}
        }
        reserve(
            &mut used,
            PARTITION_FIELD_FIXED_BYTES
                + field.partition_field_name.len()
                + field.source_column_name.len(),
            context,
            subject,
        )?;
    }
    Ok(())
}

fn require_non_empty(value: &str, subject: &str) -> Result<(), ConnectorError> {
    if value.trim().is_empty() {
        corrupt(format!("{subject} is empty"))
    } else {
        Ok(())
    }
}
fn reserve(
    used: &mut usize,
    additional: usize,
    context: &ConnectorRequestContext,
    subject: &str,
) -> Result<(), ConnectorError> {
    *used = used.checked_add(additional).ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("{subject} payload accounting overflowed"),
        )
    })?;
    if *used > context.max_total_payload_bytes() {
        exhausted(format!(
            "{subject} exceeds the connector request payload budget"
        ))
    } else {
        Ok(())
    }
}
fn exhausted<T>(message: impl Into<String>) -> Result<T, ConnectorError> {
    Err(ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        message,
    ))
}
fn corrupt<T>(message: impl Into<String>) -> Result<T, ConnectorError> {
    Err(ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        message,
    ))
}

#[cfg(test)]
mod tests {
    fn long_source_type() -> ConnectorSourceType {
        use crate::connector::{IcebergSourcePrimitive, IcebergSourceType, IcebergSourceTypeNode};
        ConnectorSourceType::Iceberg(
            IcebergSourceType::try_new(vec![IcebergSourceTypeNode::Primitive(
                IcebergSourcePrimitive::Long,
            )])
            .unwrap(),
        )
    }

    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;

    use super::*;
    use crate::connector::CatalogName;

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }
    fn table() -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            catalog_name: CatalogName::parse("iceberg.rest").unwrap(),
            namespace: Arc::from("db"),
            table: Arc::from("mv"),
        }
    }
    fn target_object_id() -> ConnectorTableObjectId {
        ConnectorTableObjectId::try_new(Bytes::from_static(b"target-uuid"))
            .expect("bounded target object ID")
    }
    fn fields() -> Vec<MvObservedField> {
        vec![MvObservedField::new(
            1,
            "id".into(),
            long_source_type(),
            false,
        )]
    }
    fn partition() -> MvObservedPartitionSpec {
        MvObservedPartitionSpec::new(
            0,
            vec![MvObservedPartitionField::new(
                100,
                "id".into(),
                1,
                "id".into(),
                MvObservedPartitionTransform::Identity,
            )],
        )
    }

    #[test]
    fn target_rejects_inconsistent_partition_and_cancelled_context() {
        let bad = MvObservedPartitionSpec::new(
            0,
            vec![MvObservedPartitionField::new(
                1,
                "id".into(),
                9,
                "id".into(),
                MvObservedPartitionTransform::Identity,
            )],
        );
        assert_eq!(
            MvCreatedTargetObservation::try_new(
                table(),
                "uuid".into(),
                1,
                fields(),
                bad,
                &context()
            )
            .unwrap_err()
            .kind(),
            ConnectorErrorKind::CorruptData
        );
        let stop = novarocks_resource_api::stop::StopSource::new();
        stop.request_stop();
        let cancelled = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            stop.view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        assert_eq!(
            MvCreatedTargetObservation::try_new(
                table(),
                "uuid".into(),
                1,
                fields(),
                partition(),
                &cancelled
            )
            .unwrap_err()
            .kind(),
            ConnectorErrorKind::Cancelled
        );
    }

    #[test]
    fn create_source_rejects_duplicate_opaque_field_identity() {
        let field = MvObservedSourceField::try_new(
            Bytes::from_static(b"provider-field"),
            "id".into(),
            long_source_type(),
            false,
        )
        .expect("source field");
        let err = MvSourceSchemaObservation::try_new(
            table(),
            target_object_id(),
            Bytes::from_static(b"schema-1"),
            MvSourceFormatVersion::V3,
            Some(11),
            true,
            vec![field.clone(), field],
            &context(),
        )
        .expect_err("duplicate connector identity must reject");
        assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn source_snapshot_cannot_claim_a_row_range_without_v3() {
        let field = MvObservedSourceField::try_new(
            Bytes::from_static(b"id"),
            "id".into(),
            long_source_type(),
            false,
        )
        .unwrap();
        let error = MvSourceSchemaObservation::try_new(
            table(),
            target_object_id(),
            Bytes::from_static(b"schema-1"),
            MvSourceFormatVersion::V2,
            Some(11),
            true,
            vec![field],
            &context(),
        )
        .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn exact_schema_requires_unique_physical_identity_ordinal_and_name() {
        let field = |id, name: &str| {
            MvObservedSourceField::try_new(
                Bytes::from(vec![id]),
                name.to_owned(),
                long_source_type(),
                false,
            )
            .unwrap()
        };
        let observe = |sort_order_version, fields| {
            MvSchemaValidationObservation::try_new(
                table(),
                target_object_id(),
                ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata"), Some(11))
                    .unwrap(),
                Bytes::from_static(b"schema"),
                Bytes::from_static(b"spec"),
                sort_order_version,
                true,
                fields,
                vec![],
                &context(),
            )
        };
        let sort = Bytes::from_static(b"sort");
        let valid = observe(sort.clone(), vec![(0, field(1, "a")), (1, field(2, "b"))]).unwrap();
        assert_eq!(valid.sort_order_version(), &sort);
        assert_eq!(
            observe(Bytes::new(), vec![(0, field(1, "a"))])
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::CorruptData
        );
        for fields in [
            vec![(0, field(1, "a")), (1, field(1, "b"))],
            vec![(0, field(1, "a")), (0, field(2, "b"))],
            vec![(0, field(1, "a")), (1, field(2, "A"))],
        ] {
            assert_eq!(
                observe(sort.clone(), fields).unwrap_err().kind(),
                ConnectorErrorKind::CorruptData
            );
        }
    }

    #[test]
    fn exact_partition_fields_require_unique_ids_and_same_schema_source() {
        let field = MvObservedSourceField::try_new(
            Bytes::from_static(b"source-field"),
            "id".into(),
            long_source_type(),
            false,
        )
        .unwrap();
        let partition = |id: &'static [u8], source: &'static [u8]| {
            MvExactPartitionField::try_new(
                Bytes::from_static(id),
                Bytes::from_static(source),
                MvExactPartitionTransform::Void,
            )
            .unwrap()
        };
        let observe = |partition_fields| {
            MvSchemaValidationObservation::try_new(
                table(),
                target_object_id(),
                ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata"), Some(11))
                    .unwrap(),
                Bytes::from_static(b"schema"),
                Bytes::from_static(b"spec"),
                Bytes::from_static(b"sort"),
                true,
                vec![(0, field.clone())],
                partition_fields,
                &context(),
            )
        };
        assert!(observe(vec![partition(b"partition", b"source-field")]).is_ok());
        assert_eq!(
            observe(vec![partition(b"partition", b"unknown")])
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::CorruptData
        );
        assert_eq!(
            observe(vec![
                partition(b"partition", b"source-field"),
                partition(b"partition", b"source-field"),
            ])
            .unwrap_err()
            .kind(),
            ConnectorErrorKind::CorruptData
        );
        assert_eq!(
            MvExactPartitionField::try_new(
                Bytes::from_static(b"partition"),
                Bytes::from_static(b"source-field"),
                MvExactPartitionTransform::Bucket { num_buckets: 0 },
            )
            .unwrap_err()
            .kind(),
            ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn unavailable_observation_is_unsupported() {
        assert_eq!(unavailable().kind(), ConnectorErrorKind::Unsupported);
    }

    #[test]
    fn refresh_and_maintenance_reject_ambiguous_metadata() {
        let err = MvRefreshTargetObservation::try_new(
            table(),
            "uuid".into(),
            1,
            partition(),
            None,
            BTreeMap::new(),
            vec![1, 1],
            vec![],
            BTreeMap::new(),
            &context(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
        let err = MvMaintenanceMetadataObservation::try_new(
            Some(1),
            vec![MvObservedSnapshot {
                snapshot_id: 2,
                timestamp_ms: 0,
            }],
            0,
            None,
            None,
            None,
            MvObservedMaintenancePolicy::default(),
            &context(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
    }
}
