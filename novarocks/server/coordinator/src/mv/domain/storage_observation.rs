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

//! Coordinator-owned conversion and discovery for MV storage observations.
//!
//! SPI owns the provider-facing observation port and its neutral values. This
//! module converts those sealed values into Coordinator schema and refresh
//! contracts. No conversion resolves a current generation or
//! performs provider runtime IO.

use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::HashSet;

#[cfg(test)]
use novarocks_connector_api::connector::MvCreatedTargetObservation as SpiCreatedTargetObservation;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableMetadata,
    MvObservedPartitionSpec as SpiObservedPartitionSpec,
    MvObservedPartitionTransform as SpiObservedPartitionTransform,
    MvRefreshBaseObservation as SpiRefreshBaseObservation,
    MvRefreshTargetObservation as SpiRefreshTargetObservation,
    MvSchemaValidationObservation as SpiSchemaValidationObservation, MvStorageObservationPort,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableIdentity, ConnectorTableObjectId,
};

use novarocks_mv::persistence::schema::MvPartitionContract;

/// Exact target-schema facts observed immediately after CREATE.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvTargetCreationObservation {
    pub table: ConnectorTableIdentity,
    pub table_uuid: String,
    pub schema_id: i32,
    pub fields: Vec<MvObservedTargetField>,
    pub partition: MvPartitionContract,
}

#[cfg(test)]
impl MvTargetCreationObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        table_uuid: String,
        schema_id: i32,
        fields: Vec<MvObservedTargetField>,
        partition: MvPartitionContract,
    ) -> Result<Self, ConnectorError> {
        validate_table_identity(&table, "created MV target")?;
        require_non_empty(&table_uuid, "created MV target UUID")?;
        if fields.is_empty() {
            return corrupt("created MV target observation has no schema fields");
        }

        let mut field_ids = HashSet::with_capacity(fields.len());
        let mut field_names = HashSet::with_capacity(fields.len());
        for field in &fields {
            require_non_empty(&field.name, "created MV target field name")?;
            if !field_ids.insert(field.field_id) {
                return corrupt(format!(
                    "created MV target observation has duplicate field ID {}",
                    field.field_id
                ));
            }
            if !field_names.insert(field.name.as_str()) {
                return corrupt(format!(
                    "created MV target observation has duplicate field name `{}`",
                    field.name
                ));
            }
        }
        validate_partition_contract(&partition, &fields)?;

        Ok(Self {
            table,
            table_uuid,
            schema_id,
            fields,
            partition,
        })
    }
}

/// Source schema facts from the selected To author, without target/default-spec state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvSourceSchemaObservation {
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
    schema_version: bytes::Bytes,
    fields: Vec<novarocks_mv::persistence::runtime_bindings::MvPhysicalFieldFacts>,
    format_version: novarocks_connector_api::connector::MvSourceFormatVersion,
    selected_snapshot_id: Option<i64>,
    selected_snapshot_has_row_range: bool,
}
impl MvSourceSchemaObservation {
    pub(crate) fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub(crate) fn table_object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }
    pub(crate) fn schema_version(&self) -> &bytes::Bytes {
        &self.schema_version
    }
    pub(crate) fn fields(
        &self,
    ) -> &[novarocks_mv::persistence::runtime_bindings::MvPhysicalFieldFacts] {
        &self.fields
    }
    pub(crate) fn format_version(
        &self,
    ) -> novarocks_connector_api::connector::MvSourceFormatVersion {
        self.format_version
    }
    pub(crate) fn selected_snapshot_id(&self) -> Option<i64> {
        self.selected_snapshot_id
    }
    pub(crate) fn selected_snapshot_has_row_range(&self) -> bool {
        self.selected_snapshot_has_row_range
    }
}

pub(crate) fn observe_source_schema(
    observer: &dyn MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<MvSourceSchemaObservation, ConnectorError> {
    source_schema_from_spi(
        observer.observe_source_schema(exact_lease, metadata, context.clone())?,
        &context,
    )
}

pub(crate) fn source_schema_from_spi(
    observation: novarocks_connector_api::connector::MvSourceSchemaObservation,
    context: &ConnectorRequestContext,
) -> Result<MvSourceSchemaObservation, ConnectorError> {
    use novarocks_mv::persistence::{
        identity::FieldIdentity, runtime_bindings::MvPhysicalFieldFacts,
    };
    validate_request_context(context)?;
    let fields = observation
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            Ok(MvPhysicalFieldFacts {
                field_id: FieldIdentity::try_new(field.provider_field_id().to_vec()).map_err(
                    |error| ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()),
                )?,
                name: field.name().to_owned(),
                ordinal: u32::try_from(ordinal).map_err(|_| {
                    ConnectorError::new(
                        ConnectorErrorKind::CorruptData,
                        "source schema ordinal exceeds u32",
                    )
                })?,
                source_type: field.source_type().clone(),
                nullable: field.nullable(),
            })
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    validate_request_context(context)?;
    Ok(MvSourceSchemaObservation {
        table: observation.table().clone(),
        object_id: observation.object_id().clone(),
        schema_version: observation.schema_version().clone(),
        fields,
        format_version: observation.format_version(),
        selected_snapshot_id: observation.selected_snapshot_id(),
        selected_snapshot_has_row_range: observation.selected_snapshot_has_row_range(),
    })
}

/// Exact provider-owned schema facts used by canonical D/L validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvSchemaValidationObservation {
    table: ConnectorTableIdentity,
    exact_schema: novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts,
    format_v3: bool,
}

impl MvSchemaValidationObservation {
    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub fn exact_schema(
        &self,
    ) -> &novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts {
        &self.exact_schema
    }

    pub const fn is_format_v3(&self) -> bool {
        self.format_v3
    }
}

/// One field in an observed target schema.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvObservedTargetField {
    pub field_id: i32,
    pub name: String,
    pub source_type: novarocks_connector_types::ProviderSourceType,
    pub nullable: bool,
}

/// Exact base-table identity pinned for one MV refresh attempt.
///
/// The object ID and current snapshot come from the same sealed metadata value
/// loaded through `table`'s retained exact connector generation. Keeping this
/// observation narrow prevents base pinning from becoming a general-purpose
/// provider metadata surface.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvRefreshBaseObservation {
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
        validate_request_context(context)?;
        validate_table_identity(&table, "MV refresh base")?;
        if let Some(snapshot_id) = current_snapshot_id
            && snapshot_id < 0
        {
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

/// Maximum number of named refs carried by one refresh-target observation.
///
/// MV apply only ever consults `main` plus the refresh staging branches, so a
/// table whose ref count exceeds this bound is reported as corrupt rather than
/// silently truncated.
const MAX_MV_REFRESH_TARGET_REFS: usize = 1_024;

/// Exact refresh-time target facts consumed by the MV target apply path.
///
/// This is deliberately a distinct use case from `observe_schema_validation`:
/// apply needs snapshot and ref identity, which contract validation does not,
/// and does not need the per-field schema payload, which contract validation
/// does. Keeping them separate stops either observation from growing into a
/// general-purpose provider metadata dump.
///
/// Core owns MV watermark and staging-branch semantics, so snapshot and ref
/// identity are legitimate neutral facts. Storage layout facts that only the
/// physical writer needs — table location, sequence numbers, partition spec
/// objects — are deliberately absent: they belong to the Provider's own write
/// preparation, not to a Core-visible observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvRefreshTargetObservation {
    table: ConnectorTableIdentity,
    table_uuid: String,
    schema_id: i32,
    partition: MvPartitionContract,
    current_snapshot_id: Option<i64>,
    ref_snapshot_ids: BTreeMap<String, i64>,
    field_ids: Vec<i32>,
    main_ancestor_snapshot_ids: Vec<i64>,
    snapshot_markers: BTreeMap<i64, MvObservedRefreshMarker>,
}

/// The MV refresh identity a target snapshot records.
///
/// The Provider decodes it from its own provenance encoding; Core only ever
/// compares it against the identity in its own refresh ledger.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MvObservedRefreshMarker {
    pub publication_id: novarocks_connector_types::LakePublicationId,
}

impl MvRefreshTargetObservation {
    pub fn try_new(
        table: ConnectorTableIdentity,
        table_uuid: String,
        schema_id: i32,
        partition: MvPartitionContract,
        current_snapshot_id: Option<i64>,
        ref_snapshot_ids: BTreeMap<String, i64>,
        field_ids: Vec<i32>,
        main_ancestor_snapshot_ids: Vec<i64>,
        snapshot_markers: BTreeMap<i64, MvObservedRefreshMarker>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_request_context(context)?;
        validate_table_identity(&table, "MV refresh target")?;
        require_non_empty(&table_uuid, "MV refresh target UUID")?;
        if schema_id < 0 {
            return corrupt("MV refresh target observation has a negative schema ID");
        }
        if ref_snapshot_ids.len() > MAX_MV_REFRESH_TARGET_REFS {
            return corrupt(format!(
                "MV refresh target observation carries {} refs, exceeding the {} bound",
                ref_snapshot_ids.len(),
                MAX_MV_REFRESH_TARGET_REFS
            ));
        }
        for (name, snapshot_id) in &ref_snapshot_ids {
            require_non_empty(name, "MV refresh target ref name")?;
            if *snapshot_id < 0 {
                return corrupt(format!(
                    "MV refresh target ref `{name}` has a negative snapshot ID"
                ));
            }
        }
        if let Some(snapshot_id) = current_snapshot_id
            && snapshot_id < 0
        {
            return corrupt("MV refresh target observation has a negative current snapshot ID");
        }

        for snapshot_id in main_ancestor_snapshot_ids.iter().copied() {
            if snapshot_id < 0 {
                return corrupt("MV refresh target lineage has a negative snapshot ID");
            }
        }
        for snapshot_id in snapshot_markers.keys() {
            if *snapshot_id < 0 {
                return corrupt("MV refresh target marker has a negative snapshot ID");
            }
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

    /// Target schema field IDs in schema order, positionally aligned with the
    /// Arrow schema in the neutral metadata.
    pub fn field_ids(&self) -> &[i32] {
        &self.field_ids
    }

    /// `main`'s snapshot chain, newest first.
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub fn main_ancestor_snapshot_ids(&self) -> &[i64] {
        &self.main_ancestor_snapshot_ids
    }

    /// Marker recorded by `snapshot_id`, if that snapshot carries one.
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub fn snapshot_marker(&self, snapshot_id: i64) -> Option<&MvObservedRefreshMarker> {
        self.snapshot_markers.get(&snapshot_id)
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub fn table_uuid(&self) -> &str {
        &self.table_uuid
    }

    pub const fn partition(&self) -> &MvPartitionContract {
        &self.partition
    }

    pub const fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }

    /// Snapshot pinned by `ref_name`.
    ///
    /// `main` deliberately falls back to the current snapshot: a table whose
    /// `main` ref has not been materialized still has a current snapshot, and
    /// the MV apply path treats those as the same fact. Any other missing ref
    /// is reported as absent rather than silently resolved to `main`.
    #[cfg(test)]
    pub fn snapshot_id_for_ref(&self, ref_name: &str) -> Option<i64> {
        self.ref_snapshot_ids.get(ref_name).copied().or_else(|| {
            (ref_name == "main")
                .then_some(self.current_snapshot_id)
                .flatten()
        })
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub fn ref_snapshot_ids(&self) -> &BTreeMap<String, i64> {
        &self.ref_snapshot_ids
    }
}

pub(crate) fn observe_schema_validation(
    observer: &dyn MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<MvSchemaValidationObservation, ConnectorError> {
    schema_validation_from_spi(
        observer.observe_schema_validation(exact_lease, metadata, context.clone())?,
        &context,
    )
}

pub(crate) fn observe_refresh_base(
    observer: &dyn MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<MvRefreshBaseObservation, ConnectorError> {
    refresh_base_from_spi(
        observer.observe_refresh_base(exact_lease, metadata, context.clone())?,
        &context,
    )
}

pub(crate) fn observe_refresh_target(
    observer: &dyn MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<MvRefreshTargetObservation, ConnectorError> {
    refresh_target_from_spi(
        observer.observe_refresh_target(exact_lease, metadata, context.clone())?,
        &context,
    )
}

#[cfg(test)]
fn created_target_from_spi(
    observation: SpiCreatedTargetObservation,
) -> Result<MvTargetCreationObservation, ConnectorError> {
    MvTargetCreationObservation::try_new(
        observation.table().clone(),
        observation.table_uuid().to_string(),
        observation.schema_id(),
        observed_fields_from_spi(observation.fields()),
        durable_partition_from_spi(observation.partition())?,
    )
}

pub(crate) fn schema_validation_from_spi(
    observation: SpiSchemaValidationObservation,
    context: &ConnectorRequestContext,
) -> Result<MvSchemaValidationObservation, ConnectorError> {
    use novarocks_mv::persistence::codec::{TargetPartitionFieldBinding, TargetPartitionTransform};
    use novarocks_mv::persistence::identity::{
        FieldIdentity, PartitionSpecVersion, SchemaVersion, SortOrderVersion,
    };
    use novarocks_mv::persistence::runtime_bindings::{
        MvExactTargetSchemaFacts, MvPhysicalFieldFacts,
    };
    validate_request_context(context)?;
    let fields = observation
        .fields()
        .iter()
        .map(|(ordinal, field)| {
            Ok(MvPhysicalFieldFacts {
                field_id: FieldIdentity::try_new(field.provider_field_id().to_vec()).map_err(
                    |error| ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()),
                )?,
                name: field.name().to_owned(),
                ordinal: *ordinal,
                source_type: field.source_type().clone(),
                nullable: field.nullable(),
            })
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    let partition_fields = observation
        .partition_fields()
        .iter()
        .map(|field| {
            Ok(TargetPartitionFieldBinding {
                partition_field_id: FieldIdentity::try_new(field.partition_field_id().to_vec())
                    .map_err(|error| {
                        ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string())
                    })?,
                source_target_field_id: FieldIdentity::try_new(
                    field.source_target_field_id().to_vec(),
                )
                .map_err(|error| {
                    ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string())
                })?,
                transform: TargetPartitionTransform::try_from(field.transform())
                    .map_err(|error| ConnectorError::new(ConnectorErrorKind::CorruptData, error))?,
            })
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    Ok(MvSchemaValidationObservation {
        table: observation.table().clone(),
        exact_schema: MvExactTargetSchemaFacts {
            object_id: observation.object_id().clone(),
            metadata_version: observation.metadata_version().clone(),
            schema_version: SchemaVersion::try_new(observation.schema_version().to_vec()).map_err(
                |error| ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()),
            )?,
            partition_spec_version: PartitionSpecVersion::try_new(
                observation.partition_spec_version().to_vec(),
            )
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string())
            })?,
            sort_order_version: SortOrderVersion::try_new(
                observation.sort_order_version().to_vec(),
            )
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string())
            })?,
            fields,
            partition_fields,
        },
        format_v3: observation.is_format_v3(),
    })
}

fn refresh_base_from_spi(
    observation: SpiRefreshBaseObservation,
    context: &ConnectorRequestContext,
) -> Result<MvRefreshBaseObservation, ConnectorError> {
    MvRefreshBaseObservation::try_new(
        observation.table().clone(),
        observation.object_id().clone(),
        observation.current_snapshot_id(),
        context,
    )
}

fn refresh_target_from_spi(
    observation: SpiRefreshTargetObservation,
    context: &ConnectorRequestContext,
) -> Result<MvRefreshTargetObservation, ConnectorError> {
    MvRefreshTargetObservation::try_new(
        observation.table().clone(),
        observation.table_uuid().to_string(),
        observation.schema_id(),
        durable_partition_from_spi(observation.partition())?,
        observation.current_snapshot_id(),
        observation.ref_snapshot_ids().clone(),
        observation.field_ids().to_vec(),
        observation.main_ancestor_snapshot_ids().to_vec(),
        observation
            .snapshot_markers()
            .iter()
            .map(|(snapshot_id, marker)| {
                (
                    *snapshot_id,
                    MvObservedRefreshMarker {
                        publication_id: marker.publication_id,
                    },
                )
            })
            .collect(),
        context,
    )
}

#[cfg(test)]
fn observed_fields_from_spi(
    fields: &[novarocks_connector_api::connector::MvObservedField],
) -> Vec<MvObservedTargetField> {
    fields
        .iter()
        .map(|field| MvObservedTargetField {
            field_id: field.field_id(),
            name: field.name().to_string(),
            source_type: field.source_type().clone(),
            nullable: field.nullable(),
        })
        .collect()
}

fn durable_partition_from_spi(
    partition: &SpiObservedPartitionSpec,
) -> Result<MvPartitionContract, ConnectorError> {
    Ok(MvPartitionContract {
        target_spec_id: partition.spec_id(),
        fields: partition
            .fields()
            .iter()
            .map(|field| {
                Ok(
                    novarocks_mv::persistence::schema::MvPartitionFieldContract {
                        partition_field_id: field.partition_field_id(),
                        partition_field_name: field.partition_field_name().to_string(),
                        source_target_field_id: field.source_target_field_id(),
                        source_column_name: field.source_column_name().to_string(),
                        transform: durable_partition_transform_from_spi(field.transform())?,
                    },
                )
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?,
    })
}

fn durable_partition_transform_from_spi(
    transform: &SpiObservedPartitionTransform,
) -> Result<novarocks_mv::persistence::schema::MvPartitionTransformContract, ConnectorError> {
    use novarocks_mv::persistence::schema::MvPartitionTransformContract as Durable;
    Ok(match transform {
        SpiObservedPartitionTransform::Identity => Durable::Identity,
        SpiObservedPartitionTransform::Year => Durable::Year,
        SpiObservedPartitionTransform::Month => Durable::Month,
        SpiObservedPartitionTransform::Day => Durable::Day,
        SpiObservedPartitionTransform::Hour => Durable::Hour,
        SpiObservedPartitionTransform::Bucket { num_buckets } => Durable::Bucket {
            num_buckets: *num_buckets,
        },
        SpiObservedPartitionTransform::Truncate { width } => Durable::Truncate { width: *width },
        SpiObservedPartitionTransform::Void => Durable::Void,
        SpiObservedPartitionTransform::Unsupported(name) => {
            return corrupt(format!("unsupported MV partition transform `{name}`"));
        }
    })
}

fn validate_request_context(context: &ConnectorRequestContext) -> Result<(), ConnectorError> {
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

fn validate_table_identity(
    table: &ConnectorTableIdentity,
    subject: &str,
) -> Result<(), ConnectorError> {
    if table.namespace.trim().is_empty() || table.table.trim().is_empty() {
        return corrupt(format!("{subject} has an empty table identity"));
    }
    Ok(())
}

#[cfg(test)]
fn validate_partition_contract(
    partition: &MvPartitionContract,
    fields: &[MvObservedTargetField],
) -> Result<(), ConnectorError> {
    let mut field_ids = HashSet::with_capacity(fields.len());
    for field in fields {
        field_ids.insert(field.field_id);
    }

    let mut partition_ids = HashSet::with_capacity(partition.fields.len());
    let mut partition_names = HashSet::with_capacity(partition.fields.len());
    for field in &partition.fields {
        require_non_empty(&field.partition_field_name, "MV partition field name")?;
        require_non_empty(&field.source_column_name, "MV partition source column name")?;
        if !partition_ids.insert(field.partition_field_id) {
            return corrupt(format!(
                "created MV target partition contract has duplicate partition field ID {}",
                field.partition_field_id
            ));
        }
        if !partition_names.insert(field.partition_field_name.as_str()) {
            return corrupt(format!(
                "created MV target partition contract has duplicate partition field name `{}`",
                field.partition_field_name
            ));
        }
        if !field_ids.contains(&field.source_target_field_id) {
            return corrupt(format!(
                "created MV target partition contract references missing target field ID {}",
                field.source_target_field_id
            ));
        }
        match &field.transform {
            novarocks_mv::persistence::schema::MvPartitionTransformContract::Bucket {
                num_buckets,
            } if *num_buckets == 0 => {
                return corrupt("created MV target partition contract has zero buckets");
            }
            novarocks_mv::persistence::schema::MvPartitionTransformContract::Truncate { width }
                if *width == 0 =>
            {
                return corrupt("created MV target partition contract has zero truncate width");
            }
            _ => {}
        }
    }
    Ok(())
}

fn require_non_empty(value: &str, subject: &str) -> Result<(), ConnectorError> {
    if value.trim().is_empty() {
        return corrupt(format!("{subject} is empty"));
    }
    Ok(())
}

fn corrupt<T>(message: impl Into<String>) -> Result<T, ConnectorError> {
    Err(ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        message,
    ))
}

#[cfg(test)]
mod tests {
    use novarocks_mv::persistence::test_support::fixture_type;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorRequestContext, MvCreatedTargetObservation as SpiCreatedTargetObservation,
        MvObservedField as SpiObservedField, MvObservedPartitionField as SpiObservedPartitionField,
        MvObservedPartitionSpec as SpiObservedPartitionSpec,
        MvObservedPartitionTransform as SpiObservedPartitionTransform,
    };
    use novarocks_connector_types::{
        ConnectorInstanceId, ConnectorTableIdentity, ConnectorTableObjectId,
    };

    use super::{
        BTreeMap, ConnectorErrorKind, MvObservedTargetField, MvRefreshBaseObservation,
        MvRefreshTargetObservation, MvTargetCreationObservation, SpiSchemaValidationObservation,
        schema_validation_from_spi,
    };
    use novarocks_mv::persistence::schema::{
        MvPartitionContract, MvPartitionFieldContract, MvPartitionTransformContract,
    };

    fn table() -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            instance_id: ConnectorInstanceId::parse("iceberg.rest").unwrap(),
            namespace: Arc::from("db"),
            table: Arc::from("mv_target"),
        }
    }

    fn object_id(bytes: &'static [u8]) -> ConnectorTableObjectId {
        ConnectorTableObjectId::try_new(Bytes::from_static(bytes)).expect("bounded object ID")
    }

    fn target_fields() -> Vec<MvObservedTargetField> {
        vec![MvObservedTargetField {
            field_id: 1,
            name: "c1".to_string(),
            source_type: fixture_type("int"),
            nullable: false,
        }]
    }

    fn context(total_payload_bytes: usize) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            1,
            total_payload_bytes,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }

    #[test]
    fn source_projection_preserves_the_selected_snapshot_and_its_row_range_fact() {
        for has_row_range in [false, true] {
            let context = context(4096);
            let field = novarocks_connector_api::connector::MvObservedSourceField::try_new(
                Bytes::from_static(b"field-id"),
                "value".into(),
                fixture_type("bigint"),
                true,
            )
            .unwrap();
            let source = novarocks_connector_api::connector::MvSourceSchemaObservation::try_new(
                table(),
                object_id(b"source-object"),
                Bytes::from_static(b"source-schema"),
                novarocks_connector_api::connector::MvSourceFormatVersion::V3,
                Some(42),
                has_row_range,
                vec![field],
                &context,
            )
            .unwrap();
            let projected = super::source_schema_from_spi(source, &context).unwrap();
            assert_eq!(projected.selected_snapshot_id(), Some(42));
            assert_eq!(projected.selected_snapshot_has_row_range(), has_row_range);
            assert_eq!(
                projected.format_version(),
                novarocks_connector_api::connector::MvSourceFormatVersion::V3
            );
            assert_eq!(projected.fields()[0].name, "value");
        }
    }

    #[test]
    fn target_observation_rejects_duplicate_schema_fields_and_invalid_partition_reference() {
        let mut duplicated = target_fields();
        duplicated.push(MvObservedTargetField {
            field_id: 1,
            name: "c2".to_string(),
            source_type: fixture_type("bigint"),
            nullable: true,
        });
        let err = MvTargetCreationObservation::try_new(
            table(),
            "target-uuid".to_string(),
            0,
            duplicated,
            MvPartitionContract {
                target_spec_id: 0,
                fields: vec![],
            },
        )
        .unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );

        let err = MvTargetCreationObservation::try_new(
            table(),
            "target-uuid".to_string(),
            0,
            target_fields(),
            MvPartitionContract {
                target_spec_id: 0,
                fields: vec![MvPartitionFieldContract {
                    partition_field_id: 1000,
                    partition_field_name: "day_c1".to_string(),
                    source_target_field_id: 99,
                    source_column_name: "c1".to_string(),
                    transform: MvPartitionTransformContract::Day,
                }],
            },
        )
        .unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn schema_validation_preserves_opaque_generation_and_physical_ordinals() {
        use novarocks_connector_api::connector::MvObservedSourceField;
        use novarocks_connector_types::ConnectorCommittedVersion;
        let version =
            ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata-current"), Some(11))
                .unwrap();
        let field = MvObservedSourceField::try_new(
            Bytes::from_static(&[0xff, 7]),
            "physical_name".into(),
            fixture_type("int"),
            false,
        )
        .unwrap();
        let build = |fields, context: &ConnectorRequestContext| {
            SpiSchemaValidationObservation::try_new(
                table(),
                object_id(b"exact-object"),
                version.clone(),
                Bytes::from_static(&[0xff, 8]),
                Bytes::from_static(&[0xff, 9]),
                Bytes::from_static(&[0xff, 10]),
                true,
                fields,
                vec![],
                context,
            )
        };
        let observed = schema_validation_from_spi(
            build(vec![(3, field.clone())], &context(1024)).unwrap(),
            &context(1024),
        )
        .unwrap();
        assert_eq!(
            observed.exact_schema().object_id,
            object_id(b"exact-object")
        );
        assert_eq!(observed.exact_schema().metadata_version, version);
        assert_eq!(
            observed.exact_schema().schema_version.as_bytes(),
            &[0xff, 8]
        );
        assert_eq!(
            observed.exact_schema().partition_spec_version.as_bytes(),
            &[0xff, 9]
        );
        assert_eq!(
            observed.exact_schema().sort_order_version.as_bytes(),
            &[0xff, 10]
        );
        assert_eq!(
            observed.exact_schema().fields[0].field_id.as_bytes(),
            &[0xff, 7]
        );
        assert_eq!(observed.exact_schema().fields[0].ordinal, 3);
        assert_eq!(observed.exact_schema().fields[0].name, "physical_name");
        assert!(observed.is_format_v3());
        assert_eq!(
            build(vec![(3, field.clone())], &context(1))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::ResourceExhausted
        );
        assert_eq!(
            build(vec![(3, field.clone()), (4, field)], &context(1024))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn coordinator_rejects_an_unsupported_spi_partition_before_durable_conversion() {
        let partition = SpiObservedPartitionSpec::new(
            0,
            vec![SpiObservedPartitionField::new(
                10,
                "unknown_c1".to_string(),
                1,
                "c1".to_string(),
                SpiObservedPartitionTransform::Unsupported("unknown".to_string()),
            )],
        );
        let observed = SpiCreatedTargetObservation::try_new(
            table(),
            "uuid-1".to_string(),
            1,
            vec![SpiObservedField::new(
                1,
                "c1".to_string(),
                fixture_type("int"),
                false,
            )],
            partition,
            &context(4096),
        )
        .unwrap();

        let error = super::created_target_from_spi(observed).unwrap_err();

        assert_eq!(
            error.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );
    }

    fn partition() -> MvPartitionContract {
        MvPartitionContract {
            target_spec_id: 0,
            fields: vec![],
        }
    }

    fn refresh_target(
        current_snapshot_id: Option<i64>,
        refs: BTreeMap<String, i64>,
    ) -> Result<MvRefreshTargetObservation, novarocks_connector_types::ConnectorError> {
        MvRefreshTargetObservation::try_new(
            table(),
            "uuid-1".to_string(),
            3,
            partition(),
            current_snapshot_id,
            refs,
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            &context(4096),
        )
    }

    #[test]
    fn refresh_base_observation_requires_neutral_object_identity_and_snapshot() {
        let observed = MvRefreshBaseObservation::try_new(
            table(),
            object_id(b"base-object"),
            Some(7),
            &context(4096),
        )
        .unwrap();
        assert_eq!(observed.table(), &table());
        assert_eq!(observed.object_id(), &object_id(b"base-object"));
        assert!(!format!("{:?}", observed.object_id()).contains("base-object"));
        assert_eq!(observed.current_snapshot_id(), Some(7));

        let negative_snapshot = MvRefreshBaseObservation::try_new(
            table(),
            object_id(b"base-object"),
            Some(-1),
            &context(4096),
        )
        .unwrap_err();
        assert_eq!(
            negative_snapshot.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn refresh_target_observation_rejects_corrupt_identity_and_snapshot_facts() {
        assert!(refresh_target(Some(7), BTreeMap::new()).is_ok());

        let err = MvRefreshTargetObservation::try_new(
            table(),
            String::new(),
            3,
            partition(),
            None,
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            &context(4096),
        )
        .unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );

        let err = MvRefreshTargetObservation::try_new(
            table(),
            "uuid-1".to_string(),
            -1,
            partition(),
            None,
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            &context(4096),
        )
        .unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );

        let err = refresh_target(Some(-5), BTreeMap::new()).unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );

        let err =
            refresh_target(Some(7), BTreeMap::from([("staging".to_string(), -1)])).unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );

        let err = refresh_target(Some(7), BTreeMap::from([(String::new(), 9)])).unwrap_err();
        assert_eq!(
            err.kind(),
            novarocks_connector_types::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn refresh_target_ref_lookup_falls_back_to_current_snapshot_only_for_main() {
        let observed =
            refresh_target(Some(7), BTreeMap::from([("mv_staging_42".to_string(), 11)])).unwrap();

        // An explicit ref wins.
        assert_eq!(observed.snapshot_id_for_ref("mv_staging_42"), Some(11));
        // `main` is not materialized as a ref here, so it resolves to current.
        assert_eq!(observed.snapshot_id_for_ref("main"), Some(7));
        // Any other missing ref stays absent rather than silently becoming main.
        assert_eq!(observed.snapshot_id_for_ref("mv_staging_99"), None);

        // A table with no current snapshot reports `main` as absent too.
        let empty = refresh_target(None, BTreeMap::new()).unwrap();
        assert_eq!(empty.snapshot_id_for_ref("main"), None);
    }
}
