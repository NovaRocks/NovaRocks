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

//! Provider-owned `ConnectorWriteControl::prepare_row_mutation`.
//!
//! Plans a logical row mutation under one exact write-control generation. The
//! provider owns the physical strategy, the signed match layout, and the
//! base version; the application only persists what it is handed.

use arrow::datatypes::{DataType, Field};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorMutationEffectField, ConnectorMutationMatchContract, ConnectorMutationSourceField,
    ConnectorMutationTargetField, ConnectorOperationControl, ConnectorRowMutationPreparation,
    ConnectorRowMutationPreparationIdentity, ConnectorRowMutationPreparationOutcome,
    ConnectorRowMutationPreparationRequest, ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorRowMutationEffect;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorProviderBindingKey, ConnectorTableHandle,
    ConnectorWriteFieldToken,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;

use super::model::IsolationLevel;

use crate::commit::validation::row_mutation_strategy_from_metadata;
use crate::commit::write_shared::{
    snapshot_token, write_target_snapshot_id, writer_value_with_nullable,
};
use crate::file_reader::execution_payload::{decode_payload, encode_payload};
use crate::iceberg::spec::{FormatVersion, TableMetadata};
use crate::metadata::{IcebergTablePayload, metadata_arrow_fields, projected_schema};

const ISOLATION_LEVEL: &str = "write.delete.isolation-level";

fn isolation_level(metadata: &TableMetadata) -> Result<IsolationLevel, ConnectorError> {
    match metadata
        .properties()
        .get(ISOLATION_LEVEL)
        .map(String::as_str)
    {
        None => Ok(IsolationLevel::Serializable),
        Some(level) if level.eq_ignore_ascii_case("serializable") => {
            Ok(IsolationLevel::Serializable)
        }
        Some(level) if level.eq_ignore_ascii_case("snapshot") => Ok(IsolationLevel::Snapshot),
        Some(level) => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!("Invalid isolation level: {level}"),
        )),
    }
}

fn preparation_payload(
    owner: &ConnectorProviderBindingKey,
    table_uuid: &str,
    target_ref: &str,
    target_snapshot_id: Option<i64>,
    strategy: ConnectorRowMutationStrategy,
    isolation: IsolationLevel,
) -> Bytes {
    let snapshot = snapshot_token(target_snapshot_id);
    let isolation_token = match isolation {
        IsolationLevel::Snapshot => "snapshot",
        IsolationLevel::Serializable => "serializable",
    };
    Bytes::from(format!(
        "iceberg/row-mutation-preparation/v2/{}/{table_uuid}/{target_ref}/{snapshot}/{strategy:?}/{isolation_token}",
        owner.instance_id.as_str(),
    ))
}

pub(crate) struct AdmittedRowMutation {
    pub(crate) metadata: Arc<TableMetadata>,
    pub(crate) metadata_location: String,
    pub(crate) isolation: IsolationLevel,
    pub(crate) preparation_identity: ConnectorRowMutationPreparationIdentity,
}

pub(crate) fn open_admission(
    owner: &ConnectorProviderBindingKey,
    request: &novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest,
    admission: &novarocks_connector_api::connector::ConnectorProcessLocalPayload,
    namespace: &str,
    table_name: &str,
) -> Result<AdmittedRowMutation, ConnectorError> {
    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    admission.validate_owner(owner)?;
    let preparation =
        admission.value::<ConnectorRowMutationPreparation>(owner.instance_id.as_str())?;
    if preparation.owner() != owner
        || preparation.target_ref() != &request.target_ref
        || Some(preparation.base_version()) != request.base.as_ref()
        || request.intent != novarocks_connector_api::connector::ConnectorWriteIntent::RowDelta
    {
        return Err(invalid(
            "Iceberg row mutation request differs from its admitted target",
        ));
    }
    let payload: IcebergTablePayload = decode_payload(
        preparation.table().payload(),
        "admitted Iceberg row-mutation table",
    )?;
    if payload.namespace != namespace
        || payload.table != table_name
        || payload.metadata_table_type.is_some()
        || payload.explicit_files.is_some()
    {
        return Err(invalid(
            "Iceberg row mutation admission names a different table",
        ));
    }
    let location = payload
        .metadata_location
        .ok_or_else(|| invalid("Iceberg row mutation target has no immutable metadata location"))?;
    let info = payload
        .table_info
        .ok_or_else(|| invalid("Iceberg row mutation admission has no table metadata"))?;
    let serialized = info
        .serialized_metadata
        .as_deref()
        .ok_or_else(|| invalid("Iceberg row mutation admission has no frozen metadata"))?;
    let metadata = crate::metadata_json::from_metadata_str(serialized).map_err(|error| {
        ConnectorError::new(
            error.connector_kind(ConnectorErrorKind::CorruptData),
            format!("decode admitted Iceberg row-mutation metadata: {error}"),
        )
    })?;
    let target_ref = request.target_ref.as_str();
    let snapshot = write_target_snapshot_id(&metadata, target_ref)?;
    let exact_base = super::write_shared::position_mutation_base(
        &metadata,
        Some(&location),
        target_ref,
        snapshot,
    )?;
    let table_uuid = metadata.uuid().to_string();
    if &exact_base != preparation.base_version()
        || preparation.base_version_ordinal() != snapshot
        || info.table_uuid.as_deref() != Some(table_uuid.as_str())
    {
        return Err(invalid(
            "Iceberg row mutation base differs from its admitted target",
        ));
    }
    // Isolation is part of the signed preparation emitted by the original
    // provider. It is never recovered from a later catalog generation.
    let isolation = isolation_level(&metadata)?;
    let expected_payload = preparation_payload(
        owner,
        &table_uuid,
        target_ref,
        snapshot,
        preparation.strategy(),
        isolation,
    );
    if preparation.payload() != &expected_payload {
        return Err(invalid(
            "Iceberg row mutation preparation differs from its frozen facts",
        ));
    }
    Ok(AdmittedRowMutation {
        metadata: Arc::new(metadata),
        metadata_location: location,
        isolation,
        preparation_identity: preparation.preparation_identity().clone(),
    })
}

/// Provider-side row-mutation admission. This is intentionally independent of
/// `prepare_write`: it chooses the table-format strategy and signs identity
/// facts before any staging service is registered.
pub(crate) fn prepare_row_mutation(
    request: ConnectorRowMutationPreparationRequest,
    owner: &ConnectorProviderBindingKey,
) -> Result<ConnectorRowMutationPreparationOutcome, ConnectorError> {
    request.validate(owner)?;
    let control = request.context.original_operation_control();
    control.check_active()?;
    let payload: IcebergTablePayload = decode_payload(
        request.table.payload(),
        "admitted Iceberg row-mutation table",
    )?;
    if payload.metadata_table_type.is_some() {
        return Ok(ConnectorRowMutationPreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg metadata tables cannot be row-mutation targets",
            ),
        ));
    }
    let table = payload.table_info.as_ref().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "admitted Iceberg row-mutation table is missing frozen metadata",
        )
    })?;
    let metadata: TableMetadata = crate::metadata_json::from_metadata_str(
        table.serialized_metadata.as_deref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "admitted Iceberg row-mutation table has no serialized metadata",
            )
        })?,
    )
    .map_err(|error| {
        ConnectorError::new(
            error.connector_kind(ConnectorErrorKind::CorruptData),
            format!("decode admitted Iceberg row-mutation metadata: {error}"),
        )
    })?;
    // The managed-materialized-view rejection deliberately does NOT live here.
    // Incremental MV refresh drives its own change-stream writes through this
    // same admission, so a check at this level cannot tell a user DML statement
    // apart from the MV machinery maintaining its own target. That rejection
    // stays at the SQL entry points, where `reject_if_iceberg_mv_table` already
    // makes it from neutral metadata under the same exact lease.

    // Writing to a non-main branch needs the v3 row-lineage semantics the
    // branch writer relies on.
    if request.target_ref.as_str() != "main" && metadata.format_version() != FormatVersion::V3 {
        return Ok(ConnectorRowMutationPreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!(
                    "iceberg ref: branch writes require Iceberg v3 tables (table {} is v{})",
                    table.table,
                    metadata.format_version() as u8,
                ),
            ),
        ));
    }
    // The strategy rule and its fail-fast write guards live in the provider.
    // A policy rejection here is a denial, not an internal fault.
    let strategy = match row_mutation_strategy_from_metadata(
        &metadata,
        &request.intent,
        &format!("{}.{}.{}", table.catalog, table.namespace, table.table),
    ) {
        Ok(strategy) => strategy,
        Err(error) => {
            return Ok(ConnectorRowMutationPreparationOutcome::Denied(error));
        }
    };
    let isolation = match isolation_level(&metadata) {
        Ok(isolation) => isolation,
        Err(error) => return Ok(ConnectorRowMutationPreparationOutcome::Denied(error)),
    };
    // A MERGE that can append has no target identity or before-image for its
    // Insert rows.  The signed match layout therefore declares precisely those
    // fields nullable; Delete/Replace validation still rejects null keys.
    let insert_eligible = request.intent.accepts(ConnectorRowMutationEffect::Insert);
    let mut identity_source_fields = metadata_arrow_fields(&payload.metadata_columns)?;
    if identity_source_fields.is_empty() {
        return Ok(ConnectorRowMutationPreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg row-mutation target has no admitted identity fields",
            ),
        ));
    }
    let table_uuid = table.table_uuid.as_deref().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "admitted Iceberg row-mutation table is missing table UUID",
        )
    })?;
    let target_snapshot_id = write_target_snapshot_id(&metadata, request.target_ref.as_str())?;
    let target_iceberg_schema = super::write_shared::position_mutation_read_schema(
        &metadata,
        request.target_ref.as_str(),
        target_snapshot_id,
    )?;
    let mutation_metadata = if strategy == ConnectorRowMutationStrategy::MergeOnRead {
        crate::metadata::mutation_metadata_schema(&metadata, &target_iceberg_schema)?
    } else {
        None
    };
    if let Some(mutation) = &mutation_metadata {
        identity_source_fields.extend(mutation.arrow_fields()?);
    }

    let base_version = super::write_shared::position_mutation_base(
        &metadata,
        payload.metadata_location.as_deref(),
        request.target_ref.as_str(),
        target_snapshot_id,
    )?;
    // The match layout is provider-signed rather than name-derived by SQL:
    // source identities precede target before/after values and the logical
    // effect field is last.  The source/target ordinals are the sole cross
    // layer binding; these familiar Iceberg names never become a Core rule.
    let identity_token = row_mutation_token_prefix(
        owner,
        &request.table,
        b"novarocks.iceberg.row-mutation-identity.v1\0",
    );
    let layout_overflow = || {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg row-mutation layout exceeds u32 ordinals",
        )
    };
    let target_start =
        u32::try_from(identity_source_fields.len()).map_err(|_| layout_overflow())?;
    let (canonical_fields, identity_fields) =
        crate::metadata::with_pure_schema_creation(&request.context, |creation| {
            creation
                .work(0)
                .map_err(crate::metadata::metadata_creation_error)?;
            let document =
                crate::schema_mapping::nominal_declaration::TableNominalDocument::from_metadata(
                    &metadata,
                )?;
            let execution = crate::schema_mapping::catalog_value::table_with_document(
                &document,
                &target_iceberg_schema,
                &payload.metadata_columns,
                mutation_metadata.as_ref(),
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)?;
            let offset = target_iceberg_schema.as_struct().fields().len();
            let mut identity = creation
                .reserve(identity_source_fields.len())
                .map_err(crate::metadata::metadata_creation_error)?;
            for (ordinal, field) in identity_source_fields.iter().enumerate() {
                let value = writer_value_with_nullable(
                    &execution.bindings()[offset + ordinal],
                    field.is_nullable() || insert_eligible,
                    creation,
                )?;
                let ordinal = u32::try_from(ordinal).map_err(|_| layout_overflow())?;
                identity.push(ConnectorMutationSourceField::try_new_typed_observed(
                    token_at_ordinal(&identity_token, ordinal),
                    field.as_ref().clone().with_nullable(value.nullable()),
                    ordinal,
                    value,
                    |_| control.check_active(),
                )?);
            }
            let canonical =
                crate::commit::write_shared::canonical_data_write_fields_from_declaration(
                    &document,
                    &target_iceberg_schema,
                    &execution,
                    creation,
                )?;
            Ok((canonical, identity))
        })?;
    // The match query must scan the exact target ref/base chosen above. The
    // ordinary admitted table handle names the provider's default/current ref,
    // so reusing it would silently scan main for a branch mutation. Freeze a
    // second provider-owned handle whose `Current` selector means this exact
    // admitted snapshot, and sign the schema that handle will produce.
    let mut match_source_payload = payload.clone();
    match_source_payload.prepared_files.clear();
    match_source_payload.explicit_files = None;
    let match_table_info = match_source_payload.table_info.as_mut().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "admitted Iceberg row-mutation table lost its frozen descriptor",
        )
    })?;
    match_table_info.current_snapshot_id = target_snapshot_id;
    match_table_info.schema_id = target_iceberg_schema.schema_id();
    match_table_info.schema = crate::schema_facts::iceberg_schema_def(&target_iceberg_schema);
    // Sign the schema produced by this exact opaque handle instead of
    // rebuilding it from generic writer fields. The Provider's composition is
    // the sole owner of field IDs, defaults, hidden annotations, and physical
    // read carriers, and frozen read admission compares every one of them.
    let match_source_schema = projected_schema(&match_source_payload, &[])?;
    let match_source = ConnectorTableHandle::try_new(
        owner.instance_id.clone(),
        encode_payload(
            &match_source_payload,
            "row-mutation match source",
            request.context.max_handle_payload_bytes(),
        )?,
    )?;
    let target_width = u32::try_from(canonical_fields.len()).map_err(|_| layout_overflow())?;
    let after_start = target_start
        .checked_add(target_width)
        .ok_or_else(layout_overflow)?;
    let effect_ordinal = after_start
        .checked_add(target_width)
        .ok_or_else(layout_overflow)?;
    effect_ordinal.checked_add(1).ok_or_else(layout_overflow)?;
    let before_token = row_mutation_field_prefix(owner, &request.table, b"before");
    let after_token = row_mutation_field_prefix(owner, &request.table, b"after");
    let (before_fields, after_fields) = crate::metadata::with_pure_schema_creation(
        &request.context,
        |creation| {
            let mut before = creation
                .reserve(canonical_fields.len())
                .map_err(crate::metadata::metadata_creation_error)?;
            let mut after = creation
                .reserve(canonical_fields.len())
                .map_err(crate::metadata::metadata_creation_error)?;
            for (ordinal, canonical) in canonical_fields.iter().enumerate() {
                let value = canonical.execution_type().ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::Internal,
                        "provider target declaration is absent",
                    )
                })?;
                let before_value = writer_value_with_nullable(
                    value,
                    value.nullable() || insert_eligible,
                    creation,
                )?;
                let ordinal_u32 = u32::try_from(ordinal).map_err(|_| layout_overflow())?;
                let mut before_field = ConnectorMutationTargetField::try_new_typed_observed(
                    token_at_ordinal(&before_token, ordinal_u32),
                    canonical
                        .field()
                        .clone()
                        .with_nullable(before_value.nullable()),
                    target_start + ordinal_u32,
                    before_value,
                    |_| control.check_active(),
                )?;
                let mut after_field = ConnectorMutationTargetField::try_new_typed_observed(
                    token_at_ordinal(&after_token, ordinal_u32),
                    canonical.field().clone(),
                    after_start + ordinal_u32,
                    value.clone(),
                    |_| control.check_active(),
                )?;
                let original = &target_iceberg_schema.as_struct().fields()[ordinal];
                let source = match_source_schema.field(ordinal);
                if let crate::iceberg::spec::Type::Primitive(primitive) =
                    original.field_type.as_ref()
                    && let Some(declaration) = crate::temporal::declaration(primitive)
                    && source.data_type() != canonical.field().data_type()
                {
                    let id_key = parquet::arrow::PARQUET_FIELD_ID_META_KEY;
                    let source_id = source.metadata().get(id_key).and_then(|id| id.parse().ok());
                    if source_id != Some(original.id)
                        || source.is_nullable() == original.required
                        || !crate::temporal::matches_read_storage_layout(
                            declaration,
                            source.data_type(),
                        )
                    {
                        return Err(ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            "Iceberg temporal row-mutation source differs from its original declaration",
                        ));
                    }
                    before_field = before_field.with_temporal_match_source(source, declaration)?;
                    after_field = after_field.with_temporal_match_source(source, declaration)?;
                }
                before.push(before_field);
                after.push(match canonical.storage_type() {
                    Some(storage) => after_field.with_storage_type(storage.clone())?,
                    None => after_field,
                });
            }
            Ok((before, after))
        },
    )?;
    let effect_field = ConnectorMutationEffectField::try_new(
        row_mutation_effect_token(owner, &request.table),
        Field::new("__row_mutation_effect", DataType::Int8, false),
        effect_ordinal,
    )?;
    let contract = ConnectorMutationMatchContract::try_new_observed(
        owner.clone(),
        request.table.clone(),
        base_version.clone(),
        identity_fields,
        before_fields,
        after_fields,
        effect_field,
        || control.check_active(),
    )?;
    let preparation_payload = preparation_payload(
        owner,
        table_uuid,
        request.target_ref.as_str(),
        target_snapshot_id,
        strategy,
        isolation,
    );
    Ok(ConnectorRowMutationPreparationOutcome::Prepared(
        ConnectorRowMutationPreparation::try_new_observed(
            owner.clone(),
            request.operation_id,
            request.table,
            match_source,
            match_source_schema,
            request.target_ref,
            request.intent,
            base_version,
            contract,
            strategy,
            // The application persists this in its durable DML journal. It is
            // the same ref-scoped resolution the SQL entry points used to run
            // against a concrete table handle: the current snapshot for main,
            // the branch head otherwise.
            target_snapshot_id,
            preparation_payload,
            || control.check_active(),
        )?,
    ))
}

// Hash each table/role prefix once. Each field token retains the old domain
// and ordinal bytes, including when the opaque table handle is large.
fn row_mutation_token_prefix(
    owner: &ConnectorProviderBindingKey,
    table: &ConnectorTableHandle,
    domain: &[u8],
) -> Sha256 {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(owner.instance_id.as_str().as_bytes());
    hasher.update(owner.incarnation.to_bytes());
    hasher.update(table.payload());
    hasher
}

fn row_mutation_field_prefix(
    owner: &ConnectorProviderBindingKey,
    table: &ConnectorTableHandle,
    role: &[u8],
) -> Sha256 {
    let mut hasher =
        row_mutation_token_prefix(owner, table, b"novarocks.iceberg.row-mutation-field.v1\0");
    hasher.update((role.len() as u64).to_be_bytes());
    hasher.update(role);
    hasher
}

fn token_at_ordinal(prefix: &Sha256, ordinal: u32) -> ConnectorWriteFieldToken {
    let mut hasher = prefix.clone();
    hasher.update(u64::from(ordinal).to_be_bytes());
    ConnectorWriteFieldToken::from_bytes(hasher.finalize().into())
}

#[cfg(test)]
fn row_mutation_identity_token(
    owner: &ConnectorProviderBindingKey,
    table: &ConnectorTableHandle,
    ordinal: u32,
) -> ConnectorWriteFieldToken {
    token_at_ordinal(
        &row_mutation_token_prefix(
            owner,
            table,
            b"novarocks.iceberg.row-mutation-identity.v1\0",
        ),
        ordinal,
    )
}

#[cfg(test)]
fn row_mutation_field_token(
    owner: &ConnectorProviderBindingKey,
    table: &ConnectorTableHandle,
    role: &[u8],
    ordinal: u32,
) -> ConnectorWriteFieldToken {
    token_at_ordinal(&row_mutation_field_prefix(owner, table, role), ordinal)
}

/// Sign the single logical-effect column. Unlike the identity and target
/// domains this one deliberately does not mix in the incarnation.
fn row_mutation_effect_token(
    owner: &ConnectorProviderBindingKey,
    table: &ConnectorTableHandle,
) -> ConnectorWriteFieldToken {
    let mut hasher = Sha256::new();
    hasher.update(b"novarocks.iceberg.row-mutation-effect.v1\0");
    hasher.update(owner.instance_id.as_str().as_bytes());
    hasher.update(table.payload());
    ConnectorWriteFieldToken::from_bytes(hasher.finalize().into())
}

#[cfg(test)]
pub(crate) fn preparation_for_test_source(
    source: ConnectorTableHandle,
    schema: arrow::datatypes::SchemaRef,
) -> ConnectorRowMutationPreparation {
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent, ConnectorWriteBaseVersion, ConnectorWriteTargetRef,
    };
    use novarocks_connector_types::{ConnectorWriteOperationId, ProviderBindingEpoch};
    let owner = ConnectorProviderBindingKey {
        instance_id: source.owner().clone(),
        incarnation: ProviderBindingEpoch::from_bytes([7; 16]),
    };
    let base = ConnectorWriteBaseVersion::try_new(Bytes::from_static(b"test base")).unwrap();
    let field = schema.field(0).clone();
    let value = novarocks_scalar_types::FunctionValueType::new(
        field.data_type().clone(),
        field.is_nullable(),
    );
    let contract = ConnectorMutationMatchContract::try_new(
        owner.clone(),
        source.clone(),
        base.clone(),
        vec![
            ConnectorMutationSourceField::try_new_typed(
                ConnectorWriteFieldToken::from_bytes([1; 32]),
                field,
                0,
                value,
            )
            .unwrap(),
        ],
        vec![],
        vec![],
        ConnectorMutationEffectField::try_new(
            ConnectorWriteFieldToken::from_bytes([2; 32]),
            Field::new("effect", DataType::Int8, false),
            1,
        )
        .unwrap(),
    )
    .unwrap();
    ConnectorRowMutationPreparation::try_new(
        owner,
        ConnectorWriteOperationId::from_bytes([9; 16]),
        source.clone(),
        source,
        schema,
        ConnectorWriteTargetRef::main(),
        ConnectorRowMutationIntent::Delete,
        base,
        contract,
        ConnectorRowMutationStrategy::PositionDelete,
        None,
        Bytes::from_static(b"test preparation"),
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use novarocks_connector_api::connector::{
        ConnectorRequestContext, ConnectorRowMutationIntent, ConnectorRowMutationStrategy,
        ConnectorWriteBaseVersion, ConnectorWriteTargetRef,
    };
    use novarocks_connector_types::{
        ConnectorInstanceId, ConnectorWriteOperationId, ProviderBindingEpoch,
    };

    use super::*;
    use crate::iceberg::spec::{
        NestedField, Operation, PartitionSpec, PrimitiveType, Schema as IcebergSchema, Snapshot,
        SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
    };
    use crate::metadata_batch_reader::MetadataTableType;
    use crate::scan_model::IcebergTableInfo;
    use crate::schema_facts::iceberg_schema_def;

    /// The fixed identity columns SQL admits for an Iceberg row mutation.
    const IDENTITY_COLUMNS: [&str; 2] = ["_file", "_pos"];
    const ROW_LINEAGE_ON: (&str, &str) = ("write.row-lineage", "true");

    fn instance_id() -> ConnectorInstanceId {
        ConnectorInstanceId::parse("ice").expect("instance id")
    }

    /// A binding key with a pinned incarnation, so every signed token in these
    /// tests is reproducible byte for byte.
    fn owner() -> ConnectorProviderBindingKey {
        ConnectorProviderBindingKey {
            instance_id: instance_id(),
            incarnation: ProviderBindingEpoch::from_bytes([7; 16]),
        }
    }

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            16 * 1024,
            64 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
    }

    fn iceberg_schema() -> IcebergSchema {
        IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema")
    }

    fn metadata(format_version: FormatVersion, props: &[(&str, &str)]) -> TableMetadata {
        metadata_with_schema(format_version, props, iceberg_schema())
    }

    fn metadata_with_schema(
        format_version: FormatVersion,
        props: &[(&str, &str)],
        schema: IcebergSchema,
    ) -> TableMetadata {
        let schema = Arc::new(schema);
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .expect("spec");
        let sort_order = SortOrder::builder().build_unbound().expect("sort order");
        TableMetadataBuilder::new(
            schema.as_ref().clone(),
            partition_spec,
            sort_order,
            "file:///tmp/row-mutation".to_string(),
            format_version,
            props
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        )
        .expect("metadata builder")
        .build()
        .expect("metadata build")
        .metadata
    }

    fn metadata_with_older_base_schema() -> TableMetadata {
        let base_schema = Arc::new(iceberg_schema());
        let snapshot = Snapshot::builder()
            .with_snapshot_id(41)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("file:///tmp/row-mutation/snap-41.avro".to_string())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: BTreeMap::new().into_iter().collect(),
            })
            .with_schema_id(0)
            .with_row_range(0, 0)
            .build();
        let evolved = IcebergSchema::builder()
            .with_schema_id(2)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "later", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("evolved schema");
        let evolved_snapshot = Snapshot::builder()
            .with_snapshot_id(42)
            .with_parent_snapshot_id(Some(41))
            .with_sequence_number(2)
            .with_timestamp_ms(2)
            .with_manifest_list("file:///tmp/row-mutation/snap-42.avro".to_string())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: BTreeMap::new().into_iter().collect(),
            })
            .with_schema_id(2)
            .with_row_range(0, 0)
            .build();
        TableMetadataBuilder::new(
            base_schema.as_ref().clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "file:///tmp/row-mutation".to_string(),
            FormatVersion::V3,
            [(ROW_LINEAGE_ON.0.to_string(), ROW_LINEAGE_ON.1.to_string())]
                .into_iter()
                .collect(),
        )
        .expect("metadata builder")
        .add_snapshot(snapshot)
        .expect("base snapshot")
        .set_ref(
            "main",
            SnapshotReference::new(
                41,
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .expect("main ref")
        .add_schema(evolved)
        .expect("evolved schema")
        .set_current_schema(-1)
        .expect("current schema")
        .add_snapshot(evolved_snapshot)
        .expect("evolved snapshot")
        .set_ref(
            "main",
            SnapshotReference::new(
                42,
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .expect("main ref")
        .set_ref(
            "dev",
            SnapshotReference::new(
                41,
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .expect("dev ref")
        .build()
        .expect("metadata")
        .metadata
    }

    struct PayloadSpec {
        schema: Arc<IcebergSchema>,
        serialized_metadata: Option<String>,
        table_uuid: Option<String>,
        metadata_columns: Vec<String>,
        metadata_table_type: Option<MetadataTableType>,
        drop_table_info: bool,
    }

    impl PayloadSpec {
        fn new(metadata: &TableMetadata) -> Self {
            Self {
                schema: metadata.current_schema().clone(),
                serialized_metadata: Some(
                    serde_json::to_string(metadata).expect("serialize metadata"),
                ),
                table_uuid: Some("11111111-2222-3333-4444-555555555555".to_string()),
                metadata_columns: IDENTITY_COLUMNS.iter().map(|s| (*s).to_string()).collect(),
                metadata_table_type: None,
                drop_table_info: false,
            }
        }

        fn handle(self) -> ConnectorTableHandle {
            let table_info = (!self.drop_table_info).then(|| IcebergTableInfo {
                catalog: "ice".to_string(),
                namespace: "db".to_string(),
                table: "t".to_string(),
                table_uuid: self.table_uuid,
                current_snapshot_id: None,
                schema_id: self.schema.schema_id(),
                location: "file:///tmp/row-mutation".to_string(),
                schema: iceberg_schema_def(&self.schema),
                serialized_metadata: self.serialized_metadata,
            });
            let payload = IcebergTablePayload {
                namespace: "db".to_string(),
                table: "t".to_string(),
                metadata_location: None,
                table_info,
                metadata_columns: self.metadata_columns,
                metadata_table_type: self.metadata_table_type,
                prepared_files: Vec::new(),
                explicit_files: None,
            };
            ConnectorTableHandle::try_new(
                instance_id(),
                Bytes::from(serde_json::to_vec(&payload).expect("encode table payload")),
            )
            .expect("table handle")
        }
    }

    fn request(
        table: ConnectorTableHandle,
        target_ref: &str,
        intent: ConnectorRowMutationIntent,
    ) -> ConnectorRowMutationPreparationRequest {
        ConnectorRowMutationPreparationRequest {
            operation_id: ConnectorWriteOperationId::from_bytes([9; 16]),
            table,
            target_ref: ConnectorWriteTargetRef::parse(target_ref.to_string()).expect("target ref"),
            intent,
            context: context(),
        }
    }

    fn prepared(
        outcome: ConnectorRowMutationPreparationOutcome,
    ) -> ConnectorRowMutationPreparation {
        match outcome {
            ConnectorRowMutationPreparationOutcome::Prepared(preparation) => preparation,
            ConnectorRowMutationPreparationOutcome::Denied(error) => {
                panic!("expected a prepared row mutation, got denial: {error}")
            }
        }
    }

    /// `ConnectorRowMutationPreparationOutcome` is not `Debug`, so `expect_err`
    /// is unavailable on the outcome result.
    fn failure(
        result: Result<ConnectorRowMutationPreparationOutcome, ConnectorError>,
        what: &str,
    ) -> ConnectorError {
        match result {
            Err(error) => error,
            Ok(_) => panic!("{what} must fail"),
        }
    }

    fn denial(outcome: ConnectorRowMutationPreparationOutcome) -> ConnectorError {
        match outcome {
            ConnectorRowMutationPreparationOutcome::Denied(error) => error,
            ConnectorRowMutationPreparationOutcome::Prepared(_) => {
                panic!("expected a denial, got a prepared row mutation")
            }
        }
    }

    fn hex(bytes: [u8; 32]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn merge(effects: &[ConnectorRowMutationEffect]) -> ConnectorRowMutationIntent {
        ConnectorRowMutationIntent::Merge {
            effects: effects.to_vec(),
        }
    }

    // ---------------------------------------------------------------------
    // Success path / intent matrix
    // ---------------------------------------------------------------------

    #[test]
    fn delete_on_v3_prepares_a_deletion_vector_with_the_signed_match_layout() {
        let owner = owner();
        let table_metadata = metadata(FormatVersion::V3, &[]);
        let handle = PayloadSpec::new(&table_metadata).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Delete),
                &owner,
            )
            .expect("prepare"),
        );

        assert_eq!(
            preparation.strategy(),
            ConnectorRowMutationStrategy::DeletionVector
        );
        assert_eq!(preparation.base_version_ordinal(), None);
        assert_eq!(
            preparation.payload().as_ref(),
            b"iceberg/row-mutation-preparation/v2/ice/11111111-2222-3333-4444-555555555555/main/none/DeletionVector/serializable"
        );

        let contract = preparation.match_contract();
        // identity | before | after | effect
        assert_eq!(
            contract
                .identity_fields()
                .iter()
                .map(|field| (field.field().name().clone(), field.source_ordinal()))
                .collect::<Vec<_>>(),
            vec![("_file".to_string(), 0), ("_pos".to_string(), 1)]
        );
        assert_eq!(
            contract
                .before_fields()
                .iter()
                .map(|field| (field.field().name().clone(), field.target_ordinal()))
                .collect::<Vec<_>>(),
            vec![("id".to_string(), 2), ("name".to_string(), 3)]
        );
        assert_eq!(
            contract
                .after_fields()
                .iter()
                .map(|field| (field.field().name().clone(), field.target_ordinal()))
                .collect::<Vec<_>>(),
            vec![("id".to_string(), 4), ("name".to_string(), 5)]
        );
        assert_eq!(
            contract.effect_field().field(),
            &Field::new("__row_mutation_effect", DataType::Int8, false)
        );
        assert_eq!(contract.effect_field().target_ordinal(), 6);
        // Delete never accepts Insert, so nothing is widened.
        assert!(!contract.identity_fields()[0].field().is_nullable());
        assert!(!contract.before_fields()[0].field().is_nullable());
        assert!(!contract.after_fields()[0].field().is_nullable());
    }

    #[test]
    fn mor_before_uses_the_fixed_read_projection_and_after_keeps_storage() {
        let schema = IcebergSchema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "payload",
                Type::Primitive(PrimitiveType::Fixed(4)),
            ))])
            .build()
            .unwrap();
        let table = metadata_with_schema(FormatVersion::V3, &[ROW_LINEAGE_ON], schema);
        for intent in [
            ConnectorRowMutationIntent::Update,
            merge(&[
                ConnectorRowMutationEffect::Replace,
                ConnectorRowMutationEffect::Insert,
            ]),
        ] {
            let accepts_insert = intent.accepts(ConnectorRowMutationEffect::Insert);
            let preparation = prepared(
                prepare_row_mutation(
                    request(PayloadSpec::new(&table).handle(), "main", intent),
                    &owner(),
                )
                .unwrap(),
            );
            let contract = preparation.match_contract();
            let before = &contract.before_fields()[0];
            assert_eq!(before.field().data_type(), &DataType::Binary);
            assert_eq!(before.field().is_nullable(), accepts_insert);
            assert!(before.storage_type().is_none());
            let after = &contract.after_fields()[0];
            assert_eq!(after.field().data_type(), &DataType::Binary);
            assert!(!after.field().is_nullable());
            assert!(!after.execution_type().unwrap().nullable());
            assert_eq!(
                after.storage_type(),
                Some(&novarocks_scalar_types::FunctionValueType::new(
                    DataType::FixedSizeBinary(4),
                    false
                ))
            );
        }
    }

    #[test]
    fn delete_keeps_nanos_instant_match_source_and_signed_execution_roles() {
        use arrow::datatypes::{Schema, TimeUnit};
        use novarocks_scalar_types::{TemporalPrecision, TemporalType};

        let schema = IcebergSchema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "ts",
                    Type::Primitive(PrimitiveType::TimestamptzNs),
                )),
            ])
            .build()
            .unwrap();
        let table = metadata_with_schema(FormatVersion::V3, &[], schema);
        let preparation = prepared(
            prepare_row_mutation(
                request(
                    PayloadSpec::new(&table).handle(),
                    "main",
                    ConnectorRowMutationIntent::Delete,
                ),
                &owner(),
            )
            .unwrap(),
        );
        let schema = preparation.match_source_schema();
        let source = schema.field(1);
        assert_eq!(
            source.data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        let id_key = parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        assert_eq!(source.metadata()[id_key], "2");
        let contract = preparation.match_contract();
        let declaration = TemporalType::TimestampWithTimeZone(TemporalPrecision::NANOSECONDS);
        for field in [&contract.before_fields()[1], &contract.after_fields()[1]] {
            assert_eq!(field.field().name(), "ts");
            assert_eq!(field.field().data_type(), &declaration.carrier());
            assert_eq!(
                field.execution_type().unwrap().value_type().temporal(),
                Some(declaration)
            );
        }

        let mut wrong_metadata = source.metadata().clone();
        wrong_metadata.insert(id_key, "3");
        let mut wrong_fields = schema.fields().to_vec();
        wrong_fields[1] = Arc::new(source.clone().with_metadata(wrong_metadata));
        let Err(error) = ConnectorRowMutationPreparation::try_new(
            preparation.owner().clone(),
            preparation.operation_id(),
            preparation.table().clone(),
            preparation.match_source().clone(),
            Arc::new(Schema::new(wrong_fields)),
            preparation.target_ref().clone(),
            preparation.intent().clone(),
            preparation.base_version().clone(),
            contract.clone(),
            preparation.strategy(),
            preparation.base_version_ordinal(),
            preparation.payload().clone(),
        ) else {
            panic!("a substituted field ID cannot satisfy the signed match source");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(
            error.message(),
            "row-mutation match source field differs from its signed match role"
        );
    }

    #[test]
    fn delete_on_v2_prepares_position_deletes() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(FormatVersion::V2, &[])).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Delete),
                &owner,
            )
            .expect("prepare"),
        );
        assert_eq!(
            preparation.strategy(),
            ConnectorRowMutationStrategy::PositionDelete
        );
        assert!(
            preparation
                .payload()
                .ends_with(b"/none/PositionDelete/serializable")
        );
    }

    #[test]
    fn preparation_and_frozen_source_share_the_resolved_base_snapshot_schema() {
        let owner = owner();
        let table_metadata = metadata_with_older_base_schema();
        assert_eq!(
            table_metadata.current_schema().as_struct().fields().len(),
            3
        );
        let preparation = prepared(
            prepare_row_mutation(
                request(
                    PayloadSpec::new(&table_metadata).handle(),
                    "dev",
                    ConnectorRowMutationIntent::Delete,
                ),
                &owner,
            )
            .expect("prepare"),
        );
        assert_eq!(preparation.base_version_ordinal(), Some(41));
        let match_source: IcebergTablePayload = decode_payload(
            preparation.match_source().payload(),
            "row-mutation match source",
        )
        .expect("decode match source");
        let match_info = match_source.table_info.as_ref().expect("match table info");
        assert_eq!(match_info.current_snapshot_id, Some(41));
        assert_eq!(match_info.schema_id, 0);
        let prepared_names = preparation
            .match_contract()
            .after_fields()
            .iter()
            .map(|field| field.field().name().as_str())
            .collect::<Vec<_>>();
        let frozen_schema = table_metadata
            .snapshot_by_id(41)
            .expect("old branch snapshot")
            .schema(&table_metadata)
            .expect("frozen source schema");
        let frozen_names = frozen_schema
            .as_struct()
            .fields()
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            prepared_names,
            frozen_names.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert_eq!(prepared_names, vec!["id", "name"]);
        assert_eq!(preparation.match_source_schema().field(0).name(), "id");
        assert_eq!(preparation.match_source_schema().field(1).name(), "name");
        assert_eq!(preparation.match_source_schema().field(2).name(), "_file");
        assert_eq!(
            preparation.match_source_schema().as_ref(),
            projected_schema(&match_source, &[])
                .expect("project exact match source")
                .as_ref()
        );
    }

    #[test]
    fn written_version_identity_and_delete_materialization_roles_are_preserved() {
        let owner = owner();
        let table_metadata = metadata(FormatVersion::V3, &[ROW_LINEAGE_ON]);
        let mut spec = PayloadSpec::new(&table_metadata);
        spec.metadata_columns = vec![
            "_file".to_string(),
            "_pos".to_string(),
            "_row_id".to_string(),
            crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL.to_string(),
        ];
        let preparation = prepared(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Update),
                &owner,
            )
            .expect("prepare"),
        );
        let contract = preparation.match_contract();
        let written = contract
            .identity_fields()
            .iter()
            .find(|field| {
                field
                    .field()
                    .name()
                    .eq_ignore_ascii_case(crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL)
            })
            .expect("written version identity");
        assert_eq!(written.source_ordinal(), 3);
        assert_eq!(written.field().data_type(), &DataType::Int64);
        // The original scan declaration permits missing lineage in older
        // files; removing the unused uniqueness tuple must not harden it.
        assert!(written.field().is_nullable());
        assert!(
            written
                .execution_type()
                .expect("complete lineage value")
                .nullable()
        );
        // MOR retains both file metadata roles alongside the original identity.
        assert_eq!(contract.identity_fields().len(), 6);
    }

    #[test]
    fn update_uses_merge_on_read_and_never_widens_nullability() {
        let owner = owner();
        for props in [
            vec![],
            vec![ROW_LINEAGE_ON],
            vec![("novarocks.update.mode", "copy-on-write")],
            vec![("novarocks.update.mode", "merge-on-read")],
            vec![("write.update.mode", "copy-on-write")],
            vec![("novarocks.update.mode", "sideways")],
        ] {
            let handle = PayloadSpec::new(&metadata(FormatVersion::V3, &props)).handle();
            let preparation = prepared(
                prepare_row_mutation(
                    request(handle, "main", ConnectorRowMutationIntent::Update),
                    &owner,
                )
                .expect("prepare"),
            );
            assert_eq!(
                preparation.strategy(),
                ConnectorRowMutationStrategy::MergeOnRead
            );
            let contract = preparation.match_contract();
            // Update accepts Replace, never Insert: no field is widened.
            assert!(!contract.identity_fields()[0].field().is_nullable());
            assert!(!contract.before_fields()[0].field().is_nullable());
            assert!(!contract.after_fields()[0].field().is_nullable());
        }
    }

    #[test]
    fn merge_that_can_delete_uses_merge_on_read_and_preserves_required_fields() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(
            FormatVersion::V3,
            &[ROW_LINEAGE_ON, ("novarocks.update.mode", "copy-on-write")],
        ))
        .handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(
                    handle,
                    "main",
                    merge(&[
                        ConnectorRowMutationEffect::Delete,
                        ConnectorRowMutationEffect::Replace,
                    ]),
                ),
                &owner,
            )
            .expect("prepare"),
        );
        assert_eq!(
            preparation.strategy(),
            ConnectorRowMutationStrategy::MergeOnRead
        );
        let contract = preparation.match_contract();
        assert!(!contract.identity_fields()[0].field().is_nullable());
        assert!(!contract.before_fields()[0].field().is_nullable());
    }

    #[test]
    fn merge_that_can_insert_widens_identity_and_before_but_not_after() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(FormatVersion::V3, &[ROW_LINEAGE_ON])).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(
                    handle,
                    "main",
                    merge(&[
                        ConnectorRowMutationEffect::Replace,
                        ConnectorRowMutationEffect::Insert,
                    ]),
                ),
                &owner,
            )
            .expect("prepare"),
        );
        let contract = preparation.match_contract();
        // `_file` and `_pos` are non-null Iceberg metadata columns; an Insert
        // row has neither, so exactly the identity and before images widen.
        assert!(
            contract
                .identity_fields()
                .iter()
                .all(|field| field.field().is_nullable())
        );
        assert!(
            contract
                .before_fields()
                .iter()
                .all(|field| field.field().is_nullable())
        );
        // `id` is a required Iceberg column and must stay non-null after the
        // mutation; the after image is deliberately not widened.
        assert!(!contract.after_fields()[0].field().is_nullable());
        assert!(contract.after_fields()[1].field().is_nullable());
    }

    #[test]
    fn merge_that_only_inserts_still_widens_identity_and_before() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(FormatVersion::V3, &[ROW_LINEAGE_ON])).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(handle, "main", merge(&[ConnectorRowMutationEffect::Insert])),
                &owner,
            )
            .expect("prepare"),
        );
        // An insert-only merge matches no live row. Its merge-on-read insert
        // route publishes data files while the match fields remain nullable.
        assert_eq!(
            preparation.strategy(),
            ConnectorRowMutationStrategy::MergeOnRead
        );
        assert!(
            preparation.match_contract().identity_fields()[0]
                .field()
                .is_nullable()
        );
    }

    #[test]
    fn merge_that_can_delete_and_insert_is_merge_on_read_and_widened() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(FormatVersion::V3, &[ROW_LINEAGE_ON])).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(
                    handle,
                    "main",
                    merge(&[
                        ConnectorRowMutationEffect::Delete,
                        ConnectorRowMutationEffect::Replace,
                        ConnectorRowMutationEffect::Insert,
                    ]),
                ),
                &owner,
            )
            .expect("prepare"),
        );
        assert_eq!(
            preparation.strategy(),
            ConnectorRowMutationStrategy::MergeOnRead
        );
        let contract = preparation.match_contract();
        assert!(contract.identity_fields()[1].field().is_nullable());
        assert!(contract.before_fields()[0].field().is_nullable());
        assert!(!contract.after_fields()[0].field().is_nullable());
    }

    /// A v3 table clears the branch gate, after which the shared ref resolver
    /// owns the outcome: an absent branch is its `InvalidRequest`, not a
    /// silent fall back to the current snapshot.
    #[test]
    fn a_branch_write_on_v3_defers_to_the_shared_ref_resolver() {
        let owner = owner();
        let handle = PayloadSpec::new(&metadata(FormatVersion::V3, &[])).handle();
        let error = failure(
            prepare_row_mutation(
                request(handle, "dev", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "an absent branch",
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "iceberg ref: branch 'dev' not found in table metadata",
            )
        );
    }

    // ---------------------------------------------------------------------
    // Denials and errors
    // ---------------------------------------------------------------------

    #[test]
    fn a_metadata_table_target_is_denied() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.metadata_table_type = Some(MetadataTableType::Files);
        let error = denial(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            )
            .expect("outcome"),
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg metadata tables cannot be row-mutation targets",
            )
        );
    }

    #[test]
    fn a_table_without_frozen_metadata_is_an_invalid_request() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.drop_table_info = true;
        let error = failure(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "missing frozen metadata",
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "admitted Iceberg row-mutation table is missing frozen metadata",
            )
        );
    }

    #[test]
    fn a_table_without_serialized_metadata_is_an_invalid_request() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.serialized_metadata = None;
        let error = failure(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "missing serialized metadata",
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "admitted Iceberg row-mutation table has no serialized metadata",
            )
        );
    }

    #[test]
    fn undecodable_metadata_is_corrupt_data() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.serialized_metadata = Some("{not-json".to_string());
        let error = failure(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "undecodable metadata",
        );
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(
            error
                .to_string()
                .starts_with("CorruptData: decode admitted Iceberg row-mutation metadata: "),
            "{error}"
        );
    }

    #[test]
    fn an_undecodable_table_handle_is_corrupt_data() {
        let owner = owner();
        let handle = ConnectorTableHandle::try_new(instance_id(), Bytes::from_static(b"{nope"))
            .expect("handle");
        let error = failure(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "undecodable handle",
        );
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(
            error
                .to_string()
                .starts_with("CorruptData: decode Iceberg admitted Iceberg row-mutation table: "),
            "{error}"
        );
    }

    #[test]
    fn a_branch_write_on_a_non_v3_table_is_denied_with_the_actual_format_version() {
        let owner = owner();
        for (format_version, digit) in [(FormatVersion::V1, 1), (FormatVersion::V2, 2)] {
            let handle = PayloadSpec::new(&metadata(format_version, &[])).handle();
            let error = denial(
                prepare_row_mutation(
                    request(handle, "dev", ConnectorRowMutationIntent::Delete),
                    &owner,
                )
                .expect("outcome"),
            );
            assert_eq!(
                error,
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!(
                        "iceberg ref: branch writes require Iceberg v3 tables (table t is v{digit})"
                    ),
                )
            );
        }
    }

    #[test]
    fn mor_preparation_denials_preserve_their_typed_admission_facts() {
        use crate::iceberg::spec::VariantType;
        use novarocks_failure_types::{FailureClass, FailureProjection, domain};

        let invalid_identity = (
            ConnectorErrorKind::InvalidRequest,
            FailureClass::Data,
            1,
            "Iceberg row-mutation target has no admitted identity fields",
            None,
        );
        let invalid_branch = (
            ConnectorErrorKind::InvalidRequest,
            FailureClass::Data,
            1,
            "iceberg ref: branch writes require Iceberg v3 tables (table t is v2)",
            None,
        );
        let invalid_format = (
            ConnectorErrorKind::InvalidRequest,
            FailureClass::Data,
            1,
            "UPDATE and MERGE require an Iceberg v3 table",
            None,
        );
        let uuid_message =
            "Iceberg uuid writes are not supported yet: table ice.db.t, column payload";
        let unsupported_uuid = (
            ConnectorErrorKind::Unsupported,
            FailureClass::Unsupported,
            4,
            uuid_message,
            Some(uuid_message),
        );
        let variant_message =
            "Iceberg Variant writes are not supported yet: table ice.db.t, column payload";
        let unsupported_variant = (
            ConnectorErrorKind::Unsupported,
            FailureClass::Unsupported,
            4,
            variant_message,
            Some(variant_message),
        );
        let owner = owner();
        for (case, format, target_ref, intent, payload_type, empty_identity, expected) in [
            (
                "v3 UPDATE without identity",
                FormatVersion::V3,
                "main",
                ConnectorRowMutationIntent::Update,
                None,
                true,
                invalid_identity,
            ),
            (
                "v2 branch UPDATE before strategy selection",
                FormatVersion::V2,
                "dev",
                ConnectorRowMutationIntent::Update,
                None,
                false,
                invalid_branch,
            ),
            (
                "v2 main UPDATE",
                FormatVersion::V2,
                "main",
                ConnectorRowMutationIntent::Update,
                None,
                false,
                invalid_format,
            ),
            (
                "v2 main insert-only MERGE",
                FormatVersion::V2,
                "main",
                merge(&[ConnectorRowMutationEffect::Insert]),
                None,
                false,
                invalid_format,
            ),
            (
                "v3 uuid UPDATE",
                FormatVersion::V3,
                "main",
                ConnectorRowMutationIntent::Update,
                Some(Type::Primitive(PrimitiveType::Uuid)),
                false,
                unsupported_uuid,
            ),
            (
                "v3 uuid insert-only MERGE",
                FormatVersion::V3,
                "main",
                merge(&[ConnectorRowMutationEffect::Insert]),
                Some(Type::Primitive(PrimitiveType::Uuid)),
                false,
                unsupported_uuid,
            ),
            (
                "v3 Variant UPDATE",
                FormatVersion::V3,
                "main",
                ConnectorRowMutationIntent::Update,
                Some(Type::Variant(VariantType)),
                false,
                unsupported_variant,
            ),
            (
                "v3 Variant insert-only MERGE",
                FormatVersion::V3,
                "main",
                merge(&[ConnectorRowMutationEffect::Insert]),
                Some(Type::Variant(VariantType)),
                false,
                unsupported_variant,
            ),
            (
                "v1 main UPDATE",
                FormatVersion::V1,
                "main",
                ConnectorRowMutationIntent::Update,
                None,
                false,
                invalid_format,
            ),
            (
                "v1 main insert-only MERGE",
                FormatVersion::V1,
                "main",
                merge(&[ConnectorRowMutationEffect::Insert]),
                None,
                false,
                invalid_format,
            ),
        ] {
            let schema = match payload_type {
                Some(data_type) => IcebergSchema::builder()
                    .with_fields(vec![NestedField::optional(1, "payload", data_type).into()])
                    .build()
                    .expect("unsupported write type is a valid Iceberg schema"),
                None => iceberg_schema(),
            };
            let metadata = metadata_with_schema(format, &[], schema);
            let mut spec = PayloadSpec::new(&metadata);
            if empty_identity {
                spec.metadata_columns.clear();
            }
            let error = denial(
                prepare_row_mutation(request(spec.handle(), target_ref, intent), &owner)
                    .unwrap_or_else(|error| {
                        panic!("{case}: policy rejection must be a Denied outcome, got {error}")
                    }),
            );
            let (kind, class, reason_code, message, public_detail) = expected;
            assert_eq!(error.kind(), kind, "{case}");
            assert_eq!(error.message(), message, "{case}");
            let fact = error.failure_fact();
            assert_eq!(fact.class(), class, "{case}");
            assert_eq!(fact.reason().domain(), domain::CONNECTOR.get(), "{case}");
            assert_eq!(fact.reason().code(), reason_code, "{case}");
            assert_eq!(error.public_failure_detail(), public_detail, "{case}");
        }
    }

    #[test]
    fn a_strategy_rule_failure_is_a_denial_not_an_internal_fault() {
        let owner = owner();
        // UPDATE needs v3; a v2 table fails the rule.
        let handle = PayloadSpec::new(&metadata(FormatVersion::V2, &[])).handle();
        let error = denial(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Update),
                &owner,
            )
            .expect("outcome"),
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "UPDATE and MERGE require an Iceberg v3 table",
            )
        );
    }

    #[test]
    fn an_empty_identity_layout_is_denied() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.metadata_columns = Vec::new();
        let error = denial(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            )
            .expect("outcome"),
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg row-mutation target has no admitted identity fields",
            )
        );
    }

    #[test]
    fn an_unknown_identity_column_is_corrupt_data() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.metadata_columns = vec!["_nope".to_string()];
        let error = failure(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "unknown metadata column",
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "unknown Iceberg metadata column `_nope`",
            )
        );
    }

    #[test]
    fn a_missing_table_uuid_is_corrupt_data() {
        let owner = owner();
        let mut spec = PayloadSpec::new(&metadata(FormatVersion::V3, &[]));
        spec.table_uuid = None;
        let error = failure(
            prepare_row_mutation(
                request(spec.handle(), "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "missing table uuid",
        );
        assert_eq!(
            error,
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "admitted Iceberg row-mutation table is missing table UUID",
            )
        );
    }

    #[test]
    fn a_foreign_table_handle_is_rejected_before_any_provider_work() {
        let owner = owner();
        let handle = ConnectorTableHandle::try_new(
            ConnectorInstanceId::parse("other").expect("instance id"),
            Bytes::from_static(b"{}"),
        )
        .expect("handle");
        let error = failure(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Delete),
                &owner,
            ),
            "foreign handle",
        );
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    // The two `ResourceExhausted` ordinal-overflow branches
    // (`u32::try_from(..)` on the identity/target widths, and the
    // `checked_mul`/`checked_add` on the effect ordinal) are unreachable from
    // any constructible fixture: they need more than `u32::MAX` Arrow fields.
    // They stay as fail-closed guards; there is no test that can build one.

    // ---------------------------------------------------------------------
    // Frozen hash domains
    // ---------------------------------------------------------------------

    /// The signed field tokens are the only cross-layer binding between the
    /// provider's match layout and everything downstream. These goldens pin
    /// the exact hashed byte sequence — domain prefix, instance id,
    /// incarnation, table payload, length-prefixed role, ordinal — so that any
    /// change to a domain fails here instead of silently invalidating every
    /// preparation that was already issued.
    #[test]
    fn field_token_hash_domains_are_frozen() {
        let owner = owner();
        let table = ConnectorTableHandle::try_new(
            instance_id(),
            Bytes::from_static(b"golden-row-mutation-table"),
        )
        .expect("table handle");

        assert_eq!(
            hex(row_mutation_identity_token(&owner, &table, 0).to_bytes()),
            "20b5be22ceba2b83696e39001179fa90c183f70749cd0e6bbb0583bba00da214"
        );
        assert_eq!(
            hex(row_mutation_identity_token(&owner, &table, 1).to_bytes()),
            "50feb06c9b9bff74a396cfdc6c83a66a6a2c71b67b49ef8ea27754ef2f0e6dd8"
        );
        assert_eq!(
            hex(row_mutation_field_token(&owner, &table, b"before", 0).to_bytes()),
            "c79a7064b161d907a408b6f84328b5d37d2582d1515b80ff5a46e92ae4f350a1"
        );
        assert_eq!(
            hex(row_mutation_field_token(&owner, &table, b"before", 3).to_bytes()),
            "2ca58382e74802cbc6a201c1650be08a1ebf7a9eba34280ad1c0a131fd935204"
        );
        assert_eq!(
            hex(row_mutation_field_token(&owner, &table, b"after", 0).to_bytes()),
            "bcb06c5d3e0eeb68c8768a74666ad1d16cba67bf3b94b7963b565f6ec4ea1420"
        );
        assert_eq!(
            hex(row_mutation_effect_token(&owner, &table).to_bytes()),
            "3e59070d1634b0fbd9105c94b059c68885b3287016897119daee56e5273292a8"
        );
    }

    /// The identity and target domains mix in the incarnation, so a new
    /// generation of the same instance can never reuse a token. The effect
    /// domain deliberately does not.
    #[test]
    fn token_domains_bind_the_incarnation_except_for_the_effect_field() {
        let first = owner();
        let second = ConnectorProviderBindingKey {
            instance_id: instance_id(),
            incarnation: ProviderBindingEpoch::from_bytes([8; 16]),
        };
        let table = ConnectorTableHandle::try_new(
            instance_id(),
            Bytes::from_static(b"golden-row-mutation-table"),
        )
        .expect("table handle");

        assert_ne!(
            row_mutation_identity_token(&first, &table, 0).to_bytes(),
            row_mutation_identity_token(&second, &table, 0).to_bytes()
        );
        assert_ne!(
            row_mutation_field_token(&first, &table, b"before", 0).to_bytes(),
            row_mutation_field_token(&second, &table, b"before", 0).to_bytes()
        );
        assert_eq!(
            row_mutation_effect_token(&first, &table).to_bytes(),
            row_mutation_effect_token(&second, &table).to_bytes()
        );
        // The length prefix keeps role/ordinal pairs from colliding.
        assert_ne!(
            row_mutation_field_token(&first, &table, b"before", 0).to_bytes(),
            row_mutation_field_token(&first, &table, b"after", 0).to_bytes()
        );
    }

    /// The strings the application persists are part of the contract, so they
    /// are pinned separately from the tokens.
    #[test]
    fn base_version_and_preparation_payload_strings_are_frozen() {
        let owner = owner();
        let metadata = metadata(FormatVersion::V3, &[ROW_LINEAGE_ON]);
        let handle = PayloadSpec::new(&metadata).handle();
        let preparation = prepared(
            prepare_row_mutation(
                request(handle, "main", ConnectorRowMutationIntent::Update),
                &owner,
            )
            .expect("prepare"),
        );
        let expected_base = format!(
            "iceberg/position-mutation-base/v2/{}/main/none/none/{}",
            metadata.uuid(),
            crate::read_snapshot::metadata_identity(&metadata).expect("metadata identity"),
        );
        assert_eq!(
            preparation.base_version(),
            &ConnectorWriteBaseVersion::try_new(Bytes::from(expected_base)).expect("base version")
        );
        assert_eq!(
            preparation.payload().as_ref(),
            b"iceberg/row-mutation-preparation/v2/ice/11111111-2222-3333-4444-555555555555/main/none/MergeOnRead/serializable"
        );
    }
    fn scalar_integer_metadata_with_older_base_schema(
        current_id_storage: PrimitiveType,
    ) -> TableMetadata {
        let base_schema = Arc::new(
            IcebergSchema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(2, "name", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .expect("base schema"),
        );
        let snapshot = Snapshot::builder()
            .with_snapshot_id(41)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("file:///tmp/row-mutation/snap-41.avro".to_string())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: BTreeMap::new().into_iter().collect(),
            })
            .with_schema_id(0)
            .with_row_range(0, 0)
            .build();
        let evolved = IcebergSchema::builder()
            .with_schema_id(2)
            .with_fields(vec![
                NestedField::required(1, "renamed_id", Type::Primitive(current_id_storage)).into(),
                NestedField::optional(2, "renamed", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(3, "later", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("evolved schema");
        let evolved_metadata = TableMetadataBuilder::new(
            base_schema.as_ref().clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "file:///tmp/row-mutation".to_string(),
            FormatVersion::V3,
            [
                (ROW_LINEAGE_ON.0.to_string(), ROW_LINEAGE_ON.1.to_string()),
                (
                    crate::schema_mapping::nominal_declaration::PROPERTY.to_string(),
                    r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"},{"id":2,"domain":"smallint"}]}"#.to_string(),
                ),
            ]
            .into_iter()
            .collect(),
        )
        .expect("metadata builder")
        .add_snapshot(snapshot)
        .expect("base snapshot")
        .set_ref(
            "main",
            SnapshotReference::new(
                41,
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .expect("main ref")
        .add_schema(evolved)
        .expect("evolved schema")
        .set_current_schema(-1)
        .expect("current schema")
        .build()
        .expect("evolved metadata")
        .metadata;
        // add_schema assigns the authoritative ID; the caller's requested
        // schema_id is not a durable snapshot reference.
        let evolved_snapshot = Snapshot::builder()
            .with_snapshot_id(42)
            .with_parent_snapshot_id(Some(41))
            .with_sequence_number(2)
            .with_timestamp_ms(2)
            .with_manifest_list("file:///tmp/row-mutation/snap-42.avro".to_string())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: BTreeMap::new().into_iter().collect(),
            })
            .with_schema_id(evolved_metadata.current_schema_id())
            .with_row_range(0, 0)
            .build();
        TableMetadataBuilder::new_from_metadata(evolved_metadata, None)
            .add_snapshot(evolved_snapshot)
            .expect("evolved snapshot")
            .set_ref(
                "main",
                SnapshotReference::new(
                    42,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .expect("main ref")
            .set_ref(
                "dev",
                SnapshotReference::new(
                    41,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .expect("dev ref")
            .build()
            .expect("metadata")
            .metadata
    }

    #[test]
    fn real_row_mutation_rejects_nominal_storage_changed_in_retained_history() {
        let owner = owner();
        let metadata = scalar_integer_metadata_with_older_base_schema(PrimitiveType::Long);
        for target_ref in ["dev", "main"] {
            let error = match prepare_row_mutation(
                request(
                    PayloadSpec::new(&metadata).handle(),
                    target_ref,
                    ConnectorRowMutationIntent::Delete,
                ),
                &owner,
            ) {
                Err(error) => error,
                Ok(_) => panic!("changed nominal storage must refuse before writer preparation"),
            };
            assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
            assert!(
                error
                    .message()
                    .contains("field ID 1 conflicts with retained storage type")
            );
        }
    }

    #[test]
    fn real_row_mutation_pins_scalar_domains_to_the_resolved_old_or_current_schema() {
        let owner = owner();
        let metadata = scalar_integer_metadata_with_older_base_schema(PrimitiveType::Int);
        // Signed target fields are the provider's exact frozen fields, so each
        // carries the Iceberg field-id annotation of the resolved schema.
        let provider_field = |name: &str, data_type: DataType, nullable: bool, field_id: i32| {
            Field::new(name, data_type, nullable).with_metadata(std::collections::HashMap::<
                String,
                String,
            >::from([(
                parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                field_id.to_string(),
            )]))
        };
        for (target_ref, snapshot, expected) in [
            (
                "dev",
                41,
                vec![
                    provider_field("id", DataType::Int8, false, 1),
                    provider_field("name", DataType::Int16, true, 2),
                ],
            ),
            (
                "main",
                42,
                vec![
                    provider_field("renamed_id", DataType::Int8, false, 1),
                    provider_field("renamed", DataType::Int16, true, 2),
                    provider_field("later", DataType::Int32, true, 3),
                ],
            ),
        ] {
            let preparation = prepared(
                prepare_row_mutation(
                    request(
                        PayloadSpec::new(&metadata).handle(),
                        target_ref,
                        ConnectorRowMutationIntent::Delete,
                    ),
                    &owner,
                )
                .expect("prepare exact branch schema"),
            );
            assert_eq!(preparation.base_version_ordinal(), Some(snapshot));
            let actual = preparation
                .match_contract()
                .after_fields()
                .iter()
                .map(|f| f.field().clone())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            let payload: IcebergTablePayload =
                decode_payload(preparation.match_source().payload(), "frozen source")
                    .expect("source payload");
            let source = projected_schema(&payload, &[]).expect("source schema");
            assert_eq!(
                &source.fields()[..expected.len()],
                &preparation.match_source_schema().fields()[..expected.len()]
            );
            for (ordinal, field) in expected.iter().enumerate() {
                assert_eq!(source.field(ordinal).data_type(), field.data_type());
                assert_eq!(source.field(ordinal).name(), field.name());
                assert_eq!(source.field(ordinal).is_nullable(), field.is_nullable());
            }
        }
    }
}
