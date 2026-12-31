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

//! Connector-owned `ConnectorWriteControl::prepare_row_mutation`.
//!
//! Plans a logical row mutation under one exact write-control generation. The
//! connector owns the physical strategy, the signed match layout, and the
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
    ConnectorError, ConnectorErrorKind, ConnectorTableHandle, ConnectorWriteFieldToken,
    LocalConnectorBindingKey,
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
    owner: &LocalConnectorBindingKey,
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
        owner.catalog_name.as_str(),
    ))
}

pub(crate) struct AdmittedRowMutation {
    pub(crate) credential_set: Option<novarocks_connector_types::CredentialSetId>,
    pub(crate) metadata: Arc<TableMetadata>,
    pub(crate) metadata_location: String,
    pub(crate) isolation: IsolationLevel,
    pub(crate) preparation_identity: ConnectorRowMutationPreparationIdentity,
}

pub(crate) fn open_admission(
    owner: &LocalConnectorBindingKey,
    request: &novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest,
    admission: &novarocks_connector_api::connector::ConnectorProcessLocalPayload,
    namespace: &str,
    table_name: &str,
) -> Result<AdmittedRowMutation, ConnectorError> {
    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    admission.validate_owner(owner)?;
    let preparation =
        admission.value::<ConnectorRowMutationPreparation>(owner.catalog_name.as_str())?;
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
    // connector. It is never recovered from a later catalog generation.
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
        credential_set: payload
            .credential_set
            .map(novarocks_connector_types::CredentialSetId::from_bytes),
        metadata: Arc::new(metadata),
        metadata_location: location,
        isolation,
        preparation_identity: preparation.preparation_identity().clone(),
    })
}

/// Connector-side row-mutation admission. This is intentionally independent of
/// `prepare_write`: it chooses the table-format strategy and signs identity
/// facts before any staging service is registered.
pub(crate) fn prepare_row_mutation(
    request: ConnectorRowMutationPreparationRequest,
    owner: &LocalConnectorBindingKey,
) -> Result<ConnectorRowMutationPreparationOutcome, ConnectorError> {
    request.validate(owner)?;
    let control = request.context.original_operation_control();
    control.check_active()?;
    let payload: IcebergTablePayload = decode_payload(
        request.table.payload(),
        "admitted Iceberg row-mutation table",
    )?;
    // Public scan columns must not change the signed writer identity or match layout.
    let mut payload = payload;
    payload.metadata_columns.retain(|name| {
        !crate::typed_read::schema_binding::SQL_METADATA_COLUMNS
            .iter()
            .any(|column| column.column_name() == name)
    });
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
    // The strategy rule and its fail-fast write guards live in the connector.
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
    // The match layout is connector-signed rather than name-derived by SQL:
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
            let document = crate::schema_mapping::nominal_declaration::from_metadata(&metadata)?;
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
    // ordinary admitted table handle names the connector's default/current ref,
    // so reusing it would silently scan main for a branch mutation. Freeze a
    // second connector-owned handle whose `Current` selector means this exact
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
    // rebuilding it from generic writer fields. The Connector's composition is
    // the sole owner of field IDs, defaults, hidden annotations, and physical
    // read carriers, and frozen read admission compares every one of them.
    let match_source_schema = projected_schema(&match_source_payload, &[])?;
    let match_source = ConnectorTableHandle::try_new(
        owner.catalog_name.clone(),
        encode_payload(&match_source_payload, "row-mutation match source")?,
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
                        "connector target declaration is absent",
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
    owner: &LocalConnectorBindingKey,
    table: &ConnectorTableHandle,
    domain: &[u8],
) -> Sha256 {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(owner.catalog_name.as_str().as_bytes());
    hasher.update(owner.incarnation.to_bytes());
    hasher.update(table.payload());
    hasher
}

fn row_mutation_field_prefix(
    owner: &LocalConnectorBindingKey,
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
    owner: &LocalConnectorBindingKey,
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
    owner: &LocalConnectorBindingKey,
    table: &ConnectorTableHandle,
    role: &[u8],
    ordinal: u32,
) -> ConnectorWriteFieldToken {
    token_at_ordinal(&row_mutation_field_prefix(owner, table, role), ordinal)
}

/// Sign the single logical-effect column. Unlike the identity and target
/// domains this one deliberately does not mix in the incarnation.
fn row_mutation_effect_token(
    owner: &LocalConnectorBindingKey,
    table: &ConnectorTableHandle,
) -> ConnectorWriteFieldToken {
    let mut hasher = Sha256::new();
    hasher.update(b"novarocks.iceberg.row-mutation-effect.v1\0");
    hasher.update(owner.catalog_name.as_str().as_bytes());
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
    use novarocks_connector_types::{ConnectorWriteOperationId, LocalConnectorBindingEpoch};
    let owner = LocalConnectorBindingKey {
        catalog_name: source.owner().clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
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
mod tests;
