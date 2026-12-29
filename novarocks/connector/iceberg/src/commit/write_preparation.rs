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

//! Connector-owned `ConnectorWriteControl::prepare_write`.
//!
//! Signs the SQL-proposed Arrow input while the Iceberg connector still owns
//! the exact admitted table, so no application layer can decode the handle,
//! substitute a catalog field ID, or recreate a preparation for another
//! connector incarnation.

use arrow::datatypes::{DataType, Field};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorWriteAdmissionPurpose, ConnectorWriteBaseVersion, ConnectorWriteInputRequest,
    ConnectorWriteIntent, ConnectorWritePreparation, ConnectorWritePreparationOutcome,
    ConnectorWritePreparationRequest,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableHandle, ConnectorWriteFieldBinding,
    ConnectorWriteFieldRequest, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    LocalConnectorBindingKey,
};
use sha2::{Digest, Sha256};

use crate::commit::validation::{
    ensure_equality_delete_single_partition_spec_from_metadata,
    ensure_iceberg_write_supported_from_metadata,
};
use crate::commit::write_shared::{
    exact_metadata_write_fields, exact_requested_write_fields, invalid_write_activation,
    snapshot_token, write_target_snapshot_id,
};
use crate::file_reader::execution_payload::decode_payload;
use crate::iceberg::spec::{FormatVersion, TableMetadata};
use crate::metadata::IcebergTablePayload;
use crate::row_lineage_synth::{is_iceberg_last_updated_sequence_number, is_iceberg_row_id};
use crate::storage_inspector::MV_DESCRIPTOR_PACKAGE_ID_PROP;

/// Sign the SQL-proposed Arrow input while the Iceberg connector still owns the
/// exact admitted table.  This is intentionally close to `IcebergTablePayload`:
/// no application layer can decode the handle, substitute a catalog field ID,
/// or recreate a preparation for another connector incarnation.
pub(crate) fn prepare_write(
    request: ConnectorWritePreparationRequest,
    owner: &LocalConnectorBindingKey,
) -> Result<ConnectorWritePreparationOutcome, ConnectorError> {
    request.validate(owner)?;
    if request.intent == ConnectorWriteIntent::RewriteDataFiles {
        return Ok(ConnectorWritePreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Iceberg rewrite preparation requires the original distributed rewrite plan",
            ),
        ));
    }
    let payload: IcebergTablePayload =
        decode_payload(request.table.payload(), "admitted Iceberg write table")?;
    if payload.metadata_table_type.is_some() {
        return Ok(ConnectorWritePreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg metadata tables cannot be write targets",
            ),
        ));
    }
    let table = payload.table_info.as_ref().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "admitted Iceberg write table is missing its frozen table descriptor",
        )
    })?;
    let serialized_metadata = table.serialized_metadata.as_deref().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "admitted Iceberg write table is missing frozen metadata",
        )
    })?;
    let metadata: TableMetadata = crate::metadata_json::from_metadata_str(serialized_metadata)
        .map_err(|error| {
            ConnectorError::new(
                error.connector_kind(ConnectorErrorKind::CorruptData),
                format!("decode admitted Iceberg write metadata: {error}"),
            )
        })?;
    let binding = match crate::document_storage::keyed::view::mv_binding_root(&metadata) {
        Ok(binding) => binding,
        Err(error) => {
            return Ok(ConnectorWritePreparationOutcome::Denied(
                crate::document_storage::observation::keyed_read_error(error),
            ));
        }
    };
    if matches!(request.purpose, ConnectorWriteAdmissionPurpose::OrdinaryDml)
        && (novarocks_connector_api::connector::is_private_mv_table_name(&table.table)
            || binding.is_some()
            || metadata
                .properties()
                .contains_key(MV_DESCRIPTOR_PACKAGE_ID_PROP))
    {
        return Ok(ConnectorWritePreparationOutcome::Denied(
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!(
                    "table {}.{}.{} is a materialized view; use REFRESH MATERIALIZED VIEW to update it",
                    table.catalog, table.namespace, table.table
                ),
            ),
        ));
    }

    let target_fqn = format!("{}.{}.{}", table.catalog, table.namespace, table.table);
    if let Some(denied) = write_support_denial(&metadata, &request, &target_fqn) {
        return Ok(ConnectorWritePreparationOutcome::Denied(denied));
    }

    let input = bind_write_input(&request, owner, &metadata)?;
    if let ConnectorWriteInputShape::EqualityDelete { equality_fields } = &input {
        // Reuse session admission's exact logical-key projection. The same
        // FixedSizeBinary carrier may represent uuid or ordinary fixed data;
        // neither the application nor the carrier can decide this policy.
        if let Err(error) = crate::commit::write_stack::control::equality_delete_recipe(
            &metadata,
            equality_fields,
            &target_fqn,
        ) {
            return Ok(ConnectorWritePreparationOutcome::Denied(error));
        }
    }
    let target_snapshot_id = write_target_snapshot_id(&metadata, request.target_ref.as_str())?;
    let table_uuid = table.table_uuid.as_deref().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "admitted Iceberg write table is missing its table UUID",
        )
    })?;
    let snapshot = snapshot_token(target_snapshot_id);
    let base_version = if request.purpose == ConnectorWriteAdmissionPurpose::MaterializedViewRefresh
        && novarocks_connector_api::connector::is_aggregate_state_table_name(&table.table)
    {
        super::write_shared::mv_aggregate_state_base(
            table_uuid,
            request.target_ref.as_str(),
            target_snapshot_id,
        )?
    } else if request.purpose == ConnectorWriteAdmissionPurpose::MaterializedViewRefresh
        && request.intent == ConnectorWriteIntent::RowDelta
    {
        super::write_shared::mv_content_position_base(
            &metadata,
            request.target_ref.as_str(),
            target_snapshot_id,
        )?
    } else {
        ConnectorWriteBaseVersion::try_new(Bytes::from(format!(
            "iceberg/write-base/v1/{table_uuid}/{}/{snapshot}",
            request.target_ref.as_str()
        )))?
    };
    let preparation_payload = Bytes::from(format!(
        "iceberg/write-preparation/v1/{}/{}/{}/{snapshot}",
        owner.catalog_name.as_str(),
        table_uuid,
        request.target_ref.as_str()
    ));
    Ok(ConnectorWritePreparationOutcome::Prepared(
        ConnectorWritePreparation::try_new(
            owner.clone(),
            request.table,
            request.target_ref,
            request.intent,
            base_version,
            input,
            preparation_payload,
        )?,
    ))
}

/// Write-support guards for the INSERT-shaped intents and for the declared
/// equality-delete input shape.
///
/// These reject table shapes this writer cannot encode. They used to run in the
/// SQL application layer, which had to load a concrete Iceberg table to do it;
/// the rules are Iceberg facts, so they belong here, next to the frozen
/// metadata the connector already decoded.
///
/// Two independent scopings, because the two guard families answer to two
/// different callers:
///
/// - The data-write guards run for `Append` and `Overwrite`. `RowDelta` is deliberately excluded:
///   row-mutation admission runs its own guards through
///   `row_mutation_strategy_from_metadata`, and widening this family *by intent*
///   would newly reject tables that position-delete and deletion-vector writes
///   accept today.
/// - The `ADD EQUALITY DELETE` guards run for the
///   `ConnectorWriteInputRequest::EqualityDelete` *input shape*. That shape is
///   declared by exactly one statement -- `ALTER TABLE ... ADD EQUALITY DELETE`
///   -- and by no other `RowDelta` write, so keying on it reaches the statement
///   these three rules were written for without touching the rest of `RowDelta`.
fn write_support_denial(
    metadata: &TableMetadata,
    request: &ConnectorWritePreparationRequest,
    target_fqn: &str,
) -> Option<ConnectorError> {
    let invalid =
        |message: String| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);

    if matches!(
        request.input,
        ConnectorWriteInputRequest::EqualityDelete { .. }
    ) && let Some(denied) = equality_delete_support_denial(metadata)
    {
        return Some(denied);
    }

    if request.purpose == ConnectorWriteAdmissionPurpose::MaterializedViewRefresh
        && let Err(error) = crate::commit::validation::validate_mv_storage_schema(
            metadata.current_schema(),
            target_fqn,
        )
    {
        return Some(error);
    }

    if request.intent != ConnectorWriteIntent::Append {
        return None;
    }

    if let Err(error) = ensure_iceberg_write_supported_from_metadata(metadata) {
        return Some(invalid(error));
    }

    insert_intent_support_denial(
        metadata,
        request.intent,
        request.target_ref.as_str(),
        target_fqn,
    )
}

/// Existing ADD EQUALITY DELETE table-shape policy. Both preparation and the
/// ordinary session call this before projecting an equality-key recipe, so the
/// caller cannot bypass a table-level refusal by skipping preparation.
pub(crate) fn equality_delete_support_denial(metadata: &TableMetadata) -> Option<ConnectorError> {
    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    if metadata.format_version() == FormatVersion::V1 {
        return Some(invalid(
            "ADD EQUALITY DELETE requires an Iceberg v2 or v3 table".to_string(),
        ));
    }
    if let Err(error) = ensure_equality_delete_single_partition_spec_from_metadata(metadata) {
        return Some(invalid(error));
    }
    if !metadata.default_partition_spec().fields().is_empty() {
        return Some(invalid(
            "ADD EQUALITY DELETE currently supports only unpartitioned iceberg tables".to_string(),
        ));
    }
    None
}

/// INSERT-only metadata/ref policy shared by preparation and ordinary data
/// session admission. Generic writer support and equality-delete input policy
/// stay at their existing call sites, with their own error kinds and ordering.
pub(crate) fn insert_intent_support_denial(
    metadata: &TableMetadata,
    intent: ConnectorWriteIntent,
    target_ref: &str,
    target_fqn: &str,
) -> Option<ConnectorError> {
    if intent != ConnectorWriteIntent::Append {
        return None;
    }
    if let Err(error) = crate::commit::validation::validate_data_file_schema(
        metadata.current_schema(),
        metadata.format_version() as u8,
        target_fqn,
    ) {
        return Some(error);
    }
    let invalid =
        |message: String| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);

    // Branch writes carry row-lineage semantics, which are Iceberg v3 only.
    if target_ref != "main" {
        let format_version = metadata.format_version();
        if format_version != FormatVersion::V3 {
            return Some(invalid(format!(
                "iceberg ref: branch writes require Iceberg v3 tables (table {} is v{})",
                target_fqn, format_version as u8,
            )));
        }
    }

    crate::commit::model::validate_target_branch(metadata, target_ref)
        .err()
        .map(invalid)
}

fn bind_write_input(
    request: &ConnectorWritePreparationRequest,
    owner: &LocalConnectorBindingKey,
    metadata: &TableMetadata,
) -> Result<ConnectorWriteInputShape, ConnectorError> {
    let authored = freeze_write_input_request(metadata, &request.input, &request.context)?;
    Ok(match &authored {
        ConnectorWriteInputRequest::Data { fields } => ConnectorWriteInputShape::Data {
            fields: bind_write_fields(fields, owner, &request.table, request.intent, 1)?,
        },
        ConnectorWriteInputRequest::RowLineage {
            data_fields,
            row_identity_fields,
        } => ConnectorWriteInputShape::RowLineage {
            data_fields: bind_write_fields(data_fields, owner, &request.table, request.intent, 2)?,
            row_identity_fields: bind_write_fields(
                row_identity_fields,
                owner,
                &request.table,
                request.intent,
                3,
            )?,
        },
        ConnectorWriteInputRequest::PositionDelete {
            identity_fields,
            partition_source_fields,
        } => ConnectorWriteInputShape::PositionDelete {
            identity_fields: bind_write_fields(
                identity_fields,
                owner,
                &request.table,
                request.intent,
                4,
            )?,
            partition_source_fields: bind_write_fields(
                partition_source_fields,
                owner,
                &request.table,
                request.intent,
                5,
            )?,
        },
        ConnectorWriteInputRequest::DeletionVector {
            identity_fields,
            partition_source_fields,
        } => ConnectorWriteInputShape::DeletionVector {
            identity_fields: bind_write_fields(
                identity_fields,
                owner,
                &request.table,
                request.intent,
                6,
            )?,
            partition_source_fields: bind_write_fields(
                partition_source_fields,
                owner,
                &request.table,
                request.intent,
                7,
            )?,
        },
        ConnectorWriteInputRequest::EqualityDelete { equality_fields } => {
            ConnectorWriteInputShape::EqualityDelete {
                equality_fields: bind_write_fields(
                    equality_fields,
                    owner,
                    &request.table,
                    request.intent,
                    8,
                )?,
            }
        }
    })
}

/// Freeze complete connector declarations before either session-signing entry.
/// The loaded schema and exact metadata roles author execution semantics;
/// caller Field attributes remain source facts and supply no type authority.
pub(crate) fn freeze_write_input_request(
    metadata: &TableMetadata,
    input: &ConnectorWriteInputRequest,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ConnectorWriteInputRequest, ConnectorError> {
    crate::metadata::with_pure_schema_creation(context, |creation| {
        Ok(match input {
            ConnectorWriteInputRequest::Data { fields } => ConnectorWriteInputRequest::Data {
                fields: exact_data_write_fields(metadata, fields, creation)?,
            },
            ConnectorWriteInputRequest::RowLineage {
                data_fields,
                row_identity_fields,
            } => ConnectorWriteInputRequest::RowLineage {
                data_fields: exact_row_lineage_data_write_fields(metadata, data_fields, creation)?,
                row_identity_fields: exact_metadata_write_fields(
                    metadata,
                    row_identity_fields,
                    creation,
                )?,
            },
            ConnectorWriteInputRequest::PositionDelete {
                identity_fields,
                partition_source_fields,
            } => ConnectorWriteInputRequest::PositionDelete {
                identity_fields: exact_metadata_write_fields(metadata, identity_fields, creation)?,
                partition_source_fields: exact_partition_source_write_fields(
                    metadata,
                    partition_source_fields,
                    creation,
                )?,
            },
            ConnectorWriteInputRequest::DeletionVector {
                identity_fields,
                partition_source_fields,
            } => ConnectorWriteInputRequest::DeletionVector {
                identity_fields: exact_metadata_write_fields(metadata, identity_fields, creation)?,
                partition_source_fields: exact_partition_source_write_fields(
                    metadata,
                    partition_source_fields,
                    creation,
                )?,
            },
            ConnectorWriteInputRequest::EqualityDelete { equality_fields } => {
                ConnectorWriteInputRequest::EqualityDelete {
                    equality_fields: exact_requested_write_fields(
                        metadata,
                        equality_fields,
                        creation,
                    )?,
                }
            }
        })
    })
}

/// Freeze the input of the original rewrite from the complete storage schema.
pub(crate) fn freeze_rewrite_write_input_request(
    metadata: &TableMetadata,
    input: &ConnectorWriteInputRequest,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ConnectorWriteInputRequest, ConnectorError> {
    crate::metadata::with_pure_schema_creation(context, |creation| {
        let data_fields =
            crate::commit::write_shared::exact_rewrite_data_write_fields(metadata, creation)?;
        match input {
            ConnectorWriteInputRequest::Data { .. } => Ok(ConnectorWriteInputRequest::Data {
                fields: data_fields,
            }),
            ConnectorWriteInputRequest::RowLineage {
                row_identity_fields,
                ..
            } => Ok(ConnectorWriteInputRequest::RowLineage {
                data_fields,
                row_identity_fields: exact_metadata_write_fields(
                    metadata,
                    row_identity_fields,
                    creation,
                )?,
            }),
            _ => Err(invalid_write_activation(
                "Iceberg data rewrite has no data input",
            )),
        }
    })
}

pub(crate) fn freeze_position_mutation_input(
    metadata: &TableMetadata,
    target_ref: &str,
    snapshot_id: Option<i64>,
    input: &ConnectorWriteInputRequest,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ConnectorWriteInputRequest, ConnectorError> {
    let query_schema = crate::commit::write_shared::position_mutation_read_schema(
        metadata,
        target_ref,
        snapshot_id,
    )?;
    let partition = crate::typed_read::schema_binding::MutationMetadataSchema::try_new(
        metadata,
        &query_schema,
    )?;
    crate::metadata::with_pure_schema_creation(context, |creation| {
        let file = crate::typed_read::IcebergMetadataColumn::Path;
        let position = crate::typed_read::IcebergMetadataColumn::RowPosition;
        let mut identity = Vec::with_capacity(4);
        for role in [file, position] {
            let value = crate::schema_mapping::catalog_value::metadata_column(role, creation)
                .map_err(crate::metadata::metadata_creation_error)?;
            identity.push(ConnectorWriteFieldRequest::try_new_typed(
                Field::new(role.column_name(), value.data_type().clone(), false),
                crate::commit::write_shared::writer_value_with_nullable(&value, false, creation)?,
            )?);
        }
        let partition_fields = partition.write_fields(creation)?;
        Ok(match input {
            ConnectorWriteInputRequest::PositionDelete { .. } => {
                ConnectorWriteInputRequest::PositionDelete {
                    identity_fields: identity,
                    partition_source_fields: Vec::from(partition_fields),
                }
            }
            ConnectorWriteInputRequest::DeletionVector { .. } => {
                ConnectorWriteInputRequest::DeletionVector {
                    identity_fields: identity,
                    partition_source_fields: Vec::from(partition_fields),
                }
            }
            ConnectorWriteInputRequest::RowLineage { data_fields, .. } => {
                identity.extend(partition_fields);
                ConnectorWriteInputRequest::RowLineage {
                    data_fields: exact_row_lineage_data_write_fields(
                        metadata,
                        data_fields,
                        creation,
                    )?,
                    row_identity_fields: identity,
                }
            }
            _ => {
                return Err(invalid_write_activation(
                    "Iceberg position mutation has no row identity",
                ));
            }
        })
    })
}

/// Check the caller's complete declaration against the independently frozen
/// connector input before the session signs it. Preparation may rebuild target
/// facts, but that must never silently repair a caller's execution contract.
pub(crate) fn validate_session_write_input_request(
    proposed: &ConnectorWriteInputRequest,
    authored: &ConnectorWriteInputRequest,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    crate::metadata::with_pure_schema_creation(context, |creation| {
        let mut fields = |proposed: &[ConnectorWriteFieldRequest],
                          authored: &[ConnectorWriteFieldRequest]|
         -> Result<(), ConnectorError> {
            if proposed.is_empty() {
                return Ok(());
            }
            let resource = || {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg session role name index extent is unrepresentable",
                )
            };
            let table = novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout::<
                String,
                &ConnectorWriteFieldRequest,
            >(authored.len())
            .map_err(|_| resource())?;
            let mut max_key_bytes = 0;
            for field in authored {
                creation
                    .work(field.field().name().len())
                    .map_err(crate::metadata::metadata_creation_error)?;
                max_key_bytes = max_key_bytes.max(field.field().name().len());
            }
            // Only this role's borrowed declarations are indexed. ASCII folding
            // retains eq_ignore_ascii_case semantics, including non-ASCII names.
            creation
                .work(1)
                .map_err(crate::metadata::metadata_creation_error)?;
            let mut by_name = std::collections::HashMap::new();
            if let Some(layout) = table.layout {
                creation
                    .request(layout)
                    .map_err(crate::metadata::metadata_creation_error)?;
                creation
                    .work(layout.size())
                    .map_err(crate::metadata::metadata_creation_error)?;
            }
            by_name
                .try_reserve(authored.len())
                .map_err(|_| resource())?;
            for field in authored {
                let mut name = creation
                    .text(field.field().name())
                    .map_err(crate::metadata::metadata_creation_error)?;
                creation
                    .work(name.len())
                    .map_err(crate::metadata::metadata_creation_error)?;
                name.make_ascii_lowercase();
                creation
                    .work(
                        novarocks_scalar_types::owned_resources::hashmap::string_operations_work_upper_bound(
                            table.entries, 1, name.len(), max_key_bytes,
                        )
                        .map_err(|_| resource())?,
                    )
                    .map_err(crate::metadata::metadata_creation_error)?;
                // Preserve the original scan's first match if an authoritative
                // role contains duplicate names; this validator adds no gate.
                by_name.entry(name).or_insert(field);
            }
            for source in proposed {
                creation
                    .work(1)
                    .map_err(crate::metadata::metadata_creation_error)?;
                let mut name = creation
                    .text(source.field().name())
                    .map_err(crate::metadata::metadata_creation_error)?;
                creation
                    .work(name.len())
                    .map_err(crate::metadata::metadata_creation_error)?;
                name.make_ascii_lowercase();
                creation
                    .work(
                        novarocks_scalar_types::owned_resources::hashmap::string_operations_work_upper_bound(
                            table.entries, 1, name.len(), max_key_bytes.max(name.len()),
                        )
                        .map_err(|_| resource())?,
                    )
                    .map_err(crate::metadata::metadata_creation_error)?;
                let target = by_name.get(name.as_str()).copied().ok_or_else(|| {
                    invalid_write_activation(
                        "Iceberg session source field is absent from its authoritative input role",
                    )
                })?;
                let actual = source.execution_type().ok_or_else(|| {
                    invalid_write_activation(
                        "Iceberg session source field has no complete execution declaration",
                    )
                })?;
                let expected = target.execution_type().ok_or_else(|| {
                    invalid_write_activation(
                        "Iceberg session target field has no authoritative complete declaration",
                    )
                })?;
                let storage_matches = match (source.storage_type(), target.storage_type()) {
                    (None, None) => true,
                    (Some(actual), Some(expected)) => {
                        actual.exactly_equals_checked_observed(expected, || {
                            creation
                                .work(1)
                                .map_err(crate::metadata::metadata_creation_error)
                        })?
                    }
                    _ => false,
                };
                if !storage_matches {
                    return Err(invalid_write_activation(
                        "Iceberg session source differs from its authoritative complete storage declaration",
                    ));
                }
                if actual.nullable() && !expected.nullable() {
                    return Err(invalid_write_activation(
                        "Iceberg session nullable source cannot satisfy a required target field",
                    ));
                }
                if !actual.same_physical_binding_ignoring_root_nullability_observed(
                    expected,
                    || {
                        creation
                            .work(1)
                            .map_err(crate::metadata::metadata_creation_error)
                    },
                )? {
                    // Retain the established narrow-integer refusal detail while
                    // comparing its real complete connector declaration.
                    let narrow = matches!(
                        expected.value_type().kind(),
                        novarocks_scalar_types::ValueKind::Scalar(DataType::Int8 | DataType::Int16)
                    );
                    return Err(invalid_write_activation(
                        if narrow && actual.data_type() != expected.data_type() {
                            "Iceberg write input differs from the authoritative scalar integer declaration"
                        } else {
                            "Iceberg session source differs from its authoritative complete execution declaration"
                        },
                    ));
                }
            }
            Ok(())
        };
        match (proposed, authored) {
            (
                ConnectorWriteInputRequest::Data { fields: source },
                ConnectorWriteInputRequest::Data { fields: target },
            ) => fields(source, target),
            (
                ConnectorWriteInputRequest::RowLineage {
                    data_fields: source,
                    row_identity_fields: source_identity,
                },
                ConnectorWriteInputRequest::RowLineage {
                    data_fields: target,
                    row_identity_fields: target_identity,
                },
            ) => {
                fields(source, target)?;
                fields(source_identity, target_identity)
            }
            (
                ConnectorWriteInputRequest::PositionDelete {
                    identity_fields: source,
                    partition_source_fields: source_partition,
                },
                ConnectorWriteInputRequest::PositionDelete {
                    identity_fields: target,
                    partition_source_fields: target_partition,
                },
            )
            | (
                ConnectorWriteInputRequest::DeletionVector {
                    identity_fields: source,
                    partition_source_fields: source_partition,
                },
                ConnectorWriteInputRequest::DeletionVector {
                    identity_fields: target,
                    partition_source_fields: target_partition,
                },
            ) => {
                fields(source, target)?;
                fields(source_partition, target_partition)
            }
            (
                ConnectorWriteInputRequest::EqualityDelete {
                    equality_fields: source,
                },
                ConnectorWriteInputRequest::EqualityDelete {
                    equality_fields: target,
                },
            ) => fields(source, target),
            _ => Err(invalid_write_activation(
                "Iceberg session source and authoritative input roles differ",
            )),
        }
    })
}

/// Rebuild SQL-proposed data fields from the Connector-owned frozen Iceberg
/// schema before signing them. Arrow offset width is part of the execution
/// contract: Iceberg `binary` is `Binary`, while Iceberg `variant` is the
/// engine's encoded `LargeBinary` representation.
fn exact_data_write_fields(
    metadata: &TableMetadata,
    requested: &[ConnectorWriteFieldRequest],
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<Vec<ConnectorWriteFieldRequest>, ConnectorError> {
    for request in requested {
        if metadata
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .all(|field| !field.name.eq_ignore_ascii_case(request.field().name()))
        {
            return Err(invalid_write_activation(format!(
                "Iceberg write input column `{}` is absent from the frozen target schema",
                request.field().name()
            )));
        }
    }
    crate::commit::write_shared::canonical_data_write_fields(metadata, creation)
}

/// Rebuild a row-lineage after-image's data fields from the frozen schema.
///
/// A row-lineage write carries Iceberg's reserved v3 lineage columns with the
/// after-image so a replaced row keeps the identity it already had. Those
/// columns are reserved table-format metadata, not schema fields, so the
/// frozen schema has nothing to rebuild them from and their absence from it is
/// the specification, not a defect in the request. They pass through exactly
/// as proposed -- which is what the write stack signs, and what the
/// row-lineage data branch carries through unchanged.
fn exact_row_lineage_data_write_fields(
    metadata: &TableMetadata,
    requested: &[ConnectorWriteFieldRequest],
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<Vec<ConnectorWriteFieldRequest>, ConnectorError> {
    let is_lineage = |request: &ConnectorWriteFieldRequest| {
        is_iceberg_row_id(request.field().name())
            || is_iceberg_last_updated_sequence_number(request.field().name())
    };
    let target = requested
        .iter()
        .filter(|request| !is_lineage(request))
        .cloned()
        .collect::<Vec<_>>();
    let mut fields = exact_data_write_fields(metadata, &target, creation)?;
    let lineage = requested
        .iter()
        .filter(|request| is_lineage(request))
        .cloned()
        .collect::<Vec<_>>();
    fields.extend(exact_metadata_write_fields(metadata, &lineage, creation)?);
    Ok(fields)
}

fn exact_partition_source_write_fields(
    metadata: &TableMetadata,
    requested: &[ConnectorWriteFieldRequest],
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<Vec<ConnectorWriteFieldRequest>, ConnectorError> {
    let authored = position_delete_partition_field_requests(metadata, creation)?;
    if requested.is_empty() {
        return Ok(authored);
    }
    requested
        .iter()
        .map(|requested| {
            let original = authored
                .iter()
                .find(|field| {
                    field
                        .field()
                        .name()
                        .eq_ignore_ascii_case(requested.field().name())
                })
                .ok_or_else(|| {
                    invalid_write_activation(
                        "partition source field is absent from the frozen spec",
                    )
                })?;
            ConnectorWriteFieldRequest::try_new_typed(
                requested.field().clone(),
                original
                    .execution_type()
                    .expect("connector partition declaration")
                    .clone(),
            )
        })
        .collect()
}

/// Position-delete and deletion-vector SQL only name the fixed row identity.
/// The exact partition-source projection is connector-owned and is added while
/// the frozen Iceberg metadata is still available.
fn position_delete_partition_field_requests(
    metadata: &TableMetadata,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<Vec<ConnectorWriteFieldRequest>, ConnectorError> {
    let declarations = crate::scalar_integer_domain::metadata_declarations(metadata)?;
    metadata
        .default_partition_spec()
        .fields()
        .iter()
        .map(|partition| {
            let source = metadata
                .current_schema()
                .field_by_id(partition.source_id)
                .ok_or_else(|| {
                    invalid_write_activation(format!(
                        "Iceberg position-delete partition source field id {} is absent from the frozen schema",
                        partition.source_id
                    ))
                })?;
            if matches!(source.field_type.as_ref(), crate::iceberg::spec::Type::Variant(_)) {
                return Err(ConnectorError::new(ConnectorErrorKind::Unsupported,
                    "partition descriptor does not support variant payload"));
            }
            let data_type = crate::metadata_batch_reader::iceberg_type_to_arrow_type(source.field_type.as_ref())
                .map_err(invalid_write_activation)?;
            let data_type = match declarations.get(&source.id) {
                Some(domain) => domain.data_type(), None => data_type,
            };
            let binding = crate::metadata_batch_reader::metadata_alias_value_type(
                &data_type, !source.required, creation,
            ).map_err(crate::metadata::metadata_creation_error)?;
            ConnectorWriteFieldRequest::try_new_typed(
                Field::new(&source.name, data_type, !source.required), binding,
            )
        })
        .collect()
}

fn bind_write_fields(
    fields: &[ConnectorWriteFieldRequest],
    owner: &LocalConnectorBindingKey,
    table: &ConnectorTableHandle,
    intent: ConnectorWriteIntent,
    domain: u8,
) -> Result<Vec<ConnectorWriteFieldBinding>, ConnectorError> {
    fields
        .iter()
        .enumerate()
        .map(|(ordinal, request)| {
            let mut hasher = Sha256::new();
            hasher.update(b"novarocks.iceberg.write-field-token.v2\0");
            hasher.update(owner.catalog_name.as_str().as_bytes());
            hasher.update(owner.incarnation.to_bytes());
            hasher.update(table.payload());
            hasher.update(format!("{intent:?}").as_bytes());
            hasher.update([domain]);
            hasher.update((ordinal as u64).to_be_bytes());
            hasher.update(format!("{:?}", request.field()).as_bytes());
            let value = request.execution_type().ok_or_else(|| {
                invalid_write_activation(
                    "Iceberg writer field has no complete connector declaration",
                )
            })?;
            novarocks_connector_types::write_input_projection_identity_observed(
                Some(value),
                request.storage_type(),
                |bytes| {
                    hasher.update(bytes);
                    Ok::<(), ConnectorError>(())
                },
            )?;
            let binding = ConnectorWriteFieldBinding::try_new_typed(
                ConnectorWriteFieldToken::from_bytes(hasher.finalize().into()),
                request.field().clone(),
                value.clone(),
            )?;
            match request.storage_type() {
                Some(storage) => binding.with_storage_type(storage.clone()),
                None => Ok(binding),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
