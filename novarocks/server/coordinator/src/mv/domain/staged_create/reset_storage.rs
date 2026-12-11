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

use std::{collections::BTreeMap, sync::Arc};

use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorDocumentManagementAdmission,
    ConnectorDocumentStorage, ConnectorDocumentVersion, ConnectorMvStorageResetBase,
    ConnectorMvStorageResetDefinition, ConnectorPreparedMvStorageReset, ConnectorRequestContext,
    ConnectorStagedMvStorageProperties, ConnectorTableMetadata, KeyedMutation, KeyedMutationIntent,
    KeyedMvStorageReset, MvStorageObservationPort,
};
use novarocks_connector_types::DdlPropertyValue;
use novarocks_mv::persistence::{
    aggregate_state::AggregateStateBinding,
    codec::{ConfigurationDocument, DefinitionDocument},
    create_documents::{MvInterpretationFacts, build_mv_reset_interpretation},
    keyed_documents::{MvKeyedObservedCurrentDocuments, keyed_view_reset_document_set},
    storage_mapping::{build_storage_mapping, storage_mapping_requests},
};

use crate::mv::domain::{
    application::{MvApplicationError, MvApplicationErrorKind},
    iceberg_refresh::{IcebergMvCreatePlan, stateless_mv_runtime_layout},
};

pub(crate) struct ResultStorageResetInput<'a> {
    pub(crate) plan: &'a IcebergMvCreatePlan,
    pub(crate) definition: &'a DefinitionDocument,
    pub(crate) observed: &'a MvKeyedObservedCurrentDocuments,
    pub(crate) layout: ConnectorPreparedMvStorageReset,
    pub(crate) storage_observation: &'a dyn MvStorageObservationPort,
    /// Configuration is changed only by the replacement statement.
    pub(crate) configuration: Option<&'a ConfigurationDocument>,
    pub(crate) aggregate: Option<(AggregateStateBinding, ConnectorDocumentVersion)>,
    pub(crate) context: &'a ConnectorRequestContext,
}

pub(crate) async fn purge_exact_aggregate_storage(
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    documents: &ConnectorDocumentStorage,
    result: &novarocks_connector_types::ConnectorTableIdentity,
    owner: &novarocks_connector_types::ConnectorTableObjectId,
    state: &AggregateStateBinding,
    context: ConnectorRequestContext,
    receiving: &novarocks_connector_api::connector::ConnectorCatalogMutationReceiving,
) -> Result<(), novarocks_connector_types::ConnectorError> {
    use novarocks_connector_api::connector::{
        AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT, ConnectorMvTablePurgeCondition,
        ConnectorSlotName, ExternalMutationEffect, ExternalMutationFinalization,
        ExternalMutationOutcome, KeyedDocumentReadError,
    };
    use novarocks_connector_types::{
        ConnectorErrorKind, ConnectorTableObjectBindingFailure, ConnectorTableObjectId,
    };
    let table = state.state_table(result);
    let object = ConnectorTableObjectId::try_new(bytes::Bytes::from(state.table_uuid.to_string()))?;
    let observed = match documents
        .observe_keyed_documents_async(super::keyed_request(
            documents,
            table.clone(),
            object.clone(),
            context.clone(),
        ))
        .await
    {
        Ok(observed) => observed,
        Err(KeyedDocumentReadError::Invalid(error))
            if error.kind() == ConnectorErrorKind::NotFound
                || error.table_object_binding_failure()
                    == Some(ConnectorTableObjectBindingFailure::Replaced) =>
        {
            return Ok(());
        }
        Err(error) => {
            return Err(novarocks_connector_types::ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                error.to_string(),
            ));
        }
    };
    let owner_slot =
        ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)?;
    let exact_owner =
        novarocks_connector_api::connector::aggregate_state_storage_owner(&observed.slots)?;
    let slot = observed
        .slots
        .get(&owner_slot)
        .filter(|_| {
            exact_owner.as_ref() == Some(owner)
                && state.matches_state_table(result, &observed.table, &observed.object_id, owner)
        })
        .ok_or_else(|| {
            novarocks_connector_types::ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "MV cannot prove the retired aggregate state object's ownership",
            )
        })?;
    let operation = documents.prepare_mv_table_purge(
        table,
        object,
        ConnectorMvTablePurgeCondition::ManagedAggregateOwner(slot.clone()),
    )?;
    let mutation = planning.derive_mutation_lease()?;
    mutation
        .execute_operation_async_in(
            novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                uuid::Uuid::now_v7().into_bytes(),
            ),
            operation,
            context,
            receiving,
        )
        .await?;
    match receiving.observation().validated_outcome() {
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied | ExternalMutationEffect::NoOp,
            finalization: ExternalMutationFinalization::Complete,
            ..
        })) => Ok(()),
        Some(Ok(
            ExternalMutationOutcome::KnownUncommitted { failure, .. }
            | ExternalMutationOutcome::CommitUnknown { failure, .. }
            | ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Failed(failure),
                ..
            },
        )) => Err(failure.connector_source().cloned().unwrap_or_else(|| {
            novarocks_connector_types::ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                failure.to_string(),
            )
        })),
        Some(Err(error)) => Err(error.clone()),
        _ => Err(novarocks_connector_types::ConnectorError::new(
            ConnectorErrorKind::Internal,
            "MV aggregate storage purge returned no exact outcome",
        )),
    }
}

pub(crate) fn preflight_result_storage_layout(
    plan: &IcebergMvCreatePlan,
    observed: &MvKeyedObservedCurrentDocuments,
    original_storage: &ConnectorTableMetadata,
    document_storage: &ConnectorDocumentStorage,
    admission: ConnectorDocumentManagementAdmission,
    replace_properties: bool,
    context: &ConnectorRequestContext,
) -> Result<ConnectorPreparedMvStorageReset, MvApplicationError> {
    let public = observed
        .public_view
        .as_ref()
        .ok_or_else(|| invalid("MV reset has no current public view"))?;
    let base = ConnectorMvStorageResetBase {
        admission,
        metadata: observed.view.metadata_version.clone(),
        root: public.root_binding,
    };
    let columns = plan
        .columns
        .iter()
        .map(crate::catalog_application::statement::connector_column)
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid)?;
    let declarations = plan
        .stateless_output_declarations()
        .iter()
        .map(|output| output.value_type().clone())
        .collect();
    let sort_columns = if replace_properties {
        Some(
            plan.storage
                .properties
                .iter()
                .find_map(|(name, value)| match (name.as_ref(), value) {
                    ("sorted_by", DdlPropertyValue::ArrayVarchar(columns)) => Some(columns.clone()),
                    _ => None,
                })
                .unwrap_or_default(),
        )
    } else {
        None
    };
    document_storage
        .prepare_mv_storage_reset(
            &base,
            original_storage,
            &ConnectorMvStorageResetDefinition {
                columns,
                storage: Arc::new(ConnectorStagedMvStorageProperties::new(
                    plan.storage.visible_partition_sources.clone(),
                    Some(declarations),
                    plan.storage.properties.clone(),
                    BTreeMap::new(),
                )),
                sort_columns,
                replace_properties,
            },
            context,
        )
        .map_err(provider)
}

pub(crate) fn prepare_result_storage_reset(
    input: ResultStorageResetInput<'_>,
) -> Result<ConnectorCatalogMutationOperation, MvApplicationError> {
    let plan = input.plan;
    let observed = input.observed;
    let public = observed
        .public_view
        .as_ref()
        .ok_or_else(|| invalid("MV reset has no current public view"))?;
    let preview = input.layout;
    let base = preview.base().clone();
    let mut binding = plan.binding_document.clone();
    let view = binding
        .view
        .as_mut()
        .ok_or_else(|| invalid("MV reset requires the new view binding"))?;
    if view.view_uuid != Some(public.version.uuid)
        || view.reset_operation_id != Some(base.admission.operation_id().to_bytes())
    {
        return Err(invalid(
            "MV reset is not tied to its public identity and original operation",
        ));
    }
    let layout = input.aggregate.map(|(state, layout)| {
        binding.aggregate_state = Some(state);
        layout
    });
    let runtime_layout = stateless_mv_runtime_layout();
    let interpretation = build_mv_reset_interpretation(
        MvInterpretationFacts {
            definition: input.definition,
            sql_facts: &plan.create_persistence_facts,
            runtime_layout: &runtime_layout,
            source_observations: &plan.source_field_observations,
            target_identity: &plan.property.identity,
            apply_key_column_name: None,
            branch_column_name: None,
        },
        &preview,
        layout.is_some(),
    )
    .map_err(invalid)?;
    let outputs = storage_mapping_requests(&plan.create_persistence_facts, &interpretation)
        .map_err(|error| invalid(error.to_string()))?;
    let mapping = input
        .storage_observation
        .map_reset_storage(&preview, &outputs, input.context.clone())
        .map_err(provider)?;
    let mapping = build_storage_mapping(&plan.create_persistence_facts, &outputs, mapping)
        .map_err(|error| invalid(error.to_string()))?;
    let documents = keyed_view_reset_document_set(
        &interpretation,
        input.configuration,
        binding,
        mapping,
        layout,
    )
    .map_err(|error| invalid(error.to_string()))?;
    let resolved_markers = observed
        .view
        .markers
        .iter()
        .filter(|(key, _)| {
            key.owner == novarocks_connector_api::connector::MV_RESULT_DOCUMENT_OWNER
        })
        .map(|(key, marker)| (key.clone(), marker.digest(key)))
        .collect();
    Ok(ConnectorCatalogMutationOperation::KeyedDocuments {
        intent: KeyedMutationIntent {
            admission: base.admission,
            expected_snapshot: base.metadata.snapshot_id(),
            expected_metadata: base.metadata,
            mutation: KeyedMutation::StorageReset(Box::new(KeyedMvStorageReset {
                layout: preview,
                documents,
                resolved_markers,
            })),
        },
    })
}

fn invalid(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}

fn provider(error: novarocks_connector_types::ConnectorError) -> MvApplicationError {
    MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
}
