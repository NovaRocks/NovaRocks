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

use super::*;
use crate::mv::domain::staged_create::{
    create_original::private_aggregate_create::preview_replacement_layout,
    reset_storage::{
        ResultStorageResetInput, preflight_result_storage_layout, prepare_result_storage_reset,
    },
};
use crate::query_execution::mv_assembly::refresh_preparation::pure_reader::capture_visible_refresh_analysis;
use novarocks_connector_api::connector::{
    ConnectorDocumentManagementAdmissionRequest, ConnectorDocumentManagementOperation,
    ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorMutationOperationId, ConnectorTableObjectId};
use novarocks_mv::persistence::keyed_documents::{
    MvKeyedObservedCurrentDocuments, decode_view_keyed_versions,
};

pub(super) fn requires_result_reset(
    current: &MvKeyedObservedCurrentDocuments,
    schema: &MvSchemaValidationObservation,
) -> Result<bool, RefreshError> {
    let public = &current.public_view;
    let (interpretation, versions) = decode_view_keyed_versions(&current.view, public.root_binding)
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let definition = versions
        .binding_document
        .view
        .as_ref()
        .ok_or_else(|| RefreshError::user("S root has no public definition proof"))?;
    if definition.view_uuid != Some(public.version.uuid) {
        return Err(RefreshError::user(
            "MV storage is bound to a different public view",
        ));
    }
    let target = schema.exact_schema();
    Ok(
        target.schema_version != interpretation.target.schema_version
            || target.partition_spec_version != interpretation.target.partition_spec_version
            || target.sort_order_version != interpretation.target.sort_order_version,
    )
}

pub(super) async fn reset_to_current_view(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    binding: &MvTargetBinding,
    current: &MvKeyedObservedCurrentDocuments,
    target: &IcebergMvTarget,
    session_properties: Option<&SessionPropertyInputs>,
    context: &ConnectorRequestContext,
) -> Result<(MvTargetBinding, MvKeyedObservedCurrentDocuments), RefreshError> {
    use crate::mv::domain::persistence::source_bindings::{
        MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
    };
    use novarocks_connector_api::connector::ConnectorOperationControl;
    let public = binding.require_public_view()?.clone();
    let planning = binding.planning_pin();
    let operation = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
    let resolution = &current.definition.query.resolution;
    let sql = &current.definition.query.effective_sql;
    let identity = novarocks_catalog_types::naming::TableIdentity::new(
        public.identity.catalog_name.as_str(),
        &public.identity.namespace,
        &public.identity.view,
    );
    let query = read_stored_mv_query(sql, &identity)
        .map_err(novarocks_sql::compiler::SqlCompileError::Analyze)?;
    let canonical = canonicalize_iceberg_mv_select_query(
        &query,
        Some(&resolution.default_catalog),
        &resolution.default_namespace,
    );
    let definition_error = |error| stored_analysis_failure(error, &identity, sql);
    let (mut analysis, bindings) = capture_visible_refresh_analysis(
        io,
        source,
        Some(&resolution.default_catalog),
        &resolution.default_namespace,
        &canonical,
        Some(&current.versions.binding_document),
        Some(&public),
        context,
    )
    .await
    .map_err(definition_error)?;
    let persistence = analysis
        .refresh_input
        .create_persistence_facts()
        .map_err(|error| {
            definition_error(novarocks_sql::compiler::SqlCompileError::from(error).into())
        })?;
    let nested = bindings.mv.mv_nested_view_reads();
    let observed = observe_mv_view_binding(
        source.storage_observation(),
        &persistence,
        &bindings,
        true,
        context.clone(),
        MvViewBindingInput {
            target: MvViewBindingTarget {
                view_uuid: Some(public.version.uuid),
                reset_operation_id: Some(operation.to_bytes()),
            },
            nested: &nested,
        },
    )
    .map_err(|error| definition_error(error.into()))?;
    analysis.resolved_refs = observed
        .document
        .occurrences
        .iter()
        .map(
            |item| crate::mv::domain::analysis::ResolvedTableRef::Iceberg {
                catalog: item.catalog_at_binding.clone(),
                namespace: item.namespace_at_binding.clone(),
                table: item.relation_at_binding.clone(),
            },
        )
        .collect();
    let shape = prepare_mv_create_shape(target.clone(), analysis)?;
    let control =
        novarocks_query::preparation::planning::sql_compile_control_from_connector_request(context);
    let property = prepare_mv_create_properties(&shape, &control)?;
    let properties = planning
        .binding()
        .metadata()
        .table_definition_properties(binding.metadata(), context)?
        .into_iter()
        .map(|(name, value)| (Arc::from(name), value))
        .collect::<Vec<_>>();
    let stmt = MvCreateStatement {
        if_not_exists: false,
        replace: true,
        comment: None,
        policy: Default::default(),
        select_sql: sql.clone(),
        select_query: query,
        storage: crate::mv::domain::application::MvCreateStorage {
            target: target.clone(),
            binding: LocalConnectorBindingKey {
                catalog_name: binding.identity().catalog_name.clone(),
                incarnation: planning.binding().incarnation(),
            },
            properties: properties.into(),
        },
    };
    let plan = finish_mv_create_preparation(
        shape,
        &stmt,
        property,
        persistence,
        observed.relations,
        observed.document,
        observed.schemas,
    )?;
    let documents = planning.derive_document_storage_lease()?;
    let admission =
        documents.admit_management(ConnectorDocumentManagementAdmissionRequest::try_new(
            documents.owner().clone(),
            documents.catalog_handle().clone(),
            operation,
            current.view.table.clone(),
            Some(current.view.object_id.clone()),
            ConnectorDocumentManagementOperation::Publication,
            context.clone(),
        )?)?;
    let layout = preflight_result_storage_layout(
        &plan,
        current,
        binding.metadata(),
        &documents,
        admission,
        false,
        context,
    )?;
    // The definition is analyzed and nothing is written yet, so an unavailable
    // worker cannot leave a half-reset result.
    io.wait_for_workers().await?;
    let aggregate = prepare_aggregate_layout(
        io,
        source,
        current,
        binding,
        &plan,
        operation,
        session_properties,
        context,
    )
    .await?;
    let previous_aggregate = current.root_aggregate_state_binding().map_err(
        crate::query_execution::mv_assembly::refresh_preparation::io_gate::document_error,
    )?;
    let cleanup =
        crate::query_execution::mv_assembly::refresh_preparation::reset_io::ResetAggregateCleanup {
            retired_after_commit: previous_aggregate.clone().filter(|_| aggregate.is_none()),
            new_if_uncommitted: aggregate
                .as_ref()
                .map(|(binding, _)| binding.clone())
                .filter(|_| previous_aggregate.is_none()),
        };
    let mutation = prepare_result_storage_reset(ResultStorageResetInput {
        plan: &plan,
        definition: &current.definition,
        observed: current,
        layout,
        storage_observation: source.storage_observation(),
        configuration: None,
        aggregate,
        context,
    })?;
    context.original_operation_control().check_active()?;
    let reset = io
        .reset_storage(
            planning,
            current,
            operation,
            mutation,
            cleanup,
            context.clone(),
        )
        .await;
    let lost_reset = match reset {
        Ok(()) => None,
        Err(error) if error.kind() == MvApplicationErrorKind::BindingInvalidated => Some(error),
        Err(error) => return Err(error.into()),
    };
    let table = binding.identity();
    let fresh = io
        .source_table_metadata(planning, context.clone(), &table.namespace, &table.table)
        .await?;
    let observed = crate::mv::domain::lake_rebuild::current_for_observed_storage(
        planning,
        &fresh,
        &public,
        context.clone(),
    )
    .map_err(crate::query_execution::mv_assembly::refresh_preparation::io_gate::document_error)?;
    if observed.view.object_id != current.view.object_id {
        return Err(RefreshError(MvApplicationError::new(
            MvApplicationErrorKind::BindingInvalidated,
            "Materialized view result storage changed identity during reset",
        )));
    }
    let schema = crate::mv::domain::storage_observation::observe_schema_validation(
        source.storage_observation(),
        planning,
        &fresh,
        context.clone(),
    )?;
    if requires_result_reset(&observed, &schema)? {
        return Err(lost_reset.map_or_else(
            || {
                RefreshError::user(
                    "Materialized view result storage advanced before the reset could be used",
                )
            },
            RefreshError,
        ));
    }
    let target = crate::mv::domain::refresh::target_binding::complete_target_binding(
        source.storage_observation(),
        planning.clone(),
        fresh,
        context,
    )?
    .with_public_view(public);
    Ok((target, observed))
}

async fn prepare_aggregate_layout(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    current: &MvKeyedObservedCurrentDocuments,
    result: &MvTargetBinding,
    plan: &IcebergMvCreatePlan,
    operation: ConnectorMutationOperationId,
    session_properties: Option<&SessionPropertyInputs>,
    context: &ConnectorRequestContext,
) -> Result<
    Option<(
        novarocks_mv::persistence::aggregate_state::AggregateStateBinding,
        novarocks_connector_api::connector::ConnectorDocumentVersion,
    )>,
    RefreshError,
> {
    let Some(layout) = plan.aggregate_state_layout.as_ref() else {
        return Ok(None);
    };
    let planning = result.planning_pin();
    let staged = planning.derive_staged_create_lease()?;
    let result_locations = staged.mv_storage_locations(planning, result.metadata(), context)?;
    let view_metadata = result
        .require_public_view()?
        .metadata_location
        .as_ref()
        .ok_or_else(|| RefreshError::user("MV reset lacks the public metadata location"))?;
    let prior = current
        .root_aggregate_state_binding()
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let Some(mut state) = prior else {
        let created = io
            .create_reset_state(
                source,
                planning,
                &current.view,
                (result_locations, view_metadata.clone()),
                layout,
                operation,
                Arc::new(session_properties.cloned().unwrap_or_default()),
                context.clone(),
            )
            .await?;
        return Ok(Some((created.binding, created.layout)));
    };
    let table = state.state_table(&current.view.table);
    let metadata = io
        .source_table_metadata(planning, context.clone(), &table.namespace, &table.table)
        .await?;
    let peer = staged.mv_storage_locations(planning, &metadata, context)?;
    staged.validate_mv_storage_locations(&result_locations, Some(&peer), Some(view_metadata))?;
    let documents = planning.derive_document_storage_lease()?;
    let observed = documents
        .project_keyed_documents_from_observed(&metadata, context.clone())
        .map_err(|error| RefreshError::user(error.to_string()))?;
    let object = ConnectorTableObjectId::try_new(bytes::Bytes::from(state.table_uuid.to_string()))?;
    let owner = novarocks_connector_api::connector::aggregate_state_storage_owner(&observed.slots)?;
    if observed.object_id != object
        || owner.as_ref() != Some(&current.view.object_id)
        || !state.matches_state_table(
            &current.view.table,
            &observed.table,
            &observed.object_id,
            owner.as_ref().expect("matched result owner"),
        )
    {
        return Err(RefreshError::user(
            "Original aggregate storage is missing or replaced; explicitly rebuild the materialized view",
        ));
    }
    let binding = crate::mv::domain::refresh::target_binding::complete_target_binding(
        source.storage_observation(),
        planning.clone(),
        metadata,
        context,
    )?;
    let (_, version) = preview_replacement_layout(
        &documents,
        &observed,
        &binding,
        &current.view.object_id,
        layout,
        operation,
        context,
    )?;
    state.layout =
        novarocks_mv::persistence::aggregate_state::AggregateStateLayoutReference::from_version(
            &version,
        )
        .map_err(|error| RefreshError::user(error.to_string()))?;
    Ok(Some((state, version)))
}
