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

use super::inventory::{
    confirm_private_mv_drop, prepare_namespace_cascade, recheck_ordinary_cascade_table,
};
use crate::query::mv_action::{
    observed_drop_storage, public_drop_aggregate, public_name_no_longer_owns_storage,
};
use novarocks_catalog::{
    connector::mutation::command_error_from_connector,
    drop_publication::{DropProtection, DropPublication, PreparedNamespaceCascade, changed_child},
    query_catalog::relation::observe_public_view,
};
use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT, ConnectorCatalogMutationOperation,
    ConnectorControlPlanningPin, ConnectorMaterializedViewMutation, ConnectorMvTablePurgeCondition,
    ConnectorRequestContext, ConnectorSlotName, ConnectorTableRequest, ConnectorTableResolution,
    ExternalMutationEffect, MV_RESULT_DOCUMENT_OWNER,
};
use novarocks_connector_types::{
    ConnectorControlRuntimeId, ConnectorCurrentView, ConnectorError, ConnectorErrorKind,
    ConnectorMutationOperationId, ConnectorNamespaceIdentity, ConnectorObjectKind,
    ConnectorTableIdentity, ConnectorTableObjectId, ConnectorViewIdentity, DropPolicy,
};
use novarocks_query::api::{CommandError, CommandErrorKind};
use std::sync::Arc;
pub(crate) struct ProtectedDrops {
    pub(crate) application: Option<Arc<dyn novarocks_catalog::CatalogApplicationPort>>,
    pub(crate) activity: novarocks_mv::activity::MvActivityGate,
    pub(crate) index: novarocks_mv::rewrite_index::RewriteIndex,
}
async fn captured_id(
    pin: &ConnectorControlPlanningPin,
    table: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableObjectId, ConnectorError> {
    let inventory = pin.binding().view_metadata().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Catalog has no exact MV inventory",
        )
    })?;
    inventory
        .observe_mv_inventory_table_id(ConnectorTableRequest {
            table: table.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        })
        .await
}

fn require_no_known_write(
    activity: &novarocks_mv::activity::MvActivityGate,
    table: &ConnectorTableIdentity,
    object: &ConnectorTableObjectId,
) -> Result<(), CommandError> {
    if activity.protects(table, object) {
        return Err(CommandError::new(
            CommandErrorKind::Conflict,
            "The MV storage object has locally observed activity",
        ));
    }
    Ok(())
}

fn public_storage_error(error: novarocks_mv::ports::MvConnectorFailure) -> CommandError {
    let result = match error.original_failure() {
        Some(cause) => CommandError::from_failure_cause(cause.clone()),
        None => CommandError::new(CommandErrorKind::Failed, error.message().to_owned()),
    };
    result.with_compile_control(error.compile_control_error())
}

#[async_trait::async_trait]
impl DropProtection for ProtectedDrops {
    async fn prepare_namespace_cascade(
        &self,
        pin: &ConnectorControlPlanningPin,
        namespace: ConnectorNamespaceIdentity,
        if_exists: bool,
        context: ConnectorRequestContext,
    ) -> Result<Option<PreparedNamespaceCascade>, ConnectorError> {
        prepare_namespace_cascade(pin, namespace, if_exists, context).await
    }
    async fn recheck_ordinary_cascade_table(
        &self,
        pin: &ConnectorControlPlanningPin,
        table: &ConnectorTableIdentity,
        expected: ConnectorTableObjectId,
        context: &ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        recheck_ordinary_cascade_table(pin, table, expected, context).await
    }
    fn clear_public_view(
        &self,
        runtime: ConnectorControlRuntimeId,
        view: &ConnectorViewIdentity,
        uuid: [u8; 16],
    ) {
        self.index.clear_if_view(
            crate::mv::domain::rewrite_prep::admitted_runtime(
                self.application.as_deref(),
                &view.catalog_name,
            ),
            runtime,
            view,
            uuid,
        );
    }
    async fn drop_private(
        &self,
        publication: &DropPublication<'_>,
        target: &ConnectorTableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError> {
        let expected = match captured_id(publication.pin(), target, context).await {
            Ok(object) => object,
            Err(error)
                if publication.if_exists() && error.kind() == ConnectorErrorKind::NotFound =>
            {
                return Ok(());
            }
            Err(error) => return Err(command_error_from_connector(error)),
        };
        let proof = confirm_private_mv_drop(publication.pin(), target, &expected, context.clone())
            .await
            .map_err(command_error_from_connector)?;
        require_no_known_write(&self.activity, target, &expected)?;
        if let Some(owner) = proof.storage_owner() {
            require_no_known_write(&self.activity, &owner.table, &owner.object_id)?;
        }
        let (observed, _owner) = proof.into_parts();
        let documents = publication
            .pin()
            .derive_document_storage_lease()
            .map_err(command_error_from_connector)?;
        let condition = if let Some(root) = observed.roots.get(MV_RESULT_DOCUMENT_OWNER) {
            ConnectorMvTablePurgeCondition::ManagedResult(root.identity)
        } else {
            let slot = ConnectorSlotName::try_new(
                AGGREGATE_STATE_DOCUMENT_OWNER,
                AGGREGATE_STATE_OWNER_SLOT,
            )
            .map_err(command_error_from_connector)?;
            let owner = observed.slots.get(&slot).ok_or_else(|| {
                CommandError::new(
                    CommandErrorKind::Conflict,
                    "The confirmed aggregate state has no original owner slot",
                )
            })?;
            ConnectorMvTablePurgeCondition::ManagedAggregateOwner(owner.clone())
        };
        let operation = documents
            .prepare_mv_table_purge(observed.table, observed.object_id, condition)
            .map_err(command_error_from_connector)?;
        let operation_id =
            ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
        publication
            .invoke_identified(operation_id, operation, context.clone())
            .await?;
        publication.forget(target)?;
        Ok(())
    }

    async fn drop_public_view(
        &self,
        publication: &DropPublication<'_>,
        original: ConnectorCurrentView,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError> {
        let activity = self.activity.begin().map_err(|_| {
            CommandError::new(
                CommandErrorKind::Conflict,
                "MV activity admission is closed",
            )
        })?;
        let Some(view) = observe_public_view(
            publication.pin(),
            original.identity.clone(),
            context.clone(),
            None,
        )
        .await
        .map_err(command_error_from_connector)?
        else {
            return Ok(());
        };
        if original.version.uuid != view.version.uuid
            || !matches!(view.kind, ConnectorObjectKind::MaterializedView { .. })
        {
            return Err(changed_child());
        }
        let storage = match observed_drop_storage(publication.pin(), &view, context.clone()).await {
            Ok(storage) => storage,
            Err(error) => {
                tracing::warn!(view = ?view.identity, %error, "Iceberg CASCADE could not identify the original MV storage");
                None
            }
        };
        if let Some(storage) = &storage {
            activity.protect(&storage.result, &storage.object);
        }
        let committed = publication
            .invoke(
                ConnectorCatalogMutationOperation::MaterializedView(
                    ConnectorMaterializedViewMutation::Drop {
                        view: view.identity.clone(),
                        expected_uuid: view.version.uuid,
                        policy: DropPolicy::NoOpIfMissing,
                    },
                ),
                context.clone(),
            )
            .await?;
        let Some(storage) = storage else {
            return Ok(());
        };
        if committed.effect != ExternalMutationEffect::Applied {
            return Ok(());
        }
        let cleanup_context = committed
            .finalization
            .ok_or_else(|| {
                CommandError::new(
                    CommandErrorKind::Conflict,
                    "Original MV DROP did not grant its storage cleanup phase",
                )
            })?
            .map_err(command_error_from_connector)?;
        if !public_name_no_longer_owns_storage(publication.pin(), &view, cleanup_context.clone())
            .await
            .map_err(public_storage_error)?
        {
            return Ok(());
        }
        let documents = publication
            .pin()
            .derive_document_storage_lease()
            .map_err(command_error_from_connector)?;
        let aggregate = public_drop_aggregate(&documents, &storage, &cleanup_context)
            .await
            .map_err(public_storage_error)?;
        for (table, object, condition) in
            std::iter::once((storage.result, storage.object, storage.condition)).chain(aggregate)
        {
            let operation = documents
                .prepare_mv_table_purge(table, object, condition)
                .map_err(command_error_from_connector)?;
            let id = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let context = cleanup_context
                .clone()
                .for_original_mv_cleanup(id, &operation)
                .map_err(command_error_from_connector)?;
            publication
                .invoke_identified(id, operation, context)
                .await?;
        }
        Ok(())
    }
}
