// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::sync::Arc;

use novarocks_spi::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceipt,
    ConnectorCatalogMutationRequest, ConnectorControlPlanningPin, ConnectorCurrentView,
    ConnectorError, ConnectorErrorKind, ConnectorMaterializedViewMutation,
    ConnectorMutationOperationId, ConnectorObjectKind, ConnectorProviderBindingKey,
    ConnectorRequestContext, ConnectorStorageTableIdentifier, ConnectorViewDefinition,
    ConnectorViewIdentity, CreatePolicy,
};

/// One exact public definition and its Provider preview, retained on the
/// original action before preparing or resetting the storage.
pub(crate) struct PreparedMvPublicDefinition {
    operation: ConnectorMaterializedViewMutation,
    storage: ConnectorStorageTableIdentifier,
    digest: [u8; 32],
}

impl PreparedMvPublicDefinition {
    pub(crate) fn create(
        planning: &ConnectorControlPlanningPin,
        view: ConnectorViewIdentity,
        storage: ConnectorStorageTableIdentifier,
        definition: ConnectorViewDefinition,
        comment: Option<Arc<str>>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        let capability = planning
            .binding()
            .view_metadata()
            .ok_or_else(no_view_capability)?;
        let digest =
            capability.preview_materialized_view_definition(&definition, &storage, context)?;
        Ok(Self {
            operation: ConnectorMaterializedViewMutation::Create {
                view,
                definition,
                storage_table: storage.clone(),
                properties: comment
                    .into_iter()
                    .map(|value| ("comment".into(), value))
                    .collect(),
                policy: CreatePolicy::FailIfExists,
            },
            storage,
            digest,
        })
    }

    pub(crate) async fn replace(
        planning: &ConnectorControlPlanningPin,
        original: &ConnectorCurrentView,
        definition: ConnectorViewDefinition,
        comment: Option<Arc<str>>,
        context: ConnectorRequestContext,
        io: &crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo,
    ) -> Result<Self, ConnectorError> {
        let ConnectorObjectKind::MaterializedView { storage_table } = &original.kind else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Replacement target is not a materialized view",
            ));
        };
        let operation = ConnectorMaterializedViewMutation::Replace {
            view: original.identity.clone(),
            expected_uuid: original.version.uuid,
            definition,
            storage_table: storage_table.clone(),
            properties: comment
                .into_iter()
                .map(|value| ("comment".into(), value))
                .collect(),
        };
        let digest = io
            .preflight_view_replacement(planning, operation.clone(), context)
            .await?;
        Ok(Self {
            operation,
            storage: storage_table.clone(),
            digest,
        })
    }

    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub(crate) fn storage(&self) -> &ConnectorStorageTableIdentifier {
        &self.storage
    }

    pub(crate) fn identity(&self) -> &ConnectorViewIdentity {
        self.operation.view()
    }

    pub(crate) fn replaces_existing(&self) -> bool {
        self.operation.expected_uuid().is_some()
    }

    pub(crate) fn request(
        &self,
        planning: &ConnectorControlPlanningPin,
        operation_id: ConnectorMutationOperationId,
        context: ConnectorRequestContext,
    ) -> ConnectorCatalogMutationRequest {
        ConnectorCatalogMutationRequest {
            operation_id,
            target: ConnectorProviderBindingKey {
                instance_id: planning.binding().descriptor().instance_id.clone(),
                incarnation: planning.binding().incarnation(),
            },
            operation: ConnectorCatalogMutationOperation::MaterializedView(self.operation.clone()),
            context,
        }
    }

    pub(crate) fn verify_receipt(
        &self,
        receipt: &ConnectorCatalogMutationReceipt,
    ) -> Result<ConnectorCurrentView, ConnectorError> {
        let observed = receipt
            .committed_view()
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "MV view write returned no metadata",
                )
            })?
            .as_ref()
            .map_err(Clone::clone)?;
        self.verify_observation(observed)?;
        Ok(observed.clone())
    }

    pub(crate) fn verify_observation(
        &self,
        observed: &ConnectorCurrentView,
    ) -> Result<(), ConnectorError> {
        if &observed.identity != self.identity()
            || self
                .operation
                .expected_uuid()
                .is_some_and(|expected| expected != observed.version.uuid)
            || observed.kind
                != (ConnectorObjectKind::MaterializedView {
                    storage_table: self.storage.clone(),
                })
            || observed.definition_digest != Ok(self.digest)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "MV view write returned a different object, storage pointer, or definition",
            ));
        }
        Ok(())
    }
}

fn no_view_capability() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Catalog has no materialized view capability",
    )
}
