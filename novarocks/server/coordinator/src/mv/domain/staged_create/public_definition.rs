// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::{fmt::Write, sync::Arc, time::Duration};

use novarocks_mv::freshness::{MV_GRACE_PERIOD_PROPERTY, MV_WHEN_STALE_PROPERTY};
use novarocks_query::sql::trino_admission::TrinoMvPolicy;
use novarocks_sql_parser::ast::MaterializedViewWhenStale;

use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceipt,
    ConnectorCatalogMutationRequest, ConnectorControlPlanningPin,
    ConnectorMaterializedViewMutation, ConnectorRequestContext,
};
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorObjectKind, ConnectorStorageTableIdentifier,
    ConnectorViewDefinition, ConnectorViewIdentity, CreatePolicy, ViewExecutionMode,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, LocalConnectorBindingKey,
};

/// One exact public definition and its Connector preview, retained on the
/// original action before preparing or resetting the storage.
pub(crate) struct PreparedMvPublicDefinition {
    operation: ConnectorMaterializedViewMutation,
    storage: ConnectorStorageTableIdentifier,
    columns: Arc<[novarocks_connector_types::ConnectorViewColumn]>,
}

impl PreparedMvPublicDefinition {
    pub(crate) fn create(
        planning: &ConnectorControlPlanningPin,
        view: ConnectorViewIdentity,
        storage: ConnectorStorageTableIdentifier,
        definition: ConnectorViewDefinition,
        owner: Arc<str>,
        comment: Option<Arc<str>>,
        policy: TrinoMvPolicy,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        let capability = planning
            .binding()
            .view_metadata()
            .ok_or_else(no_view_capability)?;
        let columns =
            capability.preview_materialized_view_definition(&definition, &storage, context)?;
        Ok(Self {
            operation: ConnectorMaterializedViewMutation::Create {
                view,
                definition,
                storage_table: storage.clone(),
                properties: view_properties(comment, policy),
                owner,
                policy: CreatePolicy::FailIfExists,
            },
            storage,
            columns,
        })
    }

    pub(crate) async fn replace(
        planning: &ConnectorControlPlanningPin,
        original: &ConnectorCurrentView,
        definition: ConnectorViewDefinition,
        owner: Arc<str>,
        comment: Option<Arc<str>>,
        policy: TrinoMvPolicy,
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
            properties: view_properties(comment, policy),
            owner,
        };
        let columns = io
            .preflight_view_replacement(planning, operation.clone(), context)
            .await?;
        Ok(Self {
            operation,
            storage: storage_table.clone(),
            columns,
        })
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
            target: LocalConnectorBindingKey {
                catalog_name: planning.binding().descriptor().catalog_name.clone(),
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
        let (definition, properties, owner) = match &self.operation {
            ConnectorMaterializedViewMutation::Create {
                definition,
                properties,
                owner,
                ..
            }
            | ConnectorMaterializedViewMutation::Replace {
                definition,
                properties,
                owner,
                ..
            } => (definition, properties, owner),
            _ => unreachable!("prepared public definition requires CREATE or REPLACE"),
        };
        let metadata = observed.metadata.as_ref().map_err(Clone::clone)?;
        let expected_comment = properties
            .iter()
            .find_map(|(key, value)| (key.as_ref() == "comment").then_some(value));
        if &observed.identity != self.identity()
            || self
                .operation
                .expected_uuid()
                .is_some_and(|expected| expected != observed.version.uuid)
            || observed.kind
                != (ConnectorObjectKind::MaterializedView {
                    storage_table: self.storage.clone(),
                })
            || metadata.identity != observed.identity
            || metadata.iceberg_version != Some(observed.version)
            || metadata.definition.columns != self.columns
            || metadata.definition.dialect != definition.dialect
            || metadata.definition.raw_sql != definition.raw_sql
            || metadata.definition.default_catalog != definition.default_catalog
            || metadata.definition.default_namespace != definition.default_namespace
            || metadata.comment.as_ref() != expected_comment
            || !matches!(&metadata.execution_mode, ViewExecutionMode::Definer { owner: stored } if stored == owner)
            || !properties
                .iter()
                .all(|property| metadata.properties.contains(property))
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "MV view write returned a different object, storage pointer, or definition",
            ));
        }
        Ok(())
    }
}

fn view_properties(comment: Option<Arc<str>>, policy: TrinoMvPolicy) -> Vec<(Arc<str>, Arc<str>)> {
    let when_stale = match policy.when_stale {
        MaterializedViewWhenStale::Inline => "INLINE",
        MaterializedViewWhenStale::Fail => "FAIL",
    };
    let mut properties = vec![(MV_WHEN_STALE_PROPERTY.into(), when_stale.into())];
    properties.extend(
        policy
            .grace_period
            .map(|grace| (MV_GRACE_PERIOD_PROPERTY.into(), iso_duration(grace).into())),
    );
    properties.extend(comment.map(|value| ("comment".into(), value)));
    properties
}

fn iso_duration(grace: Duration) -> String {
    if grace.is_zero() {
        return "PT0S".into();
    }

    let mut out = String::from("PT");
    let hours = grace.as_secs() / 3_600;
    let minutes = grace.as_secs() % 3_600 / 60;
    let seconds = grace.as_secs() % 60;
    if hours != 0 {
        write!(out, "{hours}H").expect("writing to a string is infallible");
    }
    if minutes != 0 {
        write!(out, "{minutes}M").expect("writing to a string is infallible");
    }
    if grace.subsec_nanos() != 0 {
        let fraction = format!("{:09}", grace.subsec_nanos());
        write!(out, "{seconds}.{}S", fraction.trim_end_matches('0'))
            .expect("writing to a string is infallible");
    } else if seconds != 0 {
        write!(out, "{seconds}S").expect("writing to a string is infallible");
    }
    out
}

fn no_view_capability() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Catalog has no materialized view capability",
    )
}
