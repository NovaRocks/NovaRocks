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

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, ConnectorTableMetadata, ConnectorTablePreparation,
    ConnectorTableRequest, ConnectorTableResolution,
};
use novarocks_connector_types::ConnectorReadReferenceFacts;
use novarocks_connector_types::PureConnectorCompileError;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LocalConnectorBindingKey};

use super::{
    IcebergMetadata, IcebergPreparedTableFacts, TableMetadataProjection,
    read_reference_facts_with_coverage,
};
use crate::catalog::{CatalogTableName, SnapshotLoading};
use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;
use crate::loaded_table::IcebergAttemptTableAccess;

impl IcebergMetadata {
    pub(super) fn statement_observation<'a>(
        &self,
        original: &'a ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<&'a IcebergObservedSourceReadFacts, ConnectorError> {
        self.validate_context(context)?;
        self.ensure_owner(&original.identity.catalog_name)?;
        let facts = original.source_read_facts().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg table is missing its original source observation",
            )
        })?;
        facts.validate_owner(&LocalConnectorBindingKey {
            catalog_name: self.descriptor.catalog_name.clone(),
            incarnation: self.incarnation,
        })?;
        let observation =
            facts.value::<IcebergObservedSourceReadFacts>(self.descriptor.catalog_name.as_str())?;
        if !matches!(observation.projection, TableMetadataProjection::Current)
            || observation.access.identifier().namespace().to_url_string()
                != original.identity.namespace.as_ref()
            || observation.access.identifier().name() != original.identity.table.as_ref()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg statement observation requires the original current base table",
            ));
        }
        Ok(observation)
    }

    pub(super) fn observation_references(
        &self,
        original: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        let observation = self.statement_observation(original, context)?;
        let complete = observation.snapshots == SnapshotLoading::All;
        Ok((
            read_reference_facts_with_coverage(observation.access.metadata(), complete)?,
            complete,
        ))
    }

    pub(super) async fn complete_statement_observation(
        &self,
        original: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorTablePreparation, ConnectorError> {
        let observation = self.statement_observation(original, &context)?;
        let access = &observation.access;
        let complete = if observation.snapshots == SnapshotLoading::All {
            (**access).clone()
        } else {
            self.runtime
                .complete_frozen_table_access(access, &context)
                .await?
        };
        let request = ConnectorTableRequest {
            table: original.identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context,
        };
        let facts = self.statement_table_facts(request, &complete, SnapshotLoading::All)?;
        Ok(ConnectorTablePreparation::new(
            self.descriptor.catalog_name.clone(),
            facts,
        ))
    }

    pub(super) fn create_statement_snapshot(
        &self,
        original: &ConnectorTableMetadata,
        snapshot_id: i64,
        context: &ConnectorRequestContext,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
        creation.work(1)?;
        let observation = self.statement_observation(original, context)?;
        let request = ConnectorTableRequest {
            table: original.identity.clone(),
            resolution: ConnectorTableResolution::HistoricalSnapshot(snapshot_id),
            context: context.clone(),
        };
        let facts =
            self.statement_table_facts(request, &observation.access, observation.snapshots)?;
        self.create_table_from_observation(facts, creation)
    }

    pub(super) fn statement_table_facts(
        &self,
        request: ConnectorTableRequest,
        access: &IcebergAttemptTableAccess,
        snapshots: SnapshotLoading,
    ) -> Result<IcebergPreparedTableFacts, ConnectorError> {
        let resources = self.runtime.resources();
        let binding = resources
            .planning_binding()
            .for_request(request.context.clone());
        let loaded = access.reacquired_request_scoped(
            binding,
            resources.catalog_runtime().iceberg_runtime().clone(),
        )?;
        Ok(IcebergPreparedTableFacts {
            table_name: request.table.table.to_string(),
            request,
            loaded,
            metadata_table_type: None,
            snapshots,
            incarnation: self.incarnation,
            generation_owner: Arc::clone(&self.generation_owner),
        })
    }
}

impl crate::metadata_context::IcebergMetadataContext {
    pub(crate) async fn complete_frozen_table_access(
        &self,
        access: &IcebergAttemptTableAccess,
        context: &ConnectorRequestContext,
    ) -> Result<IcebergAttemptTableAccess, ConnectorError> {
        let original_location = access
            .metadata_location()
            .filter(|location| !location.is_empty())
            .ok_or_else(|| {
                frozen_observation_unavailable("the held metadata location is missing")
            })?;
        let resources = self.resources();
        let binding = resources.planning_binding().for_request(context.clone());
        let loaded = self
            .novarocks_catalog()
            .load_table_for_read_with_snapshots(
                CatalogTableName::new(
                    access.identifier().namespace().to_url_string(),
                    access.identifier().name(),
                ),
                binding,
                SnapshotLoading::All,
            )
            .await
            .map_err(|error| {
                if error.kind() == ConnectorErrorKind::NotFound {
                    frozen_observation_unavailable("the table no longer resolves by name")
                } else {
                    error
                }
            })?;
        if loaded.metadata().uuid() != access.metadata().uuid() {
            return Err(frozen_observation_unavailable(
                "the name resolves to another table UUID",
            ));
        }
        match loaded
            .metadata_location()
            .filter(|location| !location.is_empty())
        {
            Some(location) if location == original_location => {}
            Some(_) => {
                return Err(frozen_observation_unavailable(
                    "the metadata location advanced",
                ));
            }
            None => {
                return Err(frozen_observation_unavailable(
                    "the supplemental metadata location is missing",
                ));
            }
        }

        if loaded.metadata().current_snapshot_id() != access.metadata().current_snapshot_id()
            || loaded.metadata().current_schema() != access.metadata().current_schema()
        {
            return Err(frozen_observation_unavailable(
                "the supplemental metadata changes the original Current snapshot or schema",
            ));
        }

        // Only the additional metadata survives this load. Keep the
        // original renewal provenance even if the response vends access.
        Ok(access
            .clone()
            .with_complete_metadata(Arc::new(loaded.metadata().clone())))
    }
}

fn frozen_observation_unavailable(reason: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        format!("Frozen Iceberg table revision cannot be completed: {reason}"),
    )
    .with_retryable_before_progress()
}
