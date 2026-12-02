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

use super::io_gate::{MvRefreshPreparationIo, provider_error};
use crate::mv::domain::application::{MvApplicationError, MvApplicationErrorKind};
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::mv::domain::refresh::target::IcebergMvTarget;
use crate::mv::domain::refresh::target_binding::MvTargetBinding;
use crate::mv::domain::storage_observation::{
    MvRefreshBaseObservation, MvSchemaValidationObservation, MvSourceSchemaObservation,
};
use novarocks_spi::connector::*;
use novarocks_types::naming::TableIdentity;

/// Pure/domain failures keep their original category. Provider and repository
/// failures retain the actual typed cause through the same preparation result.
#[derive(Clone, Debug)]
pub(crate) struct PreparationError(pub(crate) MvApplicationError);
impl PreparationError {
    #[cfg(test)]
    pub(crate) fn with_context(self, context: impl std::fmt::Display) -> Self {
        let mut error =
            MvApplicationError::new(self.0.kind(), format!("{context}: {}", self.0.message()))
                .with_compile_control(self.0.compile_control_error())
                .with_analyze_error(self.0.analyze_error().cloned());
        if let Some(cause) = self.0.original_failure() {
            error = error.with_original_failure(cause.clone());
        }
        Self(error)
    }

    pub(crate) fn user(message: impl Into<String>) -> Self {
        Self(MvApplicationError::new(
            MvApplicationErrorKind::InvalidRequest,
            message,
        ))
    }
}
impl std::fmt::Display for PreparationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for PreparationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl From<String> for PreparationError {
    fn from(e: String) -> Self {
        Self::user(e)
    }
}
impl From<&str> for PreparationError {
    fn from(e: &str) -> Self {
        Self::user(e)
    }
}
impl From<MvApplicationError> for PreparationError {
    fn from(e: MvApplicationError) -> Self {
        Self(e)
    }
}
impl From<ConnectorError> for PreparationError {
    fn from(e: ConnectorError) -> Self {
        Self(provider_error(e))
    }
}
impl From<novarocks_sql::compiler::SqlCompileError> for PreparationError {
    fn from(e: novarocks_sql::compiler::SqlCompileError) -> Self {
        Self(MvApplicationError::from_compile(e))
    }
}
impl From<crate::mv::domain::lifecycle::RefreshError> for PreparationError {
    fn from(e: crate::mv::domain::lifecycle::RefreshError) -> Self {
        let result = MvApplicationError::new(
            match e.kind {
                crate::mv::domain::lifecycle::RefreshErrorKind::UserError => {
                    MvApplicationErrorKind::InvalidRequest
                }
            },
            e.message.clone(),
        )
        .with_compile_control(e.compile_control_error())
        .with_analyze_error(e.analyze_error().cloned());
        Self(result)
    }
}

/// Missing planned facts and changed object identity are definition failures.
/// Only a newer snapshot of the same exact source invalidates preparation.
pub(crate) fn require_source_snapshot(
    planned: Option<i64>,
    what: &str,
    named: &str,
) -> Result<i64, PreparationError> {
    planned
        .ok_or_else(|| PreparationError::user(format!("{what} has no pinned snapshot for {named}")))
}

pub(crate) fn validate_source_snapshot(
    occurrence: &novarocks_mv_application::persistence::codec::BindingOccurrence,
    observed_object: &novarocks_mv_application::persistence::identity::ObjectIdentity,
    planned_snapshot: i64,
    observed_snapshot: Option<i64>,
    what: &str,
    named: &str,
) -> Result<(), PreparationError> {
    if observed_object != &occurrence.object_id {
        return Err(PreparationError::user(format!(
            "{what} source object changed for D occurrence {}",
            occurrence.occurrence_id,
        )));
    }
    if observed_snapshot != Some(planned_snapshot) {
        return Err(PreparationError(MvApplicationError::new(
            MvApplicationErrorKind::BindingInvalidated,
            format!("{what} source snapshot changed after planning for {named}"),
        )));
    }
    Ok(())
}

impl MvRefreshPreparationIo {
    pub(crate) async fn table_metadata(
        &self,
        controls: &dyn ConnectorControlResolver,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<(ConnectorControlPlanningPin, ConnectorTableMetadata), ConnectorError> {
        let lease = crate::connector::metadata_binding_typed(controls, &table.catalog)?;
        let metadata = self
            .metadata(
                &lease,
                context.clone(),
                &table.namespace,
                &table.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await?;
        Ok((lease, metadata))
    }
    pub(crate) async fn target_binding_with_lease(
        &self,
        storage: &dyn MvStorageObservationPort,
        table: &TableIdentity,
        lease: ConnectorControlPlanningPin,
        context: &ConnectorRequestContext,
    ) -> Result<MvTargetBinding, ConnectorError> {
        crate::mv::domain::refresh::target_binding::validate_target_lease(table, &lease)?;
        let metadata = self
            .metadata(
                &lease,
                context.clone(),
                &table.namespace,
                &table.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await?;
        crate::mv::domain::refresh::target_binding::complete_target_binding(
            storage, lease, metadata, context,
        )
    }
    pub(crate) async fn named_mv_current(
        &self,
        source: &IcebergMvCorePorts,
        target: &IcebergMvTarget,
        context: &ConnectorRequestContext,
    ) -> Result<
        (
            MvTargetBinding,
            novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        ),
        PreparationError,
    > {
        use crate::catalog_application::query_catalog::relation::{
            NamedViewStorage, observe_public_view_storage,
        };
        use novarocks_mv_application::management::PublicMvMutationKey;
        use novarocks_mv_application::persistence::keyed_documents::resolve_current_view_documents;
        use novarocks_spi::connector::{ConnectorViewIdentity, ConnectorViewRequest};
        let planning =
            crate::connector::metadata_binding_typed(source.connector_control(), &target.catalog)?;
        let identity = ConnectorViewIdentity {
            instance_id: planning.binding().descriptor().instance_id.clone(),
            namespace: target.namespace.as_str().into(),
            view: target.table.as_str().into(),
        };
        let missing = || {
            ConnectorError::new(
                ConnectorErrorKind::NotFound,
                format!(
                    "Materialized view '{}.{}.{}' does not exist",
                    target.catalog, target.namespace, target.table
                ),
            )
        };
        self.acquire_public_mv_mutation(source, PublicMvMutationKey::Name(identity.clone()))
            .await?;
        let public = self
            .current_view(
                &planning,
                ConnectorViewRequest {
                    view: identity,
                    context: context.clone(),
                },
            )
            .await?
            .ok_or_else(missing)?;
        let catalog = planning.binding().catalog_handle()?.clone();
        self.acquire_public_mv_mutation(
            source,
            PublicMvMutationKey::View {
                catalog: catalog.clone(),
                uuid: public.version.uuid,
            },
        )
        .await?;
        let observation =
            observe_public_view_storage(&planning, &public, context.clone(), Some(self))
                .await
                .map_err(super::io_gate::document_error)?;
        let (original, documents) = match observation {
            NamedViewStorage::Managed {
                original,
                documents,
            } => (*original, *documents),
            NamedViewStorage::OrdinaryView => return Err(missing().into()),
            NamedViewStorage::CannotResolve => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Materialized view storage cannot be resolved in this catalog",
                )
                .into());
            }
            NamedViewStorage::Foreign(_) => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Materialized view storage is not managed by NovaRocks",
                )
                .into());
            }
        };
        let current = resolve_current_view_documents(documents, catalog, &public)
            .map_err(super::io_gate::document_error)?;
        let binding = crate::mv::domain::refresh::target_binding::complete_target_binding(
            source.storage_observation(),
            planning,
            original,
            context,
        )?;
        Ok((
            binding.with_public_view(std::sync::Arc::new(public)),
            current,
        ))
    }

    pub(crate) async fn schema(
        &self,
        source: &IcebergMvCorePorts,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, PreparationError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().require(table)?;
        let (lease, metadata) = if captured.snapshot.is_some() {
            (captured.planning_pin.clone(), captured.metadata()?)
        } else {
            (captured.planning_pin.clone(), captured.observed.clone())
        };
        let observed = crate::mv::domain::storage_observation::observe_source_schema(
            source.storage_observation(),
            &lease,
            &metadata,
            context.clone(),
        )?;
        crate::mv::domain::refresh::observation::validate_observed_schema_locator(
            observed.table(),
            &metadata.identity,
        )?;
        Ok(observed)
    }
    /// Definition admission uses the Current schema from this Root's initial
    /// observation. Reading uses `schema`, which projects the prepared To.
    pub(crate) fn definition_schema(
        &self,
        source: &IcebergMvCorePorts,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, PreparationError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().require(table)?;
        let observed = crate::mv::domain::storage_observation::observe_source_schema(
            source.storage_observation(),
            &captured.planning_pin,
            &captured.observed,
            context.clone(),
        )?;
        crate::mv::domain::refresh::observation::validate_observed_schema_locator(
            observed.table(),
            &captured.observed.identity,
        )?;
        Ok(observed)
    }
    pub(crate) async fn target_schema(
        &self,
        source: &IcebergMvCorePorts,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSchemaValidationObservation, PreparationError> {
        let (lease, metadata) = self
            .table_metadata(source.connector_control(), table, context)
            .await?;
        let observed = crate::mv::domain::storage_observation::observe_schema_validation(
            source.storage_observation(),
            &lease,
            &metadata,
            context.clone(),
        )?;
        crate::mv::domain::refresh::observation::validate_observed_schema_locator(
            observed.table(),
            &metadata.identity,
        )?;
        Ok(observed)
    }
    pub(crate) async fn current_base(
        &self,
        _source: &IcebergMvCorePorts,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvRefreshBaseObservation, ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().require(table).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        Ok(captured.observation.clone())
    }
    pub(crate) async fn current_revision(
        &self,
        _source: &IcebergMvCorePorts,
        table: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<(MvRefreshBaseObservation, ConnectorExactSemanticRevision), ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().require(table).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        Ok((captured.observation.clone(), captured.revision.clone()))
    }
    pub(crate) async fn snapshot_from_revision(
        &self,
        _controls: &dyn ConnectorControlResolver,
        table: &TableIdentity,
        revision: &ConnectorExactSemanticRevision,
        context: &ConnectorRequestContext,
    ) -> Result<i64, ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().require(table).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        if revision.object_identity() != captured.revision.object_identity() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "MV historical revision names another captured object",
            ));
        }
        // This is the persisted canonical locator, not an endpoint-presence
        // proof. A missing historical From belongs to typed window admission.
        match revision.canonical_read_point() {
            Some(ConnectorCanonicalReadPoint::Snapshot(Some(id))) => Ok(id),
            _ => Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "MV exact revision has no canonical snapshot read point",
            )),
        }
    }
    /// Attach the scan authors from the same analysis used to build B.
    /// Metadata preparation later borrows these values by their settled locator.
    pub(crate) fn install_analyzed_refresh_sources(
        &self,
        source: &IcebergMvCorePorts,
        sql: &novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts,
        bindings: &crate::catalog_application::query_bindings::QueryTableBindingStore,
        observed: &crate::mv::domain::persistence::source_bindings::MvObservedBinding,
        replay: Option<&std::collections::BTreeMap<u32, ConnectorExactSemanticRevision>>,
        context: &ConnectorRequestContext,
    ) -> Result<(), PreparationError> {
        let inventory = self.captured_sources();
        let nested_views = bindings.mv_nested_view_reads();
        for relation in sql.relation_occurrences() {
            let binding = bindings.binding(relation.binding())?;
            let metadata = nested_views
                .get(&relation.binding())
                .map(|upstream| &upstream.original_metadata)
                .or(binding.source_metadata.as_ref())
                .ok_or("MV analyzed source has no retained metadata")?;
            let table = TableIdentity {
                catalog: metadata.identity.instance_id.as_str().to_owned(),
                namespace: metadata.identity.namespace.to_string(),
                table: metadata.identity.table.to_string(),
            };
            let exact = observed
                .revisions
                .get(&relation.occurrence_id().get())
                .ok_or("MV analyzed occurrence has no exact data revision")?;
            let selected = match replay {
                Some(targets) => targets
                    .get(&relation.occurrence_id().get())
                    .ok_or("MV strict recovery lost an original To occurrence")?,
                None => exact,
            };
            if selected.object_identity() != exact.object_identity() {
                return Err("MV strict recovery To belongs to a different source object".into());
            }
            if let Some(previous) = inventory.by_table(&table) {
                if &previous.revision != selected {
                    return Err(
                        "MV occurrences of one table observed different original revisions".into(),
                    );
                }
                continue;
            }
            let lease = binding.admission.exact_planning_pin()?;
            let facts = crate::mv::domain::refresh_io::observe_loaded_refresh_base(
                source.storage_observation(),
                &lease,
                metadata,
                &table,
                context,
            )?;
            if exact.object_identity().value() != facts.object_id().as_bytes()
                || exact.canonical_read_point()
                    != Some(ConnectorCanonicalReadPoint::Snapshot(
                        facts.current_snapshot_id(),
                    ))
            {
                return Err(
                    "MV source planning and data observations identify different objects".into(),
                );
            }
            let (facts, snapshot) = if selected == exact {
                let snapshot = facts.current_snapshot_id();
                (facts, snapshot)
            } else {
                let Some(ConnectorCanonicalReadPoint::Snapshot(Some(snapshot))) =
                    selected.canonical_read_point()
                else {
                    return Err("MV strict recovery To has no canonical snapshot read point".into());
                };
                let facts = MvRefreshBaseObservation::try_new(
                    facts.table().clone(),
                    facts.object_id().clone(),
                    Some(snapshot),
                    context,
                )?;
                (facts, Some(snapshot))
            };
            inventory.install(super::captured_sources::CapturedRefreshSource::new(
                table,
                lease,
                metadata.clone(),
                facts,
                snapshot,
                selected.clone(),
            ))?;
        }
        inventory.set_direct_output_sources(observed.direct_output_sources.clone())?;
        inventory.set_analyzed_fields(observed)?;
        Ok(())
    }

    /// Pin each object once before source schema or query analysis can observe it.
    /// Only completed facts enter the stock; physical CPU/IO custody stays in this gate.
    pub(crate) async fn capture_refresh_sources(
        &self,
        source: &IcebergMvCorePorts,
        binding: &novarocks_mv_application::persistence::codec::BindingDocument,
        baseline: &crate::mv::domain::refresh::planning::RefreshStateBaseline,
        full: bool,
        context: &ConnectorRequestContext,
    ) -> Result<(), PreparationError> {
        use crate::mv::domain::refresh::planning::RefreshStateBaseline;
        use novarocks_spi::connector::read_stack::{
            ConnectorReadChangeWindow, ConnectorReadSourcePreparationRequest, SchemaTableName,
        };
        let RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } = baseline;
        for relation in &binding.occurrences {
            context.original_operation_control().check_active()?;
            let table = TableIdentity {
                catalog: relation.catalog_at_binding.clone(),
                namespace: relation.namespace_at_binding.clone(),
                table: relation.relation_at_binding.clone(),
            };
            let captured = self.captured_sources().require(&table)?;
            let Some(to) = captured.snapshot else {
                continue;
            };
            let previous = if full {
                None
            } else {
                previous_sources
                    .iter()
                    .find(|v| v.occurrence_id.get() == relation.occurrence_id)
                    .filter(|v| {
                        v.semantic_revision.canonical_read_point()
                            != Some(ConnectorCanonicalReadPoint::Snapshot(None))
                    })
            };
            let from = previous.map(|v| &v.semantic_revision);
            if captured.receipt(from).is_some() {
                continue;
            }
            let observed_facts =
                captured
                    .observed
                    .source_read_facts()
                    .cloned()
                    .ok_or_else(|| {
                        ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            "MV initial source observation has no frozen Provider facts",
                        )
                    })?;
            let name = SchemaTableName::try_new(
                captured.table.namespace.clone(),
                captured.table.table.clone(),
            )?;
            let request = match previous {
                Some(previous) => {
                    let from_snapshot =
                        match previous.semantic_revision.canonical_read_point() {
                            Some(ConnectorCanonicalReadPoint::Snapshot(Some(value))) => value,
                            _ => return Err(ConnectorError::new(
                                ConnectorErrorKind::Unsupported,
                                "MV previous exact revision has no canonical snapshot read point",
                            )
                            .into()),
                        };
                    ConnectorReadSourcePreparationRequest::change_window(
                        name,
                        captured.observed.table.clone(),
                        observed_facts,
                        captured.object.clone(),
                        ConnectorReadChangeWindow::new(from_snapshot, to),
                        previous.semantic_revision.clone(),
                        captured.revision.clone(),
                    )
                }
                None => ConnectorReadSourcePreparationRequest::current_at_snapshot(
                    name,
                    captured.observed.table.clone(),
                    observed_facts,
                    captured.object.clone(),
                    to,
                    captured.revision.clone(),
                ),
            };
            let receipt = self
                .source_read(source, &captured.planning_pin, request, context.clone())
                .await?;
            captured.install(receipt)?;
        }
        Ok(())
    }

    pub(crate) async fn rebind_definition(
        &self,
        source: &IcebergMvCorePorts,
        projection:&novarocks_mv_application::persistence::keyed_documents::StoredKeyedMvProjection,
        refs: &[TableIdentity],
        target: &IcebergMvTarget,
        retained: Option<&MvSchemaValidationObservation>,
        context: &ConnectorRequestContext,
    ) -> Result<
        (
            novarocks_mv_application::persistence::keyed_documents::StoredKeyedMvProjection,
            String,
        ),
        PreparationError,
    > {
        use crate::mv::domain::refresh::{observation, schema_contract};
        let loaded;
        let target_observation = match retained {
            Some(v) => v,
            None => {
                loaded = self
                    .target_schema(
                        source,
                        &TableIdentity {
                            catalog: target.catalog.clone(),
                            namespace: target.namespace.clone(),
                            table: target.table.clone(),
                        },
                        context,
                    )
                    .await?;
                &loaded
            }
        };
        schema_contract::validate_projection_target(projection, target_observation)?;
        let occurrences = &projection.facts.binding().occurrences;
        if occurrences.len() != refs.len() {
            return Err(PreparationError::user(
                "MV refresh source references do not retain every D occurrence",
            ));
        }
        let mut renames = Vec::new();
        for (occurrence, table) in occurrences.iter().zip(refs) {
            observation::validate_occurrence_locator(occurrence, table)?;
            let observed = self.definition_schema(source, table, context)?;
            renames.extend(schema_contract::validate_relation_occurrence_schema(
                occurrence, &observed,
            )?);
        }
        observation::require_occurrence_rewriter(&renames)?;
        Ok((
            projection.clone(),
            projection.facts.definition().query.effective_sql.clone(),
        ))
    }
    pub(crate) async fn capture_pin(
        &self,
        source: &IcebergMvCorePorts,
        projection:&novarocks_mv_application::persistence::keyed_documents::StoredKeyedMvProjection,
        context: &ConnectorRequestContext,
    ) -> Result<crate::mv::domain::refresh::pin::RefreshSnapshotPin, PreparationError> {
        let mut occurrences = Vec::with_capacity(projection.facts.binding().occurrences.len());
        for relation in &projection.facts.binding().occurrences {
            let table = TableIdentity {
                catalog: relation.catalog_at_binding.clone(),
                namespace: relation.namespace_at_binding.clone(),
                table: relation.relation_at_binding.clone(),
            };
            let (observed, revision) = self.current_revision(source, &table, context).await?;
            occurrences.push(
                crate::mv::domain::refresh_pin_adapter::finish_pin_occurrence(
                    relation.occurrence_id,
                    &relation.object_id,
                    table,
                    observed,
                    revision,
                )?,
            );
        }
        crate::mv::domain::refresh::pin::RefreshSnapshotPin::try_from_occurrences(occurrences)
            .map_err(Into::into)
    }
}

#[cfg(test)]
mod source_snapshot_tests {
    use super::{require_source_snapshot, validate_source_snapshot};
    use crate::mv::domain::application::MvApplicationErrorKind;
    use novarocks_mv_application::persistence::identity::ObjectIdentity;
    use novarocks_mv_application::product::MvTarget;

    #[test]
    fn source_snapshot_change_invalidates_only_the_same_object_preparation() {
        let projection = crate::mv::domain::test_admission::sample_keyed_projection(
            MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(1),
        );
        let occurrence = &projection.binding().occurrences[0];
        for what in ["MV first-refresh", "MV incremental refresh"] {
            let snapshot = require_source_snapshot(Some(10), what, "ice.sales.orders")
                .expect("original planned snapshot");
            validate_source_snapshot(
                occurrence,
                &occurrence.object_id,
                snapshot,
                Some(10),
                what,
                "ice.sales.orders",
            )
            .expect("the same original source revision remains valid");
            let changed = validate_source_snapshot(
                occurrence,
                &occurrence.object_id,
                snapshot,
                Some(11),
                what,
                "ice.sales.orders",
            )
            .expect_err("a concurrent snapshot invalidates this preparation");
            assert_eq!(changed.0.kind(), MvApplicationErrorKind::BindingInvalidated);
            assert!(changed.0.compile_control_error().is_none());
            assert!(changed.0.original_failure().is_none());
            let missing = require_source_snapshot(None, what, "ice.sales.orders")
                .expect_err("a missing original pin is not a concurrent snapshot change");
            assert_eq!(missing.0.kind(), MvApplicationErrorKind::InvalidRequest);
            let replacement = ObjectIdentity::try_new(vec![9, 8, 7]).expect("replacement identity");
            for current in [Some(10), Some(11)] {
                let replaced = validate_source_snapshot(
                    occurrence,
                    &replacement,
                    snapshot,
                    current,
                    what,
                    "ice.sales.orders",
                )
                .expect_err("object replacement stays refused even when its snapshot differs");
                assert_eq!(replaced.0.kind(), MvApplicationErrorKind::InvalidRequest);
            }
        }
    }
}
