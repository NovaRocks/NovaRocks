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

use super::io_gate::{MvRefreshPreparationIo, connector_error};
use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
use crate::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::domain::refresh::target::IcebergMvTarget;
use crate::domain::refresh::target_binding::MvTargetBinding;
use crate::domain::storage_observation::{MvRefreshBaseObservation, MvSourceSchemaObservation};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorError, ConnectorErrorKind, ConnectorExactSemanticRevision,
};

/// Pure/domain failures keep their original category. Connector
/// failures retain the actual typed cause through the same preparation result.
#[derive(Clone, Debug)]
pub struct PreparationError(pub MvApplicationError);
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
        Self(connector_error(e))
    }
}
impl From<novarocks_sql::compiler::SqlCompileError> for PreparationError {
    fn from(e: novarocks_sql::compiler::SqlCompileError) -> Self {
        Self(MvApplicationError::from_compile(e))
    }
}
impl From<crate::domain::lifecycle::RefreshError> for PreparationError {
    fn from(e: crate::domain::lifecycle::RefreshError) -> Self {
        let result = MvApplicationError::new(
            match e.kind {
                crate::domain::lifecycle::RefreshErrorKind::UserError => {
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
    occurrence: &crate::persistence::codec::BindingOccurrence,
    observed_object: &crate::persistence::identity::ObjectIdentity,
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
    pub(crate) async fn target_binding_with_lease(
        &self,
        storage: &dyn MvStorageObservationPort,
        table: &TableIdentity,
        lease: ConnectorControlPlanningPin,
        context: &ConnectorRequestContext,
    ) -> Result<MvTargetBinding, ConnectorError> {
        crate::domain::refresh::target_binding::validate_target_lease(table, &lease)?;
        let metadata = self
            .metadata(
                &lease,
                context.clone(),
                &table.namespace,
                &table.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await?;
        crate::domain::refresh::target_binding::complete_target_binding(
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
            crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        ),
        PreparationError,
    > {
        use crate::persistence::keyed_documents::resolve_current_view_documents_with_history;
        use crate::storage::NamedViewStorage;
        use crate::storage::observe_public_view_storage;
        use novarocks_connector_api::connector::ConnectorViewRequest;
        use novarocks_connector_types::ConnectorViewIdentity;
        let planning = novarocks_catalog::connector::metadata_binding_typed(
            source.connector_control(),
            &target.catalog,
        )?;
        let identity = ConnectorViewIdentity {
            catalog_name: planning.binding().descriptor().catalog_name.clone(),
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
        let observation =
            observe_public_view_storage(&planning, &public, context.clone(), Some(self))
                .await
                .map_err(|error| {
                    super::io_gate::document_error(error.with_publication_diagnostic())
                })?;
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
        let scoped = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &planning,
            context.clone(),
        )?;
        let storage = planning.derive_document_storage_lease()?;
        let strict = resolve_current_view_documents_with_history(
            documents,
            catalog.clone(),
            &public,
            |snapshot| storage.project_keyed_snapshot(&original, snapshot, true, scoped.clone()),
        );
        let current = strict
            .map_err(|error| super::io_gate::document_error(error.with_publication_diagnostic()))?;
        self.protect(&current.view.table, &current.view.object_id);
        let binding = crate::domain::refresh::target_binding::complete_target_binding(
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
        id: u32,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, PreparationError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().occurrence(id)?;
        let (lease, metadata) = if captured.snapshot.is_some() {
            (captured.planning_pin.clone(), captured.metadata()?)
        } else {
            (captured.planning_pin.clone(), captured.observed.clone())
        };
        let observed = crate::domain::storage_observation::observe_source_schema(
            source.storage_observation(),
            &lease,
            &metadata,
            captured.read_context(context),
        )?;
        crate::domain::refresh::observation::validate_observed_schema_locator(
            observed.table(),
            &metadata.identity,
        )?;
        Ok(observed)
    }
    /// Definition admission uses the selected schema from this Root's initial
    /// observation. Reading uses `schema`, which projects the prepared To.
    pub(crate) fn definition_schema(
        &self,
        source: &IcebergMvCorePorts,
        id: u32,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, PreparationError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().occurrence(id)?;
        let observed = crate::domain::storage_observation::observe_source_schema(
            source.storage_observation(),
            &captured.planning_pin,
            &captured.selected,
            captured.read_context(context),
        )?;
        crate::domain::refresh::observation::validate_observed_schema_locator(
            observed.table(),
            &captured.observed.identity,
        )?;
        Ok(observed)
    }
    pub(crate) async fn current_base(
        &self,
        _source: &IcebergMvCorePorts,
        id: u32,
        context: &ConnectorRequestContext,
    ) -> Result<MvRefreshBaseObservation, ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().occurrence(id).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        Ok(captured.observation.clone())
    }
    pub(crate) async fn current_revision(
        &self,
        _source: &IcebergMvCorePorts,
        id: u32,
        context: &ConnectorRequestContext,
    ) -> Result<(MvRefreshBaseObservation, ConnectorExactSemanticRevision), ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().occurrence(id).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        Ok((captured.observation.clone(), captured.revision.clone()))
    }
    pub(crate) async fn snapshot_from_revision(
        &self,
        _controls: &dyn ConnectorControlResolver,
        id: u32,
        revision: &ConnectorExactSemanticRevision,
        context: &ConnectorRequestContext,
    ) -> Result<i64, ConnectorError> {
        context.original_operation_control().check_active()?;
        let captured = self.captured_sources().occurrence(id).map_err(|error| {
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
    pub(crate) async fn install_analyzed_refresh_sources(
        &self,
        source: &IcebergMvCorePorts,
        sql: &novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts,
        bindings: &crate::bindings::QueryTableBindingStore,
        observed: &crate::domain::persistence::source_bindings::MvObservedBinding,
        context: &ConnectorRequestContext,
    ) -> Result<(), PreparationError> {
        let inventory = self.captured_sources();
        use super::captured_sources::{CapturedRefreshSource, RefreshSourceSchema};
        for relation in sql.relation_occurrences() {
            let binding = bindings.binding(relation.binding())?;
            let metadata = binding
                .source_metadata
                .as_ref()
                .ok_or("MV analyzed source has no retained metadata")?;
            let table = TableIdentity {
                catalog: metadata.identity.catalog_name.as_str().to_owned(),
                namespace: metadata.identity.namespace.to_string(),
                table: metadata.identity.table.to_string(),
            };
            let exact = observed
                .revisions
                .get(&relation.occurrence_id().get())
                .ok_or("MV analyzed occurrence has no exact data revision")?;
            let lease = binding.admission.exact_planning_pin()?;
            let reader = bindings.subject_for_binding(relation.binding())?;
            let context = &novarocks_query::preparation::bindings::for_subject(context, &reader);
            let held = crate::domain::persistence::mapping::source_observation(
                bindings, metadata, context,
            )
            .await
            .map_err(MvApplicationError::from_compile)?;
            let schema = if relation.choice().selection_key().is_none() {
                RefreshSourceSchema::Current
            } else {
                RefreshSourceSchema::Selected
            };
            let original = held.original().clone();
            let base = crate::domain::refresh_io::observe_loaded_refresh_base(
                source.storage_observation(),
                &lease,
                &original,
                &table,
                context,
            )?;
            let Some(ConnectorCanonicalReadPoint::Snapshot(snapshot)) =
                exact.canonical_read_point()
            else {
                return Err("MV analyzed occurrence has no snapshot read point".into());
            };
            if exact.object_identity().value() != base.object_id().as_bytes()
                || (schema == RefreshSourceSchema::Current
                    && snapshot != base.current_snapshot_id())
            {
                return Err(
                    "MV source planning and data observations identify different objects".into(),
                );
            }
            let facts = MvRefreshBaseObservation::try_new(
                original.identity.clone(),
                base.object_id().clone(),
                snapshot,
                context,
            )?;
            let mut captured = CapturedRefreshSource::new(
                schema,
                table,
                lease,
                original,
                facts,
                snapshot,
                exact.clone(),
            );
            captured.reader = reader;
            captured.held = Some(held);
            captured.choice = relation.choice().clone();
            captured.selected = metadata.clone();
            inventory.install_occurrence(relation.occurrence_id().get(), captured)?;
        }
        inventory
            .definition_inputs
            .set(
                sql.relation_occurrences()
                    .iter()
                    .map(|relation| (relation.binding(), relation.occurrence_id().get()))
                    .collect(),
            )
            .map_err(|_| "MV definition inputs were installed twice")?;
        inventory.set_direct_output_sources(observed.direct_output_sources.clone())?;
        inventory.set_analyzed_fields(observed)?;
        Ok(())
    }

    /// Pin each object once before source schema or query analysis can observe it.
    /// Only completed facts enter the stock; physical CPU/IO custody stays in this gate.
    pub(crate) async fn capture_refresh_sources(
        &self,
        source: &IcebergMvCorePorts,
        binding: &crate::persistence::codec::BindingDocument,
        baseline: &crate::domain::refresh::planning::RefreshStateBaseline,
        full: bool,
        context: &ConnectorRequestContext,
    ) -> Result<(), PreparationError> {
        use crate::domain::refresh::planning::RefreshStateBaseline;
        use novarocks_connector_api::connector::read_stack::{
            ConnectorReadSourcePreparationRequest, SchemaTableName,
        };
        use novarocks_connector_types::ConnectorReadChangeWindow;
        let RefreshStateBaseline::SnapshotBacked {
            previous_sources, ..
        } = baseline;
        for relation in &binding.occurrences {
            context.original_operation_control().check_active()?;
            let captured = self.captured_sources().occurrence(relation.occurrence_id)?;
            let context = captured.read_context(context);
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
            if let Some(from) = from
                && from != &captured.revision
            {
                let pin = &captured.planning_pin;
                let local = novarocks_query::preparation::request::context_for_planning_pin_typed(
                    pin,
                    context.clone(),
                )?;
                let connector = pin.binding().metadata();
                let evidence = connector.mv_selected_source_window_evidence(
                    captured.read_observation(),
                    from,
                    &captured.revision,
                    captured.connector_choice(),
                    &local,
                )?;
                if evidence.missing_body
                    && !connector
                        .observed_read_references(captured.read_observation(), &local)?
                        .1
                {
                    captured.complete_history(self).await?;
                }
            }
            let observed_facts = captured
                .read_observation()
                .source_read_facts()
                .cloned()
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "MV initial source observation has no frozen Connector facts",
                    )
                })?;
            let name = SchemaTableName::try_new(
                captured.table.namespace.clone(),
                captured.table.table.clone(),
            )?;
            let current = matches!(
                captured.choice,
                novarocks_sql::planning::catalog::SqlMvReadChoice::Current
            );
            let window = if current {
                ConnectorReadSourcePreparationRequest::current_change_window
            } else {
                ConnectorReadSourcePreparationRequest::change_window
            };
            let snapshot = if current {
                ConnectorReadSourcePreparationRequest::current_at_snapshot
            } else {
                ConnectorReadSourcePreparationRequest::snapshot
            };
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
                    let request = window(
                        name,
                        captured.read_observation().table.clone(),
                        observed_facts,
                        captured.object.clone(),
                        ConnectorReadChangeWindow::new(from_snapshot, to),
                        previous.semantic_revision.clone(),
                        captured.revision.clone(),
                    );
                    let inventory = self.captured_sources();
                    if inventory.append_scan() {
                        let policies = inventory.policies();
                        request.with_append_scan(
                            policies.is_some(),
                            policies.is_some_and(|p| p.physical_columns),
                        )?
                    } else {
                        request
                    }
                }
                None => snapshot(
                    name,
                    captured.read_observation().table.clone(),
                    observed_facts,
                    captured.object.clone(),
                    to,
                    captured.revision.clone(),
                ),
            };
            let receipt = self
                .source_read(source, &captured.planning_pin, request, context)
                .await?;
            captured.install(receipt)?;
        }
        Ok(())
    }

    pub(crate) fn validate_definition_occurrences(
        &self,
        source: &IcebergMvCorePorts,
        binding: &crate::persistence::codec::BindingDocument,
        refs: &[TableIdentity],
        context: &ConnectorRequestContext,
    ) -> Result<(), PreparationError> {
        use crate::domain::refresh::{observation, schema_contract};
        let occurrences = &binding.occurrences;
        if occurrences.len() != refs.len() {
            return Err(PreparationError::user(
                "MV refresh source references do not retain every D occurrence",
            ));
        }
        let mut renames = Vec::new();
        for (occurrence, table) in occurrences.iter().zip(refs) {
            observation::validate_occurrence_locator(occurrence, table)?;
            let observed = self.definition_schema(source, occurrence.occurrence_id, context)?;
            renames.extend(schema_contract::validate_relation_occurrence_schema(
                occurrence, &observed,
            )?);
        }
        observation::require_occurrence_rewriter(&renames)?;
        Ok(())
    }
    pub(crate) async fn capture_pin(
        &self,
        source: &IcebergMvCorePorts,
        projection: &crate::persistence::keyed_documents::MvKeyedDocumentProjection,
        context: &ConnectorRequestContext,
    ) -> Result<crate::domain::refresh::pin::RefreshSnapshotPin, PreparationError> {
        let mut occurrences = Vec::with_capacity(projection.binding().occurrences.len());
        for relation in &projection.binding().occurrences {
            let table = TableIdentity {
                catalog: relation.catalog_at_binding.clone(),
                namespace: relation.namespace_at_binding.clone(),
                table: relation.relation_at_binding.clone(),
            };
            let (observed, revision) = self
                .current_revision(source, relation.occurrence_id, context)
                .await?;
            occurrences.push(crate::domain::refresh_pin_adapter::finish_pin_occurrence(
                relation.occurrence_id,
                &relation.object_id,
                table,
                observed,
                revision,
            )?);
        }
        crate::domain::refresh::pin::RefreshSnapshotPin::try_from_occurrences(occurrences)
            .map_err(Into::into)
    }
}

#[cfg(test)]
mod source_snapshot_tests {
    use super::{require_source_snapshot, validate_source_snapshot};
    use crate::domain::application::MvApplicationErrorKind;
    use crate::persistence::identity::ObjectIdentity;
    use crate::product::MvTarget;

    #[test]
    fn source_snapshot_change_invalidates_only_the_same_object_preparation() {
        let projection = crate::domain::test_admission::sample_keyed_projection(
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
