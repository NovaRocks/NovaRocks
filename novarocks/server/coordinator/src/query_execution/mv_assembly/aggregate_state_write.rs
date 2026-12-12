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

//! Admission and compact publication payload for the original state-table write.

use super::iceberg_activation::{
    begin_pending_document_write_async_in, incremental_publication_write_input,
    publication_write_base,
};
use super::{
    refresh_artifact::{
        MvFirstRefreshWritePreparer, MvFirstRefreshWriteRequest, MvIncrementalWriteRequest,
    },
    refresh_handoff::{
        AggregateDeltaKind, AggregateStateDeltaSource, PreparedAggregateDeltaWrite,
        PreparedMvRefreshWrite,
    },
    refresh_preparation::{
        async_facts::PreparationError,
        captured_sources::{CapturedRefreshSource, CapturedRefreshSources},
        io_gate::MvRefreshPreparationIo,
    },
};
use crate::mv::domain::{
    iceberg_refresh::{IcebergMvCorePorts, async_preparation::PlannedPrivateAggregateRefresh},
    refresh::{
        planning::{RefreshPlanContract, RefreshStateBaseline},
        target_binding::MvTargetBinding,
    },
};
use crate::query_execution::write_session::{ConnectorWriteSession, WriteBeginReceiving};
use novarocks_connector_api::connector::write_stack::{
    ConnectorManagedPublicationShape, ConnectorWriteBeginRequest, ConnectorWriteSessionFlavor,
};
use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorDocumentPublicationDeclaration,
    ConnectorManagedPublicationEmptyInputDisposition, ConnectorManagedPublicationTechnique,
    ConnectorRequestContext, ConnectorWriteAdmissionPurpose, ConnectorWriteInputRequest,
    ConnectorWriteIntent, ConnectorWriteTargetRef, DocumentIdentity, KeyedPublication,
    KeyedPublicationIntent,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, ConnectorTableObjectId,
    ConnectorWriteFieldRequest, LakePublicationId,
};
use novarocks_mv::{
    aggregate_refresh::AggregateStateWrite,
    persistence::aggregate_state::{
        AggregateStateRecord, AggregateStateUpdate, build_aggregate_state_publication,
    },
    product::{MvIncrementalWriteMode, MvRefreshAttemptIdentity},
    publication::{
        MvRefreshPublicationBase, MvRefreshPublicationIntent, MvRefreshPublicationTechnique,
    },
};
use novarocks_sql::planning::mv::first_refresh::{SqlMvFirstRefreshArtifact, SqlMvSnapshotPin};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) async fn capture_private_aggregate_state_input(
    io: &MvRefreshPreparationIo,
    source: &IcebergMvCorePorts,
    plan: &PlannedPrivateAggregateRefresh,
    from: Option<i64>,
    to: i64,
    context: &ConnectorRequestContext,
) -> Result<Arc<CapturedRefreshSources>, PreparationError> {
    use novarocks_catalog_types::naming::TableIdentity;
    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadSourcePreparationRequest, SchemaTableName,
    };
    use novarocks_connector_types::ConnectorReadChangeWindow;
    use novarocks_connector_types::ConnectorReadSelector;

    let state = plan
        .state_target
        .as_ref()
        .ok_or("Aggregate state read has no exact T identity")?;
    let planning = state.planning_pin();
    let identity = state.identity();
    let table = TableIdentity::new(
        identity.instance_id.as_str(),
        &identity.namespace,
        &identity.table,
    );
    // The retained T handle already covers a cold continuation or a prefix.
    // A just-published snapshot needs a fresh observation of the same object.
    let metadata = if state.current_snapshot_id() == Some(to) {
        state.metadata().clone()
    } else {
        io.source_table_metadata(planning, context.clone(), &table.namespace, &table.table)
            .await?
    };
    let observed = crate::mv::domain::refresh_io::observe_loaded_refresh_base(
        source.storage_observation(),
        planning,
        &metadata,
        &table,
        context,
    )?;
    let object = &plan.state_observation()?.current.object_id;
    if observed.object_id() != object || metadata.identity != *identity {
        return Err(PreparationError::from(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Aggregate state input names a different storage object",
        )));
    }
    let provider = planning.binding().metadata();
    let revision =
        provider.exact_semantic_revision(&metadata.table, ConnectorReadSelector::SnapshotId(to))?;
    let name = SchemaTableName::try_new(table.namespace.clone(), table.table.clone())?;
    let original_facts = metadata
        .source_read_facts()
        .cloned()
        .ok_or("Aggregate state input lost its original Provider facts")?;
    let request = match from {
        Some(from) => ConnectorReadSourcePreparationRequest::change_window(
            name,
            metadata.table.clone(),
            original_facts,
            object.clone(),
            ConnectorReadChangeWindow::new(from, to),
            provider.exact_semantic_revision(
                &metadata.table,
                ConnectorReadSelector::SnapshotId(from),
            )?,
            revision.clone(),
        ),
        None => ConnectorReadSourcePreparationRequest::snapshot(
            name,
            metadata.table.clone(),
            original_facts,
            object.clone(),
            to,
            revision.clone(),
        ),
    };
    let receipt = io
        .source_read(source, planning, request, context.clone())
        .await?;
    let sources = Arc::new(CapturedRefreshSources::default());
    let captured = sources.install(CapturedRefreshSource::new(
        table,
        planning.clone(),
        metadata,
        observed,
        Some(to),
        revision,
    ))?;
    captured.install(receipt)?;
    Ok(sources)
}

pub struct PreparedPrivateAggregateRefresh {
    pub(crate) plan: PlannedPrivateAggregateRefresh,
    pub(crate) result_contract: RefreshPlanContract,
    pub(crate) source_objects:
        BTreeMap<novarocks_sql::compiler::SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
    pub(crate) result_binding: novarocks_connector_types::ConnectorProviderBindingKey,
    pub(super) repartition:
        Option<super::refresh_preparation::PreparedManagedRepartitionTransition>,
}

pub(crate) struct ReplacementStateBinding {
    pub(crate) created: super::create_publication::CreatedAggregateState,
    pub(crate) target: MvTargetBinding,
    pub(crate) observation: novarocks_connector_api::connector::ConnectorAggregateStateObservation,
}

pub(crate) async fn observe_replacement_state(
    prepared: &PreparedPrivateAggregateRefresh,
    created: super::create_publication::CreatedAggregateState,
    source: &IcebergMvCorePorts,
    io: &MvRefreshPreparationIo,
    context: &ConnectorRequestContext,
) -> Result<ReplacementStateBinding, crate::mv::domain::application::MvApplicationError> {
    use super::refresh_preparation::io_gate::{contract_error, document_error, provider_error};
    use novarocks_mv::persistence::documents::MvDocumentError;
    let result = &prepared.plan.result_target;
    let planning = result.planning_pin();
    let documents = planning
        .derive_document_storage_lease()
        .map_err(provider_error)?;
    let identity = created.binding.state_table(result.identity());
    let object = ConnectorTableObjectId::try_new(created.binding.table_uuid.to_string().into())
        .map_err(provider_error)?;
    let observation = io
        .observe_aggregate_state(
            &documents,
            crate::mv::domain::staged_create::keyed_request(
                &documents,
                identity.clone(),
                object,
                context.clone(),
            ),
            prepared
                .plan
                .result
                .facts
                .source_revision()
                .target_object_id
                .clone(),
            None,
        )
        .await
        .map_err(|error| document_error(MvDocumentError::KeyedStorage(error)))?;
    if observation.head != novarocks_connector_api::connector::ConnectorAggregateStateHead::Empty {
        return Err(contract_error(
            "Replacement aggregate state was not observed empty",
        ));
    }
    let target = io
        .target_binding_with_lease(
            source.storage_observation(),
            &novarocks_catalog_types::naming::TableIdentity::new(
                identity.instance_id.as_str(),
                &identity.namespace,
                &identity.table,
            ),
            planning.clone(),
            context,
        )
        .await
        .map_err(provider_error)?;
    let view = documents
        .project_keyed_documents_from_observed(target.metadata(), context.clone())
        .map_err(|error| document_error(MvDocumentError::KeyedStorage(error)))?;
    if view.object_id != observation.current.object_id
        || view.metadata_version != observation.current.metadata_version
    {
        return Err(contract_error(
            "Replacement aggregate state changed during exact observation",
        ));
    }
    Ok(ReplacementStateBinding {
        created,
        target,
        observation,
    })
}

impl PreparedPrivateAggregateRefresh {
    pub(crate) fn install_replacement(
        &mut self,
        replacement: ReplacementStateBinding,
    ) -> Result<(), String> {
        use novarocks_mv::persistence::keyed_documents::build_view_keyed_versions;
        if self.plan.observation.is_some()
            || self.plan.write != AggregateStateWrite::ExplicitRebuild
        {
            return Err(
                "Replacement aggregate state does not belong to the original explicit rebuild"
                    .into(),
            );
        }
        let candidate = &mut self.plan.candidate;
        let mut binding = candidate.observed.document.clone();
        binding.aggregate_state = Some(replacement.created.binding.clone());
        candidate.versions = build_view_keyed_versions(
            &candidate.interpretation,
            binding.clone(),
            self.plan.result.facts.mapping().clone(),
            Some(replacement.created.layout),
        )
        .map_err(|error| error.to_string())?;
        candidate.observed.document = binding;
        self.plan.binding = replacement.created.binding;
        self.plan.state_target = Some(replacement.target);
        self.plan.observation = Some(replacement.observation);
        Ok(())
    }
}

pub(crate) struct PreparedAggregateStateWrite {
    target: MvTargetBinding,
    object: ConnectorTableObjectId,
    storage: ConnectorTableObjectId,
    publication_id: LakePublicationId,
    technique: ConnectorManagedPublicationTechnique,
    old_root: Option<DocumentIdentity>,
    documents: KeyedPublication,
}

impl PreparedAggregateStateWrite {
    pub(crate) fn try_new(
        private: &PlannedPrivateAggregateRefresh,
        publication_id: LakePublicationId,
    ) -> Result<Self, ConnectorError> {
        let target = private
            .state_target
            .as_ref()
            .ok_or_else(|| invalid("aggregate state write has no exact target"))?;
        let technique = match private.write {
            AggregateStateWrite::None => {
                return Err(invalid("aggregate state did not require a write"));
            }
            AggregateStateWrite::Incremental => ConnectorManagedPublicationTechnique::Incremental,
            AggregateStateWrite::Complete | AggregateStateWrite::ExplicitRebuild => {
                ConnectorManagedPublicationTechnique::Full
            }
        };
        let observed = private.state_observation()?;
        let object = observed.current.object_id.clone();
        if target.current_snapshot_id() != private.baseline.head
            || target.identity() != &observed.current.table
        {
            return Err(invalid("aggregate state write does not use observed main"));
        }
        let versions = &private.candidate.versions;
        let layout = versions
            .aggregate_layout
            .as_ref()
            .ok_or_else(|| invalid("aggregate state write has no bound layout version"))?;
        let incremental = technique == ConnectorManagedPublicationTechnique::Incremental;
        let record = AggregateStateRecord {
            view_version_id: Some(
                private
                    .result_target
                    .require_public_view()
                    .map_err(|error| invalid(error.to_string()))?
                    .version
                    .version_id,
            ),
            generation:
                novarocks_mv::persistence::aggregate_state::AggregateStateGeneration::from_binding(
                    &versions.binding_document,
                ),
            operation: ConnectorMutationOperationId::from_bytes(publication_id.to_bytes()),
            update: if incremental {
                AggregateStateUpdate::Incremental
            } else {
                AggregateStateUpdate::Complete
            },
            binding: versions.binding.identity(),
            layout: private.binding.layout,
            from: private.baseline.from.clone().filter(|_| incremental),
            to: private.inputs.inputs().to_vec(),
        };
        record
            .validate_against_binding(versions.binding.identity(), &versions.binding_document)
            .map_err(|error| invalid(error.to_string()))?;
        let documents = build_aggregate_state_publication(&record, layout)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            target: target.clone(),
            object,
            storage: private
                .result
                .facts
                .source_revision()
                .target_object_id
                .clone(),
            publication_id,
            technique,
            old_root: observed
                .current
                .roots
                .get(AGGREGATE_STATE_DOCUMENT_OWNER)
                .filter(|root| !root.dangling)
                .map(|root| root.identity),
            documents,
        })
    }

    pub(crate) fn prepare(
        &self,
        prepared: &PreparedPrivateAggregateRefresh,
        attempt: &MvRefreshAttemptIdentity,
        session: &ConnectorWriteSession,
        sources: Arc<CapturedRefreshSources>,
    ) -> Result<PreparedMvRefreshWrite, ConnectorError> {
        let plan = &prepared.plan;
        let incremental = self.technique == ConnectorManagedPublicationTechnique::Incremental;
        let declaration = session.pending_publication_declaration()?;
        let state = self.target.identity();
        let definition = plan.result.facts.definition();
        let resolution = &definition.query.resolution;
        let basis = &RefreshPlanContract {
            state_baseline: plan.source_baseline.clone(),
            ..prepared.result_contract.clone()
        };
        let RefreshStateBaseline::SnapshotBacked {
            definition_fingerprint,
            ..
        } = &basis.state_baseline;
        let intent = MvRefreshPublicationIntent::try_new(
            self.publication_id,
            self.object.clone(),
            plan.baseline.head,
            declaration.admission().clone(),
            if incremental {
                MvRefreshPublicationTechnique::Incremental
            } else {
                MvRefreshPublicationTechnique::Full
            },
            aggregate_publication_bases(basis, &prepared.source_objects).map_err(invalid)?,
            definition_fingerprint.clone(),
            state.instance_id.as_str().to_owned(),
            state.namespace.to_string(),
            state.table.to_string(),
        )
        .map_err(invalid)?;
        let layout = plan
            .candidate
            .aggregate_sql_layout
            .as_ref()
            .ok_or_else(|| invalid("Aggregate state SQL layout is absent"))?;
        let pin = SqlMvSnapshotPin::default().with_captured_sources();
        let artifact =
            novarocks_sql::planning::mv::first_refresh::prepare_private_aggregate_state_build(
                plan.candidate.canonical_query(),
                &pin,
                layout,
                Some(&resolution.default_catalog),
                &resolution.default_namespace,
            )
            .map_err(invalid)?;
        if incremental {
            let source = if let Some(repair) = &plan.scoped_repair {
                AggregateStateDeltaSource::ScopedRepair {
                    window: repair.source_window.window_for(
                        basis,
                        &sources,
                        self.target.current_snapshot_id(),
                    )?,
                    sliced_to: repair.sliced_to.clone(),
                    kind: repair.kind,
                    facts: repair
                        .source_window
                        .difference_facts()
                        .ok_or_else(|| {
                            invalid("Scoped aggregate repair lost its original provider window")
                        })?
                        .clone(),
                }
            } else if let Some(append) = &plan.append_only {
                let window = append.source_window.window_for(
                    basis,
                    &sources,
                    self.target.current_snapshot_id(),
                )?;
                let facts = append.source_window.append_only_facts().ok_or_else(|| {
                    invalid("Append-only aggregate lost its original provider witness")
                })?;
                AggregateStateDeltaSource::AppendOnly {
                    window,
                    facts: facts.clone(),
                    kind: append.kind,
                }
            } else if let Some(partition) = plan.partition_replace.clone() {
                AggregateStateDeltaSource::Partition(partition)
            } else if let Some(windows) = plan.join_distinct_repair.clone() {
                AggregateStateDeltaSource::JoinDistinctRepair(windows)
            } else if let Some(windows) = plan.union_windows.clone() {
                AggregateStateDeltaSource::Union(windows)
            } else if let Some(windows) = plan.fan_in_windows.clone() {
                AggregateStateDeltaSource::FanIn(windows)
            } else if let Some(windows) = plan.join_windows.clone() {
                AggregateStateDeltaSource::Join(windows)
            } else {
                let [base] = basis.base_refs.as_slice() else {
                    return Err(invalid(
                        "Incremental aggregate state plan requires its exact source window",
                    ));
                };
                let RefreshStateBaseline::SnapshotBacked {
                    previous_sources, ..
                } = &basis.state_baseline;
                let prior = previous_sources
                    .iter()
                    .find(|source| source.occurrence_id == base.occurrence_id)
                    .ok_or_else(|| {
                        invalid("Incremental aggregate state has no source predecessor")
                    })?;
                let Some(novarocks_connector_types::ConnectorCanonicalReadPoint::Snapshot(Some(
                    from,
                ))) = prior.semantic_revision.canonical_read_point()
                else {
                    return Err(invalid(
                        "Incremental aggregate source predecessor is not a snapshot",
                    ));
                };
                let to = basis
                    .snapshot_pins
                    .get(&base.occurrence_id)
                    .copied()
                    .flatten()
                    .ok_or_else(|| invalid("Incremental aggregate state has no source endpoint"))?;
                AggregateStateDeltaSource::Window {
                    table: base.table.clone(),
                    from,
                    to,
                }
            };
            return prepare_aggregate_delta_write(
                &self.target,
                attempt,
                intent,
                artifact,
                sources,
                AggregateDeltaKind::State {
                    layout: layout.clone(),
                    source,
                },
                &resolution.default_namespace,
            )
            .map_err(invalid);
        }
        prepare_aggregate_full_write(
            &self.target,
            attempt,
            intent,
            artifact,
            sources,
            &resolution.default_catalog,
            &resolution.default_namespace,
            declaration
                .aggregate_state_layout()
                .map(|(layout, _)| layout.write_fields().clone()),
        )
        .map_err(invalid)
    }

    pub(crate) async fn begin(
        &self,
        plan: &PlannedPrivateAggregateRefresh,
        host: &novarocks_catalog::ConnectorControlHost,
        context: ConnectorRequestContext,
        receiving: &WriteBeginReceiving,
    ) -> Result<Arc<ConnectorWriteSession>, ConnectorError> {
        let planning = self.target.planning_pin();
        let exact = planning.derive_write_lease()?;
        let fields = self.target.write_input_fields().map_err(invalid)?;
        let (intent, mut input, shape, empty) = match self.technique {
            ConnectorManagedPublicationTechnique::Full => (
                ConnectorWriteIntent::Append,
                ConnectorWriteInputRequest::Data {
                    fields: fields.to_vec(),
                },
                ConnectorManagedPublicationShape::Data,
                ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
            ),
            ConnectorManagedPublicationTechnique::Incremental => {
                let (intent, input, shape) =
                    incremental_publication_write_input(MvIncrementalWriteMode::RowDelta, &fields)
                        .map_err(invalid)?;
                (
                    intent,
                    input,
                    shape,
                    ConnectorManagedPublicationEmptyInputDisposition::AbortWithoutExternalCommit,
                )
            }
            ConnectorManagedPublicationTechnique::MetadataOnly => {
                unreachable!("T write cannot be metadata-only")
            }
        };
        let base = publication_write_base(
            &exact,
            self.target.handle(),
            "main",
            intent,
            input.clone(),
            context.clone(),
        )?;
        let documents = planning.derive_document_storage_lease()?;
        let target = self.target.identity();
        let admission =
            documents.admit_management(ConnectorDocumentManagementAdmissionRequest::try_new(
                documents.owner().clone(),
                documents.catalog_handle().clone(),
                ConnectorMutationOperationId::from_bytes(self.publication_id.to_bytes()),
                target.clone(),
                Some(self.object.clone()),
                ConnectorDocumentManagementOperation::Publication,
                context.clone(),
            )?)?;
        let mut declaration = ConnectorDocumentPublicationDeclaration::try_new(
            self.publication_id,
            admission,
            self.object.clone(),
            base.clone(),
            self.technique,
            empty,
            None,
            None,
        )?
        .for_aggregate_state(self.storage.clone(), self.target.current_snapshot_id())?;
        if let Some(root) = self.old_root {
            declaration =
                declaration.with_expected_root(AGGREGATE_STATE_DOCUMENT_OWNER.into(), root)?;
        }
        if plan.replace_state_layout {
            let sql_layout = plan
                .candidate
                .aggregate_sql_layout
                .as_ref()
                .ok_or_else(|| invalid("Aggregate state SQL layout is absent"))?;
            let (preview, version) = crate::mv::domain::staged_create::create_original::private_aggregate_create::prepare_replacement_layout_for_publication(
                &documents, &declaration, &self.target, sql_layout, &context,
            ).map_err(|error| invalid(error.to_string()))?;
            let expected = plan
                .candidate
                .versions
                .aggregate_layout
                .as_ref()
                .ok_or_else(|| invalid("Aggregate state layout has no result-root binding"))?;
            if version.identity() != expected.identity() {
                return Err(invalid(
                    "Aggregate state layout changed from the result-root binding",
                ));
            }
            input = ConnectorWriteInputRequest::Data {
                fields: preview.write_fields().to_vec(),
            };
            declaration = declaration.with_aggregate_state_layout(preview, version.identity())?;
        }
        let request = ConnectorWriteBeginRequest {
            catalog_session: Default::default(),
            table: format!("{}.{}", target.namespace, target.table).into(),
            target_ref: ConnectorWriteTargetRef::main(),
            intent,
            purpose: ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
            input,
            base: Some(base),
            flavor: ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
                declaration: Box::new(declaration),
                shape,
            },
            context,
        };
        begin_pending_document_write_async_in(request, &exact, planning, host, receiving).await
    }

    pub(crate) fn bind_publication(
        &self,
        session: &ConnectorWriteSession,
    ) -> Result<(), ConnectorError> {
        let declaration = session.pending_publication_declaration()?;
        if declaration.publication_id() != self.publication_id
            || declaration.aggregate_state_storage() != Some(&self.storage)
        {
            return Err(invalid(
                "aggregate state publication differs from the original session",
            ));
        }
        session.bind_keyed_document_publication(KeyedPublicationIntent {
            declaration,
            documents: self.documents.clone(),
            refresh_state: None,
            full_refresh_markers: None,
            partition_replace: None,
            partition_removal: None,
        })
    }
}

pub(crate) fn aggregate_publication_bases(
    contract: &RefreshPlanContract,
    objects: &BTreeMap<novarocks_sql::compiler::SqlMvRelationOccurrenceId, ConnectorTableObjectId>,
) -> Result<Vec<MvRefreshPublicationBase>, String> {
    use novarocks_connector_types::ConnectorCanonicalReadPoint;

    let RefreshStateBaseline::SnapshotBacked {
        previous_sources, ..
    } = &contract.state_baseline;
    contract
        .base_refs
        .iter()
        .map(|base| {
            let object_id = objects
                .get(&base.occurrence_id)
                .cloned()
                .ok_or("Aggregate publication lost the exact source object")?;
            let to = *contract
                .snapshot_pins
                .get(&base.occurrence_id)
                .ok_or("Aggregate publication lost the exact source endpoint")?;
            let previous = previous_sources
                .iter()
                .find(|source| source.occurrence_id == base.occurrence_id);
            let from = match previous.map(|source| source.semantic_revision.canonical_read_point())
            {
                Some(Some(ConnectorCanonicalReadPoint::Snapshot(from))) => from,
                None => None,
                _ => {
                    return Err(
                        "Aggregate publication predecessor is not a snapshot read point".to_owned(),
                    );
                }
            };
            MvRefreshPublicationBase::try_new(
                base.occurrence_id.get(),
                base.table.fqn(),
                object_id,
                from,
                to,
            )
        })
        .collect()
}

pub(crate) fn prepare_aggregate_full_write(
    target: &MvTargetBinding,
    attempt: &MvRefreshAttemptIdentity,
    intent: MvRefreshPublicationIntent,
    artifact: SqlMvFirstRefreshArtifact,
    sources: Arc<CapturedRefreshSources>,
    current_catalog: &str,
    current_database: &str,
    prospective_fields: Option<Arc<[ConnectorWriteFieldRequest]>>,
) -> Result<PreparedMvRefreshWrite, String> {
    let table = target.identity();
    let binding = target.planning_pin().binding();
    let request = MvFirstRefreshWriteRequest::try_new(
        table.instance_id.as_str().to_owned(),
        table.namespace.to_string(),
        table.table.to_string(),
        attempt.staging_branch(),
        Some(current_catalog.to_owned()),
        current_database.to_owned(),
        target.current_snapshot_id(),
        target.handle().clone(),
        match prospective_fields {
            Some(fields) => fields,
            None => target.write_input_fields()?,
        },
        novarocks_connector_types::ConnectorProviderBindingKey {
            instance_id: binding.descriptor().instance_id.clone(),
            incarnation: binding.incarnation(),
        },
        attempt.write_operation_id(),
    )?;
    let write = MvFirstRefreshWritePreparer::prepare_full_overwrite(request, artifact, intent)?;
    Ok(PreparedMvRefreshWrite::first_refresh(write, sources))
}

pub(crate) fn prepare_aggregate_delta_write(
    target: &MvTargetBinding,
    attempt: &MvRefreshAttemptIdentity,
    intent: MvRefreshPublicationIntent,
    source: SqlMvFirstRefreshArtifact,
    sources: Arc<CapturedRefreshSources>,
    kind: AggregateDeltaKind,
    current_database: &str,
) -> Result<PreparedMvRefreshWrite, String> {
    let table = target.identity();
    let binding = target.planning_pin().binding();
    let request = MvIncrementalWriteRequest::try_new(
        table.instance_id.as_str().to_owned(),
        table.namespace.to_string(),
        table.table.to_string(),
        attempt.staging_branch(),
        current_database.to_owned(),
        target.current_snapshot_id(),
        novarocks_connector_types::ConnectorProviderBindingKey {
            instance_id: binding.descriptor().instance_id.clone(),
            incarnation: binding.incarnation(),
        },
        attempt.write_operation_id(),
        target.handle().clone(),
    )?;
    Ok(PreparedMvRefreshWrite::aggregate_delta(
        PreparedAggregateDeltaWrite {
            request,
            intent,
            source,
            kind,
        },
        sources,
    ))
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
