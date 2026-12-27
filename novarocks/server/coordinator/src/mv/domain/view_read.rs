// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::{collections::BTreeMap, sync::Arc};

use tokio::sync::OnceCell;

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMvSourceState, ConnectorMvSourceWindow,
    ConnectorRequestContext, ConnectorTableMetadata, KeyedDocumentView, MvStorageObservationPort,
};
use novarocks_connector_types::MvStorageColumnRequest;
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorError, ConnectorExactSemanticRevision,
    ConnectorReadSelector, ConnectorTableObjectId,
};
use novarocks_mv::freshness::{
    DependencyChanges, MV_GRACE_PERIOD_PROPERTY, MV_WHEN_STALE_PROPERTY, MvIneligibleReason,
    MvReadFreshness, MvRefreshPolicy, MvStaleReason,
};
use novarocks_mv::persistence::{
    codec::{BindingDependency, ReadSelection},
    documents::MvDocumentError,
    exact_revision::{restore_exact_query_revision, restore_persisted_object},
    identity::DocumentRevision,
    keyed_documents::{
        MvKeyedObservedCurrentDocuments, MvPublicViewObservation,
        resolve_current_view_documents_with_history, resolve_view_documents_at_snapshot,
    },
};
use novarocks_sql::binding::SqlTableBindingId;
use novarocks_sql::compiler::SqlCompileError;
use novarocks_sql::planning::{catalog::ResolvedAnalyzerTable, mv::SqlMvCreatePersistenceFacts};

use crate::catalog_application::query_bindings::{QueryFrozenReadInput, QueryTableBindingStore};
use crate::catalog_application::query_catalog::{
    CatalogResolutionError,
    relation::{ConnectorQueryViewMaterialization, NamedViewStorage, observe_public_view_storage},
};
use crate::mv::domain::application::MvApplicationError;
use crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo;

use super::persistence::mapping::{compare_source_mappings, complete_observation};
use super::persistence::source_bindings::{
    MvNestedViewObservation, MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
};
use super::rewrite_prep::{bind_publication_snapshot, is_statement_control_failure};

/// One physical child read recorded by a parent's publication.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct MvHistoricalRead {
    pub(crate) identity: novarocks_catalog_types::naming::TableIdentity,
    pub(crate) view_uuid: [u8; 16],
    pub(crate) view_version_id: i32,
    pub(crate) storage_object: ConnectorTableObjectId,
    pub(crate) scan_snapshot: i64,
}

#[derive(Clone)]
pub(crate) struct MvObservedStorageForRead {
    original: ConnectorTableMetadata,
    documents: KeyedDocumentView,
    complete_original: Arc<OnceCell<Result<ConnectorTableMetadata, SqlCompileError>>>,
}

#[derive(Clone)]
pub(crate) struct MvStorageReadCandidate {
    pub(crate) current: MvKeyedObservedCurrentDocuments,
    pub(crate) original: ConnectorTableMetadata,
    pub(crate) view: ConnectorQueryViewMaterialization,
}

pub(crate) struct MvReadSource {
    pub(crate) binding: novarocks_sql::binding::SqlTableBindingId,
    pub(crate) from: ConnectorExactSemanticRevision,
    pub(crate) current: ConnectorExactSemanticRevision,
    pub(crate) public_alias: Option<novarocks_catalog_types::naming::TableIdentity>,
    pub(crate) same_content: bool,
}

/// The inventory can visit the same name again after a concurrent refresh.
/// A conclusion belongs only to the exact row that provided its evidence.
pub(crate) struct MvInventoryRead {
    public: MvPublicViewObservation,
    object: ConnectorTableObjectId,
    revision: Option<DocumentRevision>,
    publication_snapshot: Option<i64>,
    scan_snapshot: Option<i64>,
    freshness: MvReadFreshness,
    pub(crate) last_fresh_ms: Option<u64>,
}

impl MvInventoryRead {
    pub(crate) fn new(
        current: &MvKeyedObservedCurrentDocuments,
        freshness: MvReadFreshness,
    ) -> Self {
        Self {
            public: current.public_view.clone(),
            object: current.view.object_id.clone(),
            revision: current.publication_revision,
            publication_snapshot: current.publication_snapshot,
            scan_snapshot: current.scan_snapshot,
            freshness,
            last_fresh_ms: None,
        }
    }

    pub(crate) fn for_row(
        &self,
        current: &MvKeyedObservedCurrentDocuments,
    ) -> Option<MvReadFreshness> {
        (self.public == current.public_view
            && self.object == current.view.object_id
            && self.revision == current.publication_revision
            && self.publication_snapshot == current.publication_snapshot
            && self.scan_snapshot == current.scan_snapshot)
            .then_some(self.freshness)
    }
}

pub(crate) struct MvSourceAssessment {
    pub(crate) changes: DependencyChanges,
    /// Source content (including policy inputs) is independent of the public
    /// definition version. A grace read can observe a newer definition.
    pub(crate) sources_exact: bool,
    pub(crate) freshness: MvReadFreshness,
    pub(crate) sources: BTreeMap<u32, MvReadSource>,
}

impl MvSourceAssessment {
    pub(crate) fn ineligible(reason: MvIneligibleReason) -> Self {
        Self {
            changes: DependencyChanges::default(),
            sources_exact: false,
            freshness: MvReadFreshness::Ineligible(reason),
            sources: BTreeMap::new(),
        }
    }
}

pub(crate) struct QualifiedMvStorageRead {
    pub(crate) current: MvKeyedObservedCurrentDocuments,
    pub(crate) storage_table: ResolvedAnalyzerTable,
    pub(crate) public_table: ResolvedAnalyzerTable,
    pub(crate) storage_names: Vec<String>,
    pub(crate) revision: ConnectorExactSemanticRevision,
    pub(crate) sources: Option<BTreeMap<u32, MvReadSource>>,
    original: ConnectorTableMetadata,
    view: ConnectorQueryViewMaterialization,
}

/// Ordinary inability to establish a binding leaves the saved view available.
/// Preserve the statement control and capacity errors of the attempted proof.
pub(crate) fn optional_read<T>(
    result: Result<T, SqlCompileError>,
) -> Result<Option<T>, SqlCompileError> {
    match result {
        Ok(result) => Ok(Some(result)),
        Err(error) if is_statement_control_failure(&error) => Err(error),
        Err(error) => {
            tracing::debug!(%error, "Materialized view storage read was not proven");
            Ok(None)
        }
    }
}

impl QualifiedMvStorageRead {
    /// Keep the exact original observation when the statement compiles a
    /// captured source in a fresh binding scope.
    pub(crate) fn retained_candidate(&self) -> MvStorageReadCandidate {
        MvStorageReadCandidate {
            current: self.current.clone(),
            original: self.original.clone(),
            view: self.view.clone(),
        }
    }
}

pub(crate) fn connector_error(error: ConnectorError) -> SqlCompileError {
    CatalogResolutionError::from_connector(error).into_compile()
}

fn document_error(error: MvDocumentError) -> SqlCompileError {
    match error.with_publication_diagnostic() {
        MvDocumentError::Connector(error)
        | MvDocumentError::KeyedStorage(
            novarocks_connector_api::connector::KeyedDocumentReadError::Invalid(error),
        ) => connector_error(error),
        error => SqlCompileError::Compilation(error.to_string()),
    }
}

fn observation_error(error: MvApplicationError) -> SqlCompileError {
    if let Some(control) = error.compile_control_error() {
        return SqlCompileError::from(control);
    }
    if let Some(cause) = error.original_failure() {
        return SqlCompileError::CompilationSource(cause.clone());
    }
    if let Some(cause) = error.analyze_error() {
        return SqlCompileError::Analyze(cause.clone());
    }
    SqlCompileError::Compilation(error.to_string())
}

pub(crate) async fn observe_mv_storage_candidate(
    view: &ConnectorQueryViewMaterialization,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<Option<MvStorageReadCandidate>, SqlCompileError> {
    let Some(pinned) = observe_original_storage(view, context.clone(), io).await? else {
        return Ok(None);
    };
    project_storage_candidate(view, None, pinned, context)
}

pub(crate) async fn observe_mv_storage_candidate_in_query(
    view: &ConnectorQueryViewMaterialization,
    expected: Option<&MvHistoricalRead>,
    bindings: &QueryTableBindingStore,
    context: ConnectorRequestContext,
    accept_storage: impl FnOnce(&novarocks_connector_types::ConnectorTableObjectId) -> bool,
) -> Result<Option<MvStorageReadCandidate>, SqlCompileError> {
    let Some(public) = &view.current else {
        return Ok(None);
    };
    if expected.is_some_and(|edge| {
        edge.identity != view.definition.identity
            || edge.view_uuid != public.version.uuid
            || edge.view_version_id != public.version.version_id
    }) {
        return Ok(None);
    }
    let key = (
        view.definition.identity.clone(),
        public.version.uuid,
        public.version.version_id,
    );
    let pinned = bindings
        .mv_storage_pins
        .lock()
        .await
        .entry(key)
        .or_default()
        .clone();
    let Some(mut pinned) = pinned
        .get_or_init(|| observe_original_storage(view, context.clone(), None))
        .await
        .clone()?
    else {
        return Ok(None);
    };
    // A replacement is already authoritative here, even if the replacement's
    // documents cannot subsequently establish a usable publication.
    if !accept_storage(&pinned.documents.object_id) {
        return Ok(None);
    }
    if let Some(edge) = expected {
        if edge.storage_object != pinned.documents.object_id {
            return Ok(None);
        }
        if Some(edge.scan_snapshot) != pinned.documents.current_snapshot {
            pinned.original = pinned
                .complete_original
                .get_or_init(|| {
                    complete_governed_storage(&view.planning_pin, &pinned.original, context.clone())
                })
                .await
                .clone()?;
        }
    }
    project_storage_candidate(view, expected, pinned, context)
}

async fn observe_original_storage(
    view: &ConnectorQueryViewMaterialization,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<Option<MvObservedStorageForRead>, SqlCompileError> {
    let Some(public) = &view.current else {
        return Ok(None);
    };
    let planning = &view.planning_pin;
    let observation = observe_public_view_storage(planning, public, context.clone(), io)
        .await
        .map_err(document_error)?;
    let NamedViewStorage::Managed {
        original,
        documents,
    } = observation
    else {
        return Ok(None);
    };
    Ok(Some(MvObservedStorageForRead {
        original: *original,
        documents: *documents,
        complete_original: Arc::new(OnceCell::new()),
    }))
}

fn project_storage_candidate(
    view: &ConnectorQueryViewMaterialization,
    expected: Option<&MvHistoricalRead>,
    pinned: MvObservedStorageForRead,
    context: ConnectorRequestContext,
) -> Result<Option<MvStorageReadCandidate>, SqlCompileError> {
    let Some(public) = &view.current else {
        return Ok(None);
    };
    let MvObservedStorageForRead {
        original,
        documents,
        ..
    } = pinned;
    let planning = &view.planning_pin;
    let catalog = planning
        .binding()
        .catalog_handle()
        .map_err(connector_error)?
        .clone();
    let storage = planning
        .derive_document_storage_lease()
        .map_err(connector_error)?;
    let context = crate::connector::context_for_planning_pin_typed(planning, context)
        .map_err(connector_error)?;
    let observe =
        |snapshot| storage.project_keyed_snapshot(&original, snapshot, true, context.clone());
    let current = if let Some(edge) = expected {
        let current = resolve_view_documents_at_snapshot(
            documents,
            catalog,
            public,
            edge.scan_snapshot,
            observe,
        )
        .map_err(document_error)?;
        if current.scan_snapshot != Some(edge.scan_snapshot)
            || current
                .servable_publication()
                .and_then(|publication| publication.refresh_state.as_ref())
                .is_none_or(|state| state.view_version_id != edge.view_version_id)
        {
            return Ok(None);
        }
        current
    } else {
        resolve_current_view_documents_with_history(documents, catalog, public, observe)
            .map_err(document_error)?
    };
    Ok(Some(MvStorageReadCandidate {
        current,
        original,
        view: view.clone(),
    }))
}

async fn complete_governed_storage(
    planning: &ConnectorControlPlanningPin,
    original: &ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<ConnectorTableMetadata, SqlCompileError> {
    let context = crate::connector::context_for_planning_pin_typed(planning, context)
        .map_err(connector_error)?;
    let connector = planning.binding().metadata();
    if connector
        .observed_read_references(original, &context)
        .map_err(connector_error)?
        .1
    {
        return Ok(original.clone());
    }
    complete_observation(planning, original, &context).await
}

impl MvStorageReadCandidate {
    /// Only a first publication or an empty reset epoch is known to be
    /// unpublished. Lost ancestry cannot establish a usable starting point.
    pub(crate) fn missing_publication_reason(
        current: &MvKeyedObservedCurrentDocuments,
    ) -> MvIneligibleReason {
        if current.is_before_first_view_publication() {
            MvIneligibleReason::Unpublished
        } else if current.publication.is_some() && current.servable_publication().is_none() {
            MvIneligibleReason::BindingChanged
        } else {
            MvIneligibleReason::HistoryBroken
        }
    }

    pub(crate) fn read_policy(&self) -> Result<MvRefreshPolicy, SqlCompileError> {
        let current = self
            .view
            .current
            .as_ref()
            .expect("MV candidate comes from a public view");
        let metadata = current
            .metadata
            .as_ref()
            .map_err(|error| connector_error(error.clone()))?;
        let property = |key: &str| {
            metadata
                .properties
                .iter()
                .find_map(|(name, value)| (name.as_ref() == key).then_some(value.as_ref()))
        };
        MvRefreshPolicy::from_view_properties(
            property(MV_GRACE_PERIOD_PROPERTY),
            property(MV_WHEN_STALE_PROPERTY),
        )
        // A malformed public read policy does not damage the stored publication.
        .map_err(|error| SqlCompileError::Compilation(error.to_string()))
    }

    pub(crate) fn usable_refresh_dependency(&self) -> bool {
        self.current.scan_snapshot.is_some()
            && self
                .current
                .servable_publication()
                .and_then(|publication| publication.refresh_state.as_ref())
                .zip(self.view.current.as_ref())
                .is_some_and(|(state, view)| state.view_version_id == view.version.version_id)
    }

    pub(crate) fn read_freshness(
        current: &MvKeyedObservedCurrentDocuments,
        changes: DependencyChanges,
    ) -> MvReadFreshness {
        let Some(state) = current
            .servable_publication()
            .and_then(|publication| publication.refresh_state.as_ref())
        else {
            return MvReadFreshness::Ineligible(Self::missing_publication_reason(current));
        };
        let refreshed_at_ms = state.refresh_start_timestamp_ms;
        let reason = if current.public_view.version.version_id != state.view_version_id {
            MvStaleReason::DefinitionVersion
        } else if changes.changed {
            MvStaleReason::SourcesOlder
        } else if changes.unknown {
            return MvReadFreshness::Unknown { refreshed_at_ms };
        } else {
            return MvReadFreshness::Exact;
        };
        MvReadFreshness::Stale {
            reason,
            refreshed_at_ms,
        }
    }

    /// Resolve the recorded child edge for each public relation in this B.
    /// Different parent publications retain independent child read points.
    pub(crate) fn historical_children(
        current: &MvKeyedObservedCurrentDocuments,
    ) -> Result<
        std::collections::HashMap<novarocks_catalog_types::naming::TableIdentity, MvHistoricalRead>,
        SqlCompileError,
    > {
        let Some(publication) = current.servable_publication() else {
            return Ok(std::collections::HashMap::new());
        };
        let Some(state) = &publication.refresh_state else {
            return Err(SqlCompileError::Compilation(
                "MV publication has no refresh-state".into(),
            ));
        };
        let binding = &current.versions.binding_document;
        let mut children = std::collections::HashMap::new();
        for dependency in &binding.dependencies {
            let BindingDependency::NestedMvView {
                object_id,
                view_uuid,
                version_id,
                ..
            } = dependency
            else {
                continue;
            };
            let source = state
                .source_states
                .iter()
                .find_map(|item| match item {
                    ConnectorMvSourceState::View {
                        source,
                        version_id: observed,
                    } if source.uuid.as_bytes() == view_uuid && observed == version_id => {
                        Some(source)
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "Nested MV publication has no exact public view source".into(),
                    )
                })?;
            let [namespace] = source.namespace.as_slice() else {
                return Err(SqlCompileError::Compilation(
                    "Nested MV publication has no supported public namespace".into(),
                ));
            };
            let identity = novarocks_catalog_types::naming::TableIdentity::new(
                &source.catalog,
                namespace,
                &source.name,
            );
            let mut scan_snapshot = None;
            for (occurrence, input) in binding.occurrences.iter().zip(&publication.inputs) {
                if occurrence.object_id != *object_id
                    || occurrence.selection != ReadSelection::Current
                {
                    continue;
                }
                let revision =
                    restore_exact_query_revision(&input.object_id, &input.native_data_version)
                        .map_err(connector_error)?;
                let Some(ConnectorCanonicalReadPoint::Snapshot(Some(snapshot))) =
                    revision.canonical_read_point()
                else {
                    return Err(SqlCompileError::Compilation(
                        "Nested MV source has no exact recorded snapshot".into(),
                    ));
                };
                if scan_snapshot
                    .replace(snapshot)
                    .is_some_and(|previous| previous != snapshot)
                {
                    return Err(SqlCompileError::Compilation(
                        "Nested MV publication has conflicting snapshots for one read choice"
                            .into(),
                    ));
                }
            }
            let scan_snapshot = scan_snapshot.ok_or_else(|| {
                SqlCompileError::Compilation(
                    "Nested MV source has no bound storage occurrence".into(),
                )
            })?;
            let edge = MvHistoricalRead {
                identity: identity.clone(),
                view_uuid: *view_uuid,
                view_version_id: *version_id,
                storage_object: restore_persisted_object(object_id).map_err(connector_error)?,
                scan_snapshot,
            };
            if children
                .insert(identity, edge.clone())
                .is_some_and(|old| old != edge)
            {
                return Err(SqlCompileError::Compilation(
                    "Nested MV publication has conflicting histories for one public relation"
                        .into(),
                ));
            }
        }
        Ok(children)
    }

    pub(crate) fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        &self.view.planning_pin
    }

    /// Compare a re-analysis of V using this statement's original source
    /// observations with the exact B and inputs owned by the applicable P.
    pub(crate) async fn prove_sources(
        current: &MvKeyedObservedCurrentDocuments,
        storage: &dyn MvStorageObservationPort,
        sql: &SqlMvCreatePersistenceFacts,
        bindings: &QueryTableBindingStore,
        context: ConnectorRequestContext,
    ) -> Result<MvSourceAssessment, SqlCompileError> {
        let public = &current.public_view;
        let Some(publication) = current.servable_publication() else {
            return Ok(MvSourceAssessment::ineligible(
                Self::missing_publication_reason(current),
            ));
        };
        let published = &current.versions.binding_document;
        let nested = bindings
            .nested_mv_view_reads
            .lock()
            .map_err(|_| {
                SqlCompileError::Compilation("MV source observation lock poisoned".into())
            })?
            .clone();
        let observed = observe_mv_view_binding(
            storage,
            sql,
            bindings,
            true,
            context.clone(),
            MvViewBindingInput {
                catalog: public.identity.catalog_name.as_str(),
                target: MvViewBindingTarget {
                    view_uuid: Some(public.version.uuid),
                    reset_operation_id: None,
                },
                nested: &nested,
            },
        )
        .map_err(observation_error)?;
        let proof = compare_source_mappings(
            storage,
            published,
            &publication.inputs,
            &observed,
            sql,
            bindings,
            &context,
        )
        .await?;
        if let Some(reason) = proof.difference {
            return Ok(MvSourceAssessment::ineligible(reason));
        }
        let mut changes = DependencyChanges::default();
        if publication
            .refresh_state
            .as_ref()
            .is_some_and(|state| state.view_version_id != current.public_view.version.version_id)
        {
            changes.record(None);
        }
        let unknown = published
            .view
            .as_ref()
            .map_or(&[][..], |view| view.unknown_sources.as_slice());
        changes.unknown = !unknown.is_empty();
        let mut revisions = BTreeMap::new();
        for (from, relation) in proof.from.into_iter().zip(sql.relation_occurrences()) {
            let id = relation.occurrence_id().get();
            let to = observed.revisions.get(&id).ok_or_else(|| {
                SqlCompileError::Compilation("MV source occurrence has no exact revision".into())
            })?;
            let source = bindings
                .binding(relation.binding())
                .map_err(SqlCompileError::Compilation)?;
            let pin = source
                .admission
                .exact_planning_pin()
                .map_err(SqlCompileError::Compilation)?;
            let context = crate::connector::context_for_planning_pin_typed(&pin, context.clone())
                .map_err(connector_error)?;
            let same_content = if unknown.iter().any(|u| u.occurrence_id == id) {
                false
            } else if let Some(upstream) = nested.get(&relation.binding()) {
                if let Some(child) = upstream.changes {
                    changes.merge(child);
                }
                let live = pin
                    .binding()
                    .metadata()
                    .exact_semantic_revision(
                        &upstream.original_metadata.table,
                        novarocks_connector_types::ConnectorReadSelector::Current,
                    )
                    .map_err(connector_error)?;
                if from != live {
                    let edge = pin
                        .binding()
                        .metadata()
                        .mv_source_window_evidence(
                            &upstream.original_metadata,
                            &from,
                            &live,
                            &context,
                        )
                        .map_err(connector_error)?;
                    changes.record(edge.first_switch_ms);
                }
                from == live && upstream.sources_exact == Some(true)
            } else if &from == to {
                true
            } else {
                let metadata = source.source_metadata.as_ref().ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "MV source is missing original Connector metadata".into(),
                    )
                })?;
                let window = source_window_relation(
                    &pin,
                    metadata,
                    proof.completed.get(&id),
                    &from,
                    to,
                    &context,
                )
                .await?;
                match window.relation {
                    ConnectorMvSourceWindow::Equivalent => true,
                    ConnectorMvSourceWindow::Advanced => {
                        changes.record(window.first_change_ms);
                        false
                    }
                    ConnectorMvSourceWindow::Unproven => {
                        return Ok(MvSourceAssessment::ineligible(
                            MvIneligibleReason::HistoryBroken,
                        ));
                    }
                }
            };
            revisions.insert(
                id,
                MvReadSource {
                    binding: relation.binding(),
                    from,
                    current: to.clone(),
                    public_alias: nested
                        .get(&relation.binding())
                        .map(|view| view.public_identity.clone()),
                    same_content,
                },
            );
        }
        Ok(MvSourceAssessment {
            changes,
            sources_exact: changes.exact(),
            freshness: Self::read_freshness(current, changes),
            sources: revisions,
        })
    }

    pub(crate) fn bind(
        self,
        storage: &dyn MvStorageObservationPort,
        bindings: &QueryTableBindingStore,
        captured: Option<SqlTableBindingId>,
        assessment: Option<MvSourceAssessment>,
        context: ConnectorRequestContext,
    ) -> Result<QualifiedMvStorageRead, SqlCompileError> {
        let planning = self.planning_pin();
        let context = crate::connector::context_for_planning_pin_typed(planning, context)
            .map_err(connector_error)?;
        let current = &self.current;
        let scan_snapshot = current
            .scan_snapshot
            .expect("qualified S has a scan snapshot");
        let publication_snapshot = current
            .publication_snapshot
            .expect("qualified S has a P carrier");
        let opaque = current.servable_publication().expect("qualified S has a P");
        if opaque.interpretation_revision != current.versions.interpretation_revision() {
            return Err(SqlCompileError::Compilation(
                "MV P has another output interpretation".into(),
            ));
        }
        let columns = &self.view.definition.columns;
        let mapping = &current.versions.mapping_document.columns;
        if columns.len() != mapping.len()
            || mapping.len() != current.versions.binding_document.outputs.len()
        {
            return Err(SqlCompileError::Compilation(
                "MV mapping must cover all public output columns".into(),
            ));
        }
        let requests = columns
            .iter()
            .zip(mapping)
            .enumerate()
            .map(|(ordinal, (column, map))| {
                if usize::try_from(map.output_ordinal).ok() != Some(ordinal) {
                    return Err(SqlCompileError::Compilation(
                        "MV mapping has a different output order".into(),
                    ));
                }
                Ok(MvStorageColumnRequest {
                    output_ordinal: map.output_ordinal,
                    field_id: Bytes::copy_from_slice(map.storage_field_id.as_bytes()),
                    logical_type: column
                        .value_type
                        .with_nullable(map.storage_nullable)
                        .map_err(|error| SqlCompileError::Compilation(error.to_string()))?
                        .value_type()
                        .clone(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let connector = planning.binding().metadata();
        let revision = connector
            .exact_semantic_revision(
                &self.original.table,
                ConnectorReadSelector::SnapshotId(scan_snapshot),
            )
            .map_err(connector_error)?;
        if revision.object_identity().value() != current.view.object_id.as_bytes()
            || revision.canonical_read_point()
                != Some(ConnectorCanonicalReadPoint::Snapshot(Some(scan_snapshot)))
        {
            return Err(SqlCompileError::Compilation(
                "MV publication names another storage snapshot".into(),
            ));
        }
        let storage_table = if let Some(binding) = captured {
            let captured = bindings
                .binding(binding)
                .map_err(SqlCompileError::Compilation)?;
            let source = captured
                .prepared_source_read(QueryFrozenReadInput::Snapshot(scan_snapshot))
                .map_err(SqlCompileError::Compilation)?
                .ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "Nested MV replan lost its original P source".into(),
                    )
                })?;
            if source.planning.control_runtime_id() != planning.control_runtime_id()
                || source.receipt.request().to_revision() != &revision
                || source.receipt.request().observed_table() != &self.original.table
            {
                return Err(SqlCompileError::Compilation(
                    "Nested MV replan received a different original P source".into(),
                ));
            }
            captured.resolved.clone()
        } else {
            bind_publication_snapshot(
                bindings,
                planning,
                &self.original,
                &current.view,
                scan_snapshot,
                &revision,
                &context,
            )?
        };
        let binding = novarocks_sql::planning::catalog::table_binding_id(&storage_table);
        let scan = bindings
            .binding(binding)
            .map_err(SqlCompileError::Compilation)?;
        let metadata = scan.source_metadata.as_ref().ok_or_else(|| {
            SqlCompileError::Compilation("MV read has no exact storage schema".into())
        })?;
        let observed = if current.view.current_snapshot == Some(scan_snapshot) {
            storage.observe_current_storage_mapping(
                planning,
                &self.original,
                &requests,
                context.clone(),
            )
        } else {
            storage.observe_snapshot_storage_mapping(
                planning,
                metadata,
                scan_snapshot,
                &requests,
                context.clone(),
            )
        }
        .map_err(connector_error)?;
        if observed.target_object != current.view.object_id
            || observed.target_version != current.view.metadata_version
            || observed.columns.len() != mapping.len()
            || mapping
                .iter()
                .zip(observed.columns)
                .any(|(stored, current)| {
                    current.output_ordinal != stored.output_ordinal
                        || current.field_id.as_ref() != stored.storage_field_id.as_bytes()
                        || current.storage_type != stored.storage_type
                        || current.storage_nullable != stored.storage_nullable
                        || current.declaration.connector_declaration
                            != stored.connector_storage_declaration
                        || current.declaration.storage_format_version
                            != stored.storage_format_version
                        || current.declaration.encode_identity != stored.encode_identity
                        || current.declaration.decode_identity != stored.decode_identity
                        || current.declaration.content_contract != stored.content_contract
                })
        {
            return Err(SqlCompileError::Compilation(
                "MV physical output differs from its original storage mapping".into(),
            ));
        }
        let schema = storage
            .observe_source_schema(planning, metadata, context.clone())
            .map_err(connector_error)?;
        if schema.selected_snapshot_id() != Some(scan_snapshot)
            || schema.object_id() != &current.view.object_id
        {
            return Err(SqlCompileError::Compilation(
                "MV read schema identifies another storage snapshot".into(),
            ));
        }
        let fields = schema
            .fields()
            .iter()
            .map(|field| (field.connector_field_id().as_ref(), field))
            .collect::<BTreeMap<_, _>>();
        let storage_names = mapping
            .iter()
            .map(|map| {
                let field = fields.get(map.storage_field_id.as_bytes()).ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "MV mapped field is absent from its physical snapshot".into(),
                    )
                })?;
                if field.source_type() != &map.storage_type
                    || field.nullable() != map.storage_nullable
                {
                    return Err(SqlCompileError::Compilation(
                        "MV mapped field type differs at the selected snapshot".into(),
                    ));
                }
                Ok(field.name().to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let public_table = novarocks_sql::planning::catalog::project_public_mv_storage(
            storage_table.clone(),
            &self.view.definition.identity,
            columns,
            &storage_names,
            scan_snapshot,
        )
        .map_err(SqlCompileError::Compilation)?;
        let nested = MvNestedViewObservation {
            public_identity: self.view.definition.identity.clone(),
            version: current.public_view.version,
            storage_object: current.view.object_id.clone(),
            snapshot: Some(scan_snapshot),
            publication_snapshot: Some(publication_snapshot),
            publication_version: opaque
                .refresh_state
                .as_ref()
                .map(|state| state.view_version_id),
            policy_applied: current.publication_policy_applied(),
            sources_exact: assessment.as_ref().map(|a| a.sources_exact),
            changes: assessment.as_ref().map(|a| a.changes),
            original_metadata: self.original.clone(),
        };
        let mut observations = bindings.nested_mv_view_reads.lock().map_err(|_| {
            SqlCompileError::Compilation("MV source observation lock poisoned".into())
        })?;
        if let Some(previous) = observations.get_mut(&binding) {
            if !previous.matches(&nested) {
                return Err(SqlCompileError::Compilation(
                    "MV storage binding reached two different public versions".into(),
                ));
            }
            if nested.sources_exact.is_some() {
                previous.sources_exact = nested.sources_exact;
                previous.changes = nested.changes;
            }
        } else {
            observations.insert(binding, nested);
        }
        Ok(QualifiedMvStorageRead {
            current: self.current,
            storage_table,
            public_table,
            storage_names,
            revision,
            sources: assessment.map(|a| a.sources),
            original: self.original,
            view: self.view,
        })
    }
}

async fn source_window_relation(
    pin: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    completed: Option<&ConnectorTableMetadata>,
    from: &ConnectorExactSemanticRevision,
    to: &ConnectorExactSemanticRevision,
    context: &ConnectorRequestContext,
) -> Result<novarocks_connector_api::connector::ConnectorMvSourceEvidence, SqlCompileError> {
    let connector = pin.binding().metadata();
    let observed = connector
        .mv_source_window_evidence(completed.unwrap_or(metadata), from, to, context)
        .map_err(connector_error)?;
    if completed.is_some() || !observed.missing_body {
        return Ok(observed);
    }
    if connector
        .observed_read_references(metadata, context)
        .map_err(connector_error)?
        .1
    {
        return Ok(observed);
    }
    let complete = complete_observation(pin, metadata, context).await?;
    connector
        .mv_source_window_evidence(&complete, from, to, context)
        .map_err(connector_error)
}
