// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::BTreeMap;

use bytes::Bytes;
use novarocks_mv_application::freshness::{mv_read_binding_matches, mv_read_source_from_revision};
use novarocks_mv_application::persistence::{
    documents::MvDocumentError,
    keyed_documents::{MvKeyedObservedCurrentDocuments, resolve_current_view_documents},
};
use novarocks_spi::connector::{
    ConnectorCanonicalReadPoint, ConnectorControlPlanningPin, ConnectorError,
    ConnectorExactSemanticRevision, ConnectorReadSelector, ConnectorRequestContext,
    ConnectorTableMetadata, MvStorageColumnRequest, MvStorageObservationPort,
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

use super::persistence::source_bindings::{
    MvNestedViewObservation, MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
};
use super::rewrite_prep::{bind_publication_snapshot, is_statement_control_failure};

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
    pub(crate) public_alias: Option<novarocks_types::naming::TableIdentity>,
}

pub(crate) struct QualifiedMvStorageRead {
    pub(crate) current: MvKeyedObservedCurrentDocuments,
    pub(crate) storage_table: ResolvedAnalyzerTable,
    pub(crate) public_table: ResolvedAnalyzerTable,
    pub(crate) storage_names: Vec<String>,
    pub(crate) revision: ConnectorExactSemanticRevision,
    pub(crate) sources: BTreeMap<u32, MvReadSource>,
    pub(crate) definition_relations: Vec<novarocks_types::naming::TableIdentity>,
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

pub(crate) fn provider_error(error: ConnectorError) -> SqlCompileError {
    CatalogResolutionError::from_connector(error).into_compile()
}

fn document_error(error: MvDocumentError) -> SqlCompileError {
    match error {
        MvDocumentError::Connector(error)
        | MvDocumentError::KeyedStorage(
            novarocks_spi::connector::KeyedDocumentReadError::Invalid(error),
        ) => provider_error(error),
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
    SqlCompileError::Compilation(error.to_string())
}

pub(crate) async fn observe_mv_storage_candidate(
    view: &ConnectorQueryViewMaterialization,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<Option<MvStorageReadCandidate>, SqlCompileError> {
    let Some(public) = &view.current else {
        return Ok(None);
    };
    let planning = &view.planning_pin;
    let result = observe_public_view_storage(planning, public, context.clone(), io)
        .await
        .map_err(document_error);
    let Some(NamedViewStorage::Managed {
        original,
        documents,
    }) = optional_read(result)?
    else {
        return Ok(None);
    };
    let catalog = planning
        .binding()
        .catalog_handle()
        .map_err(provider_error)?
        .clone();
    let Some(current) = optional_read(
        resolve_current_view_documents(*documents, catalog, public).map_err(document_error),
    )?
    else {
        return Ok(None);
    };
    if current.servable_publication().is_none()
        || current.publication_snapshot.is_none()
        || current.publication_snapshot != current.view.current_snapshot
    {
        return Ok(None);
    }
    // Refresh uses the original Current author for its source windows. The
    // supplement keeps this observed S and can add only its snapshot history.
    let original = if let Some(io) = io {
        let Some(complete) =
            optional_read(complete_governed_storage(planning, &original, io, context).await)?
        else {
            return Ok(None);
        };
        complete
    } else {
        *original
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
    io: &MvRefreshPreparationIo,
    context: ConnectorRequestContext,
) -> Result<ConnectorTableMetadata, SqlCompileError> {
    use crate::connector::schema_creation::{connector_schema_error, with_schema_creation};
    let context = crate::connector::context_for_planning_pin_typed(planning, context)
        .map_err(provider_error)?;
    let provider = planning.binding().metadata();
    if provider
        .observed_read_references(original, &context)
        .map_err(provider_error)?
        .1
    {
        return Ok(original.clone());
    }
    let prepared = io
        .complete_table_observation(planning, original, context.clone())
        .await
        .map_err(provider_error)?;
    with_schema_creation(&context, |creation| {
        provider.create_prepared_table(prepared, creation)
    })
    .map_err(|error| provider_error(connector_schema_error(error)))
}

impl MvStorageReadCandidate {
    pub(crate) fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        &self.view.planning_pin
    }

    /// Compare a re-analysis of V using this statement's original source
    /// observations with the exact B and inputs owned by the applicable P.
    pub(crate) async fn prove_sources(
        &self,
        storage: &dyn MvStorageObservationPort,
        sql: &SqlMvCreatePersistenceFacts,
        bindings: &QueryTableBindingStore,
        context: ConnectorRequestContext,
    ) -> Result<Option<BTreeMap<u32, MvReadSource>>, SqlCompileError> {
        let public = self
            .current
            .public_view
            .as_ref()
            .expect("observation derives from V");
        let publication = self
            .current
            .servable_publication()
            .expect("read candidate carries P");
        let published = &self.current.versions.binding_document;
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
                target: MvViewBindingTarget {
                    definition_digest: public.definition_digest,
                    view_uuid: Some(public.version.uuid),
                    reset_operation_id: None,
                },
                nested: &nested,
            },
        )
        .map_err(observation_error)?;
        if !mv_read_binding_matches(published, &observed.document)
            || publication.inputs.len() != published.occurrences.len()
            || sql.relation_occurrences().len() != published.occurrences.len()
        {
            return Ok(None);
        }
        let mut revisions = BTreeMap::new();
        for (((published, input), current), relation) in published
            .occurrences
            .iter()
            .zip(&publication.inputs)
            .zip(&observed.document.occurrences)
            .zip(sql.relation_occurrences())
        {
            let id = relation.occurrence_id().get();
            let to = observed.revisions.get(&id).ok_or_else(|| {
                SqlCompileError::Compilation("MV source occurrence has no exact revision".into())
            })?;
            let Some(from) = mv_read_source_from_revision(published, input, current, to)
                .map_err(provider_error)?
            else {
                return Ok(None);
            };
            if &from != to {
                if nested.contains_key(&relation.binding()) {
                    return Ok(None);
                }
                let source = bindings
                    .binding(relation.binding())
                    .map_err(SqlCompileError::Compilation)?;
                let metadata = source.source_metadata.as_ref().ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "MV source is missing original Provider metadata".into(),
                    )
                })?;
                let pin = source
                    .admission
                    .exact_planning_pin()
                    .map_err(SqlCompileError::Compilation)?;
                let context =
                    crate::connector::context_for_planning_pin_typed(&pin, context.clone())
                        .map_err(provider_error)?;
                if !proves_replace_only(&pin, metadata, &from, to, &context).await? {
                    return Ok(None);
                }
            }
            revisions.insert(
                id,
                MvReadSource {
                    binding: relation.binding(),
                    from,
                    current: to.clone(),
                    public_alias: nested
                        .get(&relation.binding())
                        .map(|view| view.public_identity.clone()),
                },
            );
        }
        Ok(Some(revisions))
    }

    pub(crate) fn bind(
        self,
        storage: &dyn MvStorageObservationPort,
        bindings: &QueryTableBindingStore,
        captured: Option<SqlTableBindingId>,
        sources: BTreeMap<u32, MvReadSource>,
        definition_relations: Vec<novarocks_types::naming::TableIdentity>,
        context: ConnectorRequestContext,
    ) -> Result<QualifiedMvStorageRead, SqlCompileError> {
        let planning = self.planning_pin();
        let context = crate::connector::context_for_planning_pin_typed(planning, context)
            .map_err(provider_error)?;
        let current = &self.current;
        let publication_snapshot = current
            .publication_snapshot
            .expect("qualified S has a main snapshot");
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
        let observed = storage
            .observe_current_storage_mapping(planning, &self.original, &requests, context.clone())
            .map_err(provider_error)?;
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
                        || current.declaration.provider_declaration
                            != stored.provider_storage_declaration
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
        let provider = planning.binding().metadata();
        let revision = provider
            .exact_semantic_revision(
                &self.original.table,
                ConnectorReadSelector::SnapshotId(publication_snapshot),
            )
            .map_err(provider_error)?;
        if revision.object_identity().value() != current.view.object_id.as_bytes()
            || revision.canonical_read_point()
                != Some(ConnectorCanonicalReadPoint::Snapshot(Some(
                    publication_snapshot,
                )))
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
                .prepared_source_read(QueryFrozenReadInput::Snapshot(publication_snapshot))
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
                publication_snapshot,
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
        let schema = storage
            .observe_source_schema(planning, metadata, context.clone())
            .map_err(provider_error)?;
        if schema.selected_snapshot_id() != Some(publication_snapshot)
            || schema.object_id() != &current.view.object_id
        {
            return Err(SqlCompileError::Compilation(
                "MV read schema identifies another storage snapshot".into(),
            ));
        }
        let fields = schema
            .fields()
            .iter()
            .map(|field| (field.provider_field_id().as_ref(), field))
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
            publication_snapshot,
        )
        .map_err(SqlCompileError::Compilation)?;
        let nested = MvNestedViewObservation {
            public_identity: self.view.definition.identity.clone(),
            version: current
                .public_view
                .as_ref()
                .expect("qualified S has a V")
                .version,
            storage_object: current.view.object_id.clone(),
            snapshot: Some(publication_snapshot),
            publication_snapshot: Some(publication_snapshot),
            original_metadata: self.original.clone(),
        };
        let mut observations = bindings.nested_mv_view_reads.lock().map_err(|_| {
            SqlCompileError::Compilation("MV source observation lock poisoned".into())
        })?;
        if let Some(previous) = observations.get(&binding) {
            if !previous.matches(&nested) {
                return Err(SqlCompileError::Compilation(
                    "MV storage binding reached two different public versions".into(),
                ));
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
            sources,
            definition_relations,
            original: self.original,
            view: self.view,
        })
    }
}

async fn proves_replace_only(
    pin: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    from: &ConnectorExactSemanticRevision,
    to: &ConnectorExactSemanticRevision,
    context: &ConnectorRequestContext,
) -> Result<bool, SqlCompileError> {
    use crate::connector::schema_creation::{connector_schema_error, with_schema_creation};
    let provider = pin.binding().metadata();
    if provider
        .proves_replace_only_source_window(metadata, from, to, context)
        .map_err(provider_error)?
    {
        return Ok(true);
    }
    if provider
        .observed_read_references(metadata, context)
        .map_err(provider_error)?
        .1
    {
        return Ok(false);
    }
    let complete = provider
        .complete_table_observation(metadata, context.clone())
        .await
        .map_err(provider_error)?;
    let complete = with_schema_creation(context, |creation| {
        provider.create_prepared_table(complete, creation)
    })
    .map_err(|error| provider_error(connector_schema_error(error)))?;
    provider
        .proves_replace_only_source_window(&complete, from, to, context)
        .map_err(provider_error)
}
