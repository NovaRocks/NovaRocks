// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0.

//! Mapping evidence belongs to a single occurrence at the original statement pin.

use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo;
use novarocks_catalog::query_catalog::relation::{
    HeldTableObservation, StatementCatalogIo, held_table_observation,
};

use crate::freshness::{
    MvIneligibleReason, MvSourceMappings, mv_declaration_difference, mv_read_source_from_revision,
};
use crate::persistence::codec::{BindingDocument, PublicationInput};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableMetadata,
    MvSourceMappingComparison, MvStorageObservationPort,
};
use novarocks_connector_types::ConnectorCanonicalReadPoint;
use novarocks_sql::compiler::SqlCompileError;
use novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts;

use super::source_bindings::MvObservedBinding;
use crate::bindings::QueryTableBindingStore;
use crate::domain::view_read::connector_error;
use novarocks_catalog::connector::schema_creation::connector_schema_error;
use novarocks_catalog::connector::schema_creation::with_schema_creation;

pub(crate) struct SourceMappingProof {
    pub(crate) mappings: MvSourceMappings,
    pub(crate) changed: Option<u32>,
    pub(crate) difference: Option<MvIneligibleReason>,
    pub(crate) from: Vec<novarocks_connector_types::ConnectorExactSemanticRevision>,
}

pub(crate) async fn complete_observation(
    pin: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableMetadata, SqlCompileError> {
    let connector = pin.binding().metadata();
    let complete = connector
        .complete_table_observation(metadata, context.clone())
        .await
        .map_err(connector_error)?;
    with_schema_creation(context, |creation| {
        connector.create_prepared_table(complete, creation)
    })
    .map_err(|error| connector_error(connector_schema_error(error)))
}

pub(crate) async fn source_observation(
    bindings: &QueryTableBindingStore,
    metadata: &ConnectorTableMetadata,
) -> Result<std::sync::Arc<HeldTableObservation>, SqlCompileError> {
    let name = &metadata.identity;
    let key = novarocks_query::preparation::bindings::QueryTableBindingKey::strict_base(
        name.catalog_name.as_str(),
        &name.namespace,
        &name.table,
    );
    held_table_observation(bindings, &key)
        .await
        .map_err(|error| error.into_compile())
}

pub(crate) async fn complete_source<'a>(
    held: &'a HeldTableObservation,
    bindings: &QueryTableBindingStore,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<&'a ConnectorTableMetadata, SqlCompileError> {
    let io = match io {
        Some(io) => StatementCatalogIo::Governed(io),
        None => StatementCatalogIo::Async,
    };
    held.complete(bindings, io)
        .await
        .map_err(|error| error.into_compile())
}

pub(crate) async fn compare_source_mappings(
    storage: &dyn MvStorageObservationPort,
    published: &BindingDocument,
    inputs: &[PublicationInput],
    current: &MvObservedBinding,
    sql: &SqlMvCreatePersistenceFacts,
    bindings: &QueryTableBindingStore,
    context: &ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<SourceMappingProof, SqlCompileError> {
    let mut proof = SourceMappingProof {
        mappings: MvSourceMappings::Unproven,
        from: Vec::with_capacity(inputs.len()),
        changed: None,
        difference: mv_declaration_difference(published, &current.document),
    };
    if proof.difference.is_some() {
        return Ok(proof);
    }
    if inputs.len() != published.occurrences.len()
        || sql.relation_occurrences().len() != inputs.len()
    {
        proof.difference = Some(MvIneligibleReason::BindingChanged);
        return Ok(proof);
    }
    for (((old, new), input), relation) in published
        .occurrences
        .iter()
        .zip(&current.document.occurrences)
        .zip(inputs)
        .zip(sql.relation_occurrences())
    {
        let id = old.occurrence_id;
        let to = current.revisions.get(&id).ok_or_else(|| {
            SqlCompileError::Compilation("MV source occurrence has no exact revision".into())
        })?;
        let Some(from) =
            mv_read_source_from_revision(old, input, new, to).map_err(connector_error)?
        else {
            proof.difference = Some(MvIneligibleReason::BindingChanged);
            return Ok(proof);
        };
        let point = from.canonical_read_point();
        proof.from.push(from);
        if old.complete_name_mapping == new.complete_name_mapping {
            continue;
        }
        let (Some(previous), Some(next)) = (&old.complete_name_mapping, &new.complete_name_mapping)
        else {
            proof.changed = Some(id);
            break;
        };
        let Some(ConnectorCanonicalReadPoint::Snapshot(snapshot)) = point else {
            return Err(SqlCompileError::Compilation(
                "MV mapping comparison requires a snapshot endpoint".into(),
            ));
        };
        let source = bindings
            .binding(relation.binding())
            .map_err(SqlCompileError::Compilation)?;
        let metadata = source.source_metadata.as_ref().ok_or_else(|| {
            SqlCompileError::Compilation("MV source is missing original Connector metadata".into())
        })?;
        let pin = source
            .admission
            .exact_planning_pin()
            .map_err(SqlCompileError::Compilation)?;
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &pin,
            context.clone(),
        )
        .map_err(connector_error)?;
        let compare = |metadata: &ConnectorTableMetadata| {
            storage
                .compare_source_mapping(&pin, metadata, previous, next, snapshot, &context)
                .map_err(connector_error)
        };
        let held = source_observation(bindings, metadata).await?;
        let mut result = compare(held.current())?;
        if result == MvSourceMappingComparison::NeedHistory {
            result = compare(complete_source(&held, bindings, io).await?)?;
        }
        match result {
            MvSourceMappingComparison::Same => {}
            MvSourceMappingComparison::Changed => {
                proof.changed = Some(id);
                break;
            }
            MvSourceMappingComparison::NeedHistory => {
                return Err(SqlCompileError::Compilation(
                    "MV mapping comparison requested history after completion".into(),
                ));
            }
        }
    }
    // Only comparison uses the published bytes for equivalent additions.
    // The candidate always retains the current document for publication.
    if proof.changed.is_none() {
        proof.mappings = MvSourceMappings::from_binding(published);
    } else {
        proof.difference = Some(MvIneligibleReason::BindingChanged);
    }
    Ok(proof)
}
