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

//! One exact control planning pin for an ordinary table/view or historical decision.

use super::{CatalogResolutionError, CatalogResolutionResult, ConnectorQueryTableMaterialization};

use novarocks_connector_api::connector::*;
use novarocks_connector_types::ConnectorReadReferenceKind;
use novarocks_sql::planning::catalog::{
    SqlTimeTravelNamedReferenceFacts, SqlTimeTravelReferenceKind,
    SqlTimeTravelReferenceMetadataFacts, SqlTimeTravelSnapshotLogFacts,
};

use novarocks_connector_types::{
    CatalogName, ConnectorCurrentView, ConnectorError, ConnectorErrorKind,
    ConnectorNamespaceIdentity, ConnectorObjectKind, ConnectorReadReferenceFacts,
    ConnectorReadSelector, ConnectorSemanticFact, ConnectorTableIdentity, ConnectorViewDialect,
    ConnectorViewIdentity, ConnectorViewMetadataValue,
};
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationMissingKind, CatalogRelationNeed,
    CatalogTimeTravelResolution,
};
use novarocks_sql::planning::catalog::{
    SqlTimeTravelSnapshotBindingFacts, SqlViewColumn, SqlViewDefinition, SqlViewDialect,
    SqlViewOrigin,
};
use std::sync::Arc;

/// Project connector metadata into the immutable facts required by SQL
/// time-travel analysis.  This conversion is intentionally application-owned:
/// the compiler never receives an Iceberg `TableMetadata` object.
fn project_iceberg_ref_metadata(
    facts: &ConnectorReadReferenceFacts,
) -> Result<SqlTimeTravelReferenceMetadataFacts, String> {
    let refs = facts
        .named_references()
        .iter()
        .map(|reference| {
            let kind = match reference.kind {
                ConnectorReadReferenceKind::Branch => SqlTimeTravelReferenceKind::Branch,
                ConnectorReadReferenceKind::Tag => SqlTimeTravelReferenceKind::Tag,
            };
            SqlTimeTravelNamedReferenceFacts::try_new(
                reference.name.to_string(),
                kind,
                reference.snapshot_id,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    SqlTimeTravelReferenceMetadataFacts::try_new(
        facts.snapshot_ids().to_vec(),
        facts
            .snapshot_log()
            .iter()
            .map(|entry| {
                SqlTimeTravelSnapshotLogFacts::new(entry.snapshot_id, entry.timestamp_millis)
            })
            .collect(),
        refs,
        facts.current_snapshot_id(),
    )
}

#[derive(Clone)]
pub struct ConnectorQueryViewMaterialization {
    pub definition: Arc<SqlViewDefinition>,
    pub current: Option<Arc<ConnectorCurrentView>>,
    // Retains the actual observation generation without granting a scan token.
    pub planning_pin: ConnectorControlPlanningPin,
}

pub enum ConnectorQueryRelationMaterialization {
    Table {
        materialization: Box<ConnectorQueryTableMaterialization>,
        selection: Option<SqlTimeTravelSnapshotBindingFacts>,
    },
    View(ConnectorQueryViewMaterialization),
    SelectionRefused(Box<CatalogRelationFact>),
}

#[derive(Clone)]
enum StatementRelationObservation {
    Table(Arc<HeldTableObservation>),
    View(ConnectorQueryViewMaterialization),
}

/// The base table retained by the statement, independent of any historical
/// projections already issued to SQL. Completion never replaces the original.
pub struct HeldTableObservation {
    original: ConnectorTableMetadata,
    authorized: Option<ConnectorTableMetadata>,
    planning_pin: ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    complete: tokio::sync::OnceCell<ConnectorTableMetadata>,
}

type Subject = novarocks_sql::compiler::CheckSubject;
type ObservedName = (
    novarocks_query::preparation::bindings::QueryTableBindingKey,
    Subject,
);
use novarocks_query::preparation::bindings::access_subject;

// The statement observation lock already serializes this map with sealing,
// current binding and authorization by subsequent readers.
type Base = novarocks_query::preparation::bindings::QueryTableBindingKey;
type Selection = novarocks_sql::planning::catalog::SqlTimeTravelSelection;
type HistoricalInputs = std::collections::HashMap<(Base, Selection), (i64, ConnectorTableMetadata)>;

async fn project_native_history(
    held: &HeldTableObservation,
    need: &CatalogRelationNeed,
    history: &mut HistoricalInputs,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    use crate::connector::schema_creation as schema;
    let identity = &held.original.identity;
    let base = Base::strict_base(
        identity.catalog_name.as_str(),
        &identity.namespace,
        &identity.table,
    );
    let selection = need
        .selection_key()
        .ok_or_else(|| CatalogResolutionError::failed("historical selector was not evaluated"))?;
    let key = (base, selection.clone());
    let context = &held.context;
    let metadata = held.planning_pin.binding().metadata();
    let (id, table) = if let Some((id, original)) = history.get(&key) {
        let rebound = schema::with_schema_creation(context, |creation| {
            metadata.bind_observed_input(
                original,
                held.authorized.as_ref().unwrap_or(&held.original),
                None,
                context,
                creation,
            )
        })
        .map_err(schema::connector_schema_error)
        .map_err(CatalogResolutionError::from_connector)?;
        if rebound.identity != *identity || rebound.table != original.table {
            return Err(CatalogResolutionError::failed(
                "historical reauthorization changed the selected table",
            ));
        }
        (*id, rebound)
    } else {
        if matches!(io, StatementCatalogIo::Governed(_)) {
            return Err(CatalogResolutionError::from_connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "this governed catalog operation cannot resolve native historical selectors",
            )));
        }
        let selector = match selection {
            Selection::SnapshotId(id) => ConnectorHistorySelector::SnapshotId(*id),
            Selection::NamedReference(name) => {
                ConnectorHistorySelector::NamedReference(name.clone())
            }
            Selection::TimestampMillis(ms) => ConnectorHistorySelector::TimestampMillis(*ms),
        };
        let (id, prepared) = match metadata
            .prepare_observed_history(&held.original, selector, context.clone())
            .await
        {
            Ok(value) => value,
            Err(error)
                if matches!(
                    error.kind(),
                    ConnectorErrorKind::NotFound | ConnectorErrorKind::Unsupported
                ) =>
            {
                let refused = need
                    .resolve_native_history(None)
                    .map_err(|e| CatalogResolutionError::failed(e.to_string()))?;
                let CatalogTimeTravelResolution::Rejected(fact) = refused else {
                    return Err(CatalogResolutionError::failed(
                        "missing native selector yielded a selection",
                    ));
                };
                return Ok(ConnectorQueryRelationMaterialization::SelectionRefused(
                    fact,
                ));
            }
            Err(error) => return Err(CatalogResolutionError::from_connector(error)),
        };
        let table = create_prepared_table(metadata.as_ref(), prepared, context)
            .map_err(CatalogResolutionError::from_connector)?;
        if id <= 0
            || table.identity != *identity
            || matches!(selection,Selection::SnapshotId(n) if *n!=id)
        {
            return Err(CatalogResolutionError::failed(
                "native history changed the requested identity",
            ));
        }
        if history.iter().any(|((name, _), (prior, known))| {
            name == &key.0 && *prior == id && known.table != table.table
        }) {
            return Err(CatalogResolutionError::from_connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "distinct historical inputs share the same statement snapshot key",
            )));
        }
        history.insert(key, (id, table.clone()));
        (id, table)
    };
    match need
        .resolve_native_history(Some(id))
        .map_err(|e| CatalogResolutionError::failed(e.to_string()))?
    {
        CatalogTimeTravelResolution::Selected(choice) => {
            finish_table(table, held.planning_pin.clone(), Some(choice), identity)
        }
        CatalogTimeTravelResolution::Rejected(fact) => Ok(
            ConnectorQueryRelationMaterialization::SelectionRefused(fact),
        ),
    }
}

#[derive(Default)]
pub struct StatementRelationObservations {
    historical: HistoricalInputs,
    inputs: std::collections::HashMap<
        novarocks_query::preparation::bindings::QueryTableBindingKey,
        ConnectorTableMetadata,
    >,
    names: std::collections::HashMap<
        ObservedName,
        CatalogResolutionResult<StatementRelationObservation>,
    >,
    objects: std::collections::HashMap<
        (CatalogName, ConnectorSemanticFact, Subject),
        Arc<HeldTableObservation>,
    >,
}

impl novarocks_query::preparation::bindings::ExternalViews for StatementRelationObservations {
    type Snapshot = Vec<(ObservedName, ConnectorQueryViewMaterialization)>;
    fn frozen_views(&self) -> Self::Snapshot {
        self.names
            .iter()
            .filter_map(|(key, observed)| match observed {
                Ok(StatementRelationObservation::View(view)) => Some((key.clone(), view.clone())),
                _ => None,
            })
            .collect()
    }

    fn retain_frozen_views(&mut self, views: &Self::Snapshot) {
        for (key, view) in views {
            self.names
                .entry(key.clone())
                .or_insert_with(|| Ok(StatementRelationObservation::View(view.clone())));
        }
    }
}
/// Look up an existing statement observation without admitting a new name.
/// A versioned-only read also records this key.
pub async fn held_table_observation(
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        impl Default,
    >,
    key: &novarocks_query::preparation::bindings::QueryTableBindingKey,
    context: &ConnectorRequestContext,
) -> CatalogResolutionResult<Arc<HeldTableObservation>> {
    bindings
        .observed_relations
        .lock()
        .await
        .table(&(key.clone(), access_subject(context)))
}

/// Resolve an already published base-table dependency without authorizing a
/// scan. Reuse the statement observation even when SQL selected another ref.
pub async fn observe_dependency_table(
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        impl Default,
    >,
    pin: &ConnectorControlPlanningPin,
    identity: ConnectorTableIdentity,
    context: ConnectorRequestContext,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<Option<Arc<HeldTableObservation>>> {
    let key = novarocks_query::preparation::bindings::QueryTableBindingKey::strict_base(
        identity.catalog_name.as_str(),
        &identity.namespace,
        &identity.table,
    );
    let mut state = bindings.observed_relations.lock().await;
    let key = (key, access_subject(&context));
    let observed = if let Some(held) = state.names.get(&key) {
        held.clone()?
    } else {
        bindings
            .require_catalog_observation_allowed()
            .map_err(CatalogResolutionError::failed)?;
        let metadata = observe_table_input(
            pin,
            &identity,
            &context,
            state.inputs.contains_key(&key.0),
            io,
        )
        .await;
        let original = match metadata {
            Err(e) if e.kind() == ConnectorErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(CatalogResolutionError::from_connector(e)),
            Ok(m) if m.identity == identity => m,
            Ok(_) => {
                return Err(CatalogResolutionError::failed(
                    "Observed policy dependency has a different identity",
                ));
            }
        };
        let held = state.remember_table(original, pin.clone(), context)?;
        state.names.insert(key, Ok(held.clone()));
        held
    };
    Ok(match observed {
        StatementRelationObservation::Table(held) => Some(held),
        StatementRelationObservation::View(_) => None,
    })
}

impl StatementRelationObservations {
    fn table(&self, key: &ObservedName) -> CatalogResolutionResult<Arc<HeldTableObservation>> {
        match self.names.get(key) {
            Some(Ok(StatementRelationObservation::Table(held))) => Ok(held.clone()),
            Some(Err(error)) => Err(error.clone()),
            _ => Err(CatalogResolutionError::failed(
                "statement has no original base table observation for this relation",
            )),
        }
    }

    fn remember_table(
        &mut self,
        original: ConnectorTableMetadata,
        planning_pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> CatalogResolutionResult<StatementRelationObservation> {
        let control = planning_pin.binding();
        let identity = match control
            .metadata()
            .exact_semantic_revision(&original.table, ConnectorReadSelector::Current)
        {
            Ok(revision)
                if revision.object_identity().connector()
                    == &control.descriptor().connector_name =>
            {
                Some((
                    original.identity.catalog_name.clone(),
                    revision.object_identity().clone(),
                    access_subject(&context),
                ))
            }
            Ok(_) => {
                return Err(CatalogResolutionError::failed(
                    "table observation returned a semantic identity from another connector",
                ));
            }
            Err(error) if error.kind() == ConnectorErrorKind::Unsupported => None,
            Err(error) => return Err(CatalogResolutionError::from_connector(error)),
        };
        let name = novarocks_query::preparation::bindings::QueryTableBindingKey::strict_base(
            original.identity.catalog_name.as_str(),
            &original.identity.namespace,
            &original.identity.table,
        );
        let (original, authorized) = match self.inputs.get(&name) {
            Some(first) => {
                use crate::connector::schema_creation as schema;
                let current = schema::with_schema_creation(&context, |creation| {
                    control
                        .metadata()
                        .bind_observed_input(first, &original, None, &context, creation)
                })
                .map_err(schema::connector_schema_error)
                .map_err(CatalogResolutionError::from_connector)?;
                (current, Some(original))
            }
            None => {
                self.inputs.insert(name, original.clone());
                (original, None)
            }
        };
        let hold = || {
            Arc::new(HeldTableObservation {
                original,
                authorized,
                planning_pin,
                context,
                complete: tokio::sync::OnceCell::new(),
            })
        };
        let held = match identity {
            Some(identity) => self.objects.entry(identity).or_insert_with(hold).clone(),
            None => hold(),
        };
        Ok(StatementRelationObservation::Table(held))
    }
}

#[derive(Clone, Copy)]
pub enum StatementCatalogIo<'a> {
    Async,
    Governed(&'a dyn RelationIo),
}

pub async fn load_statement_relation(
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        impl Default,
    >,
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
    complete_first: bool,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    use novarocks_query::preparation::bindings::QueryTableBindingKey;
    let relation = need.relation();
    let key =
        QueryTableBindingKey::strict_base(&relation.catalog, &relation.namespace, &relation.table);
    let mut state = bindings.observed_relations.lock().await;
    let context = novarocks_query::preparation::bindings::for_subject(&context, need.subject());
    let complete_first = complete_first || state.inputs.contains_key(&key);
    let key = (key, need.subject().clone());
    let observation = if let Some(observed) = state.names.get(&key) {
        observed.clone()
    } else {
        bindings
            .require_catalog_observation_allowed()
            .map_err(CatalogResolutionError::failed)?;
        let held_mutation = bindings
            .resolved_for(&key.0, &key.1)
            .and_then(Result::ok)
            .map(|id| bindings.binding(id))
            .transpose()
            .map_err(CatalogResolutionError::failed)?
            .and_then(|binding| {
                let original = binding.source_metadata.clone()?;
                let pin = binding.admission.exact_planning_pin().ok()?.clone();
                Some((original, pin))
            });
        let observed = match held_mutation {
            Some((original, pin)) => {
                let context =
                    novarocks_query::preparation::request::context_for_planning_pin_typed(
                        &pin, context,
                    )
                    .map_err(CatalogResolutionError::from_connector)?;
                state.remember_table(original, pin, context)
            }
            None => {
                capture_statement_relation(
                    &mut state,
                    controls,
                    context.clone(),
                    need,
                    complete_first,
                    io,
                )
                .await
            }
        };
        if observed
            .as_ref()
            .err()
            .is_none_or(CatalogResolutionError::is_object_outcome)
        {
            state.names.insert(key, observed.clone());
        }
        observed
    }?;
    match observation {
        StatementRelationObservation::Table(held)
            if need.version().is_some()
                && held
                    .planning_pin
                    .binding()
                    .metadata()
                    .supports_native_history() =>
        {
            bindings
                .require_catalog_observation_allowed()
                .map_err(CatalogResolutionError::failed)?;
            project_native_history(&held, need, &mut state.historical, io).await
        }
        StatementRelationObservation::Table(held) => held.project(bindings, need, io).await,
        StatementRelationObservation::View(view) if need.version().is_none() => {
            Ok(ConnectorQueryRelationMaterialization::View(view))
        }
        StatementRelationObservation::View(_) => {
            Err(CatalogResolutionError::from_connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "A view cannot be read at a historical table snapshot",
            )))
        }
    }
}

/// Capture the public object under the original catalog planning pin. A
/// metadata-only operation need not read its storage pointer.
pub async fn observe_public_view(
    planning: &ConnectorControlPlanningPin,
    identity: ConnectorViewIdentity,
    context: ConnectorRequestContext,
    io: Option<&dyn RelationIo>,
) -> Result<Option<ConnectorCurrentView>, ConnectorError> {
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(planning, context)?;
    context.original_operation_control().check_active()?;
    if identity.catalog_name != planning.binding().descriptor().catalog_name {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "view observation uses another catalog planning pin",
        ));
    }
    let capability = planning.binding().view_metadata().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "catalog has no view metadata",
        )
    })?;
    let request = ConnectorViewRequest {
        view: identity.clone(),
        context,
    };
    let observed = match io {
        Some(io) => io.current_view(planning, request).await?,
        None => capability.current_view(request).await?,
    };
    if observed.as_ref().is_some_and(|view| {
        view.identity != identity || matches!(view.kind, ConnectorObjectKind::Table)
    }) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "view observation returned a different object name or kind",
        ));
    }
    Ok(observed)
}

// A second reader must be able to validate the frozen snapshot even when
// the catalog head has advanced. A refs-only listing may omit that snapshot.
async fn observe_table_input(
    planning_pin: &ConnectorControlPlanningPin,
    identity: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
    complete_first: bool,
    io: StatementCatalogIo<'_>,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    use crate::connector::schema_creation as schema;
    let metadata = planning_pin.binding().metadata();
    let request = ConnectorTableRequest {
        table: identity.clone(),
        resolution: ConnectorTableResolution::StrictBaseTable,
        context: context.clone(),
    };
    match (io, complete_first) {
        (StatementCatalogIo::Governed(io), true) => {
            io.source_table_metadata(
                planning_pin,
                context.clone(),
                &identity.namespace,
                &identity.table,
            )
            .await
        }
        (StatementCatalogIo::Governed(io), false) => {
            io.metadata(
                planning_pin,
                context.clone(),
                &identity.namespace,
                &identity.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await
        }
        (StatementCatalogIo::Async, true) => {
            schema::load_coordinator_source_table_async(metadata.as_ref(), request).await
        }
        (StatementCatalogIo::Async, false) => {
            schema::load_coordinator_table_async(metadata.as_ref(), request).await
        }
    }
}

async fn capture_statement_relation(
    state: &mut StatementRelationObservations,
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
    complete_first: bool,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<StatementRelationObservation> {
    use crate::connector::schema_creation as schema;
    let (planning_pin, identity, context) = begin(controls, context, need)?;
    let loaded = observe_table_input(&planning_pin, &identity, &context, complete_first, io).await;
    match loaded {
        Ok(original) if original.identity == identity => {
            state.remember_table(original, planning_pin, context)
        }
        Ok(_) => Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "Original table observation returned another name",
        ))),
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            let Some(capability) = planning_pin.binding().view_metadata() else {
                return Err(classify_missing_statement_relation(
                    need,
                    io,
                    &planning_pin,
                    &identity,
                    &context,
                    error,
                )
                .await);
            };
            let request = ConnectorViewIdentity {
                catalog_name: identity.catalog_name.clone(),
                namespace: identity.namespace.clone(),
                view: identity.table.clone(),
            };
            let gate = match io {
                StatementCatalogIo::Governed(io) => Some(io),
                _ => None,
            };
            match observe_public_view(&planning_pin, request, context.clone(), gate).await {
                Ok(Some(current)) => {
                    return project_current_view(current, planning_pin, &identity)
                        .map(StatementRelationObservation::View);
                }
                Ok(None) => {
                    return Err(classify_missing_statement_relation(
                        need,
                        io,
                        &planning_pin,
                        &identity,
                        &context,
                        error,
                    )
                    .await);
                }
                // Connectors with only the ordinary view preparation capability keep it.
                Err(error) if error.kind() == ConnectorErrorKind::Unsupported => {}
                Err(error) => {
                    return Err(classify_missing_statement_relation(
                        need,
                        io,
                        &planning_pin,
                        &identity,
                        &context,
                        error,
                    )
                    .await);
                }
            }
            let value = match io {
                StatementCatalogIo::Governed(io) => {
                    io.view_metadata(&planning_pin, identity.clone(), context.clone())
                        .await
                }
                StatementCatalogIo::Async => {
                    let request = ConnectorViewRequest {
                        view: ConnectorViewIdentity {
                            catalog_name: identity.catalog_name.clone(),
                            namespace: identity.namespace.clone(),
                            view: identity.table.clone(),
                        },
                        context: context.clone(),
                    };
                    schema::load_coordinator_view_async(capability.as_ref(), request).await
                }
            };
            match value {
                Ok(value) => project_view(value, planning_pin, &identity)
                    .map(StatementRelationObservation::View),
                Err(error) => Err(classify_missing_statement_relation(
                    need,
                    io,
                    &planning_pin,
                    &identity,
                    &context,
                    error,
                )
                .await),
            }
        }
        Err(error) => Err(super::connector_table_resolution_error(
            error,
            &identity.namespace,
            &identity.table,
        )),
    }
}

/// Only a failed ordinary table and view lookup needs a namespace check.
/// Carry it out with the already-admitted connector generation and context.
async fn classify_missing_statement_relation(
    need: &CatalogRelationNeed,
    io: StatementCatalogIo<'_>,
    pin: &ConnectorControlPlanningPin,
    identity: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
    error: ConnectorError,
) -> CatalogResolutionError {
    // Historical selectors and governed MV preparation own their own diagnostics.
    if error.kind() != ConnectorErrorKind::NotFound
        || need.version().is_some()
        || matches!(io, StatementCatalogIo::Governed(_))
    {
        return super::connector_table_resolution_error(
            error,
            &identity.namespace,
            &identity.table,
        );
    }

    let metadata = pin.binding().metadata();
    let request = ConnectorNamespaceRequest {
        namespace: ConnectorNamespaceIdentity {
            catalog_name: identity.catalog_name.clone(),
            namespace: Arc::clone(&identity.namespace),
        },
        context: context.clone(),
    };
    if let Err(error) =
        novarocks_query::preparation::request::validate_request_context_typed(context)
    {
        return CatalogResolutionError::from_connector(error);
    }
    match metadata
        .namespace_exists_async(request)
        .await
        .and_then(|exists| {
            novarocks_query::preparation::request::validate_request_context_typed(context)?;
            Ok(exists)
        }) {
        Ok(true) => {
            super::connector_table_resolution_error(error, &identity.namespace, &identity.table)
        }
        Ok(false) => CatalogResolutionError::missing_with_kind(
            CatalogRelationMissingKind::Schema,
            format!("unknown database: {}", identity.namespace),
        ),
        Err(error) => CatalogResolutionError::from_connector(error),
    }
}

impl HeldTableObservation {
    pub fn original(&self) -> &ConnectorTableMetadata {
        &self.original
    }

    /// Current projection, including any same-version history already obtained.
    pub fn current(&self) -> &ConnectorTableMetadata {
        self.complete.get().unwrap_or(&self.original)
    }

    pub async fn complete(
        &self,
        bindings: &novarocks_query::preparation::bindings::BindingScope<
            crate::query_bindings::StatementCatalog,
            impl Default,
        >,
        io: StatementCatalogIo<'_>,
    ) -> CatalogResolutionResult<&ConnectorTableMetadata> {
        use novarocks_query::preparation::bindings::QueryTableBindingKey;
        // Serialize new I/O with sealing and ordinary relation capture.
        let state = bindings.observed_relations.lock().await;
        let identity = &self.original.identity;
        let key = QueryTableBindingKey::strict_base(
            identity.catalog_name.as_str(),
            &identity.namespace,
            &identity.table,
        );
        if !std::ptr::eq(
            self,
            state.table(&(key, access_subject(&self.context)))?.as_ref(),
        ) {
            return Err(CatalogResolutionError::failed(
                "table observation belongs to another statement",
            ));
        }
        self.complete_locked(bindings, io).await
    }

    async fn complete_locked(
        &self,
        bindings: &novarocks_query::preparation::bindings::BindingScope<
            crate::query_bindings::StatementCatalog,
            impl Default,
        >,
        io: StatementCatalogIo<'_>,
    ) -> CatalogResolutionResult<&ConnectorTableMetadata> {
        let metadata = self.planning_pin.binding().metadata();
        let context = &self.context;
        self.complete
            .get_or_try_init(|| async {
                bindings
                    .require_catalog_observation_allowed()
                    .map_err(CatalogResolutionError::failed)?;
                let prepared = match io {
                    StatementCatalogIo::Governed(io) => {
                        io.complete_table_observation(
                            &self.planning_pin,
                            &self.original,
                            context.clone(),
                        )
                        .await
                    }
                    StatementCatalogIo::Async => {
                        metadata
                            .complete_table_observation(&self.original, context.clone())
                            .await
                    }
                }
                .map_err(CatalogResolutionError::from_connector)?;
                create_prepared_table(metadata.as_ref(), prepared, context)
                    .map_err(CatalogResolutionError::from_connector)
            })
            .await
    }

    async fn project(
        &self,
        bindings: &novarocks_query::preparation::bindings::BindingScope<
            crate::query_bindings::StatementCatalog,
            impl Default,
        >,
        need: &CatalogRelationNeed,
        io: StatementCatalogIo<'_>,
    ) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
        use crate::connector::schema_creation as schema;
        let identity = &self.original.identity;
        if need.version().is_none() {
            return finish_table(
                self.original.clone(),
                self.planning_pin.clone(),
                None,
                identity,
            );
        }
        let context = &self.context;
        let metadata = self.planning_pin.binding().metadata();
        let mut observed = self.current();
        let (references, complete) = metadata
            .observed_read_references(observed, context)
            .map_err(CatalogResolutionError::from_connector)?;
        let mut selection = project_reference(need, &references)?;
        let is_timestamp = need.version().is_some_and(|period| {
            period.range_type == novarocks_sql_parser::ast::QueryPeriodRangeType::Timestamp
        });
        let covered = matches!(&selection, CatalogTimeTravelResolution::Selected(binding)
            if references.snapshot_ids().binary_search(&binding.snapshot_id()).is_ok())
            && !is_timestamp;
        if !complete && !covered {
            observed = self.complete_locked(bindings, io).await?;
            let (references, _) = metadata
                .observed_read_references(observed, context)
                .map_err(CatalogResolutionError::from_connector)?;
            selection = project_reference(need, &references)?;
        }
        let selection = match selection {
            CatalogTimeTravelResolution::Selected(selection) => selection,
            CatalogTimeTravelResolution::Rejected(fact) => {
                return Ok(ConnectorQueryRelationMaterialization::SelectionRefused(
                    fact,
                ));
            }
        };
        if let Some(authorized) = &self.authorized {
            let (available, _) = metadata
                .observed_read_references(authorized, context)
                .map_err(CatalogResolutionError::from_connector)?;
            if available
                .snapshot_ids()
                .binary_search(&selection.snapshot_id())
                .is_err()
            {
                return Err(CatalogResolutionError::failed(
                    "The selected snapshot is unavailable for this reader",
                ));
            }
        }
        let projected = schema::with_schema_creation(context, |creation| {
            metadata.create_observed_snapshot(observed, selection.snapshot_id(), context, creation)
        })
        .map_err(schema::connector_schema_error)
        .map_err(CatalogResolutionError::from_connector)?;
        finish_table(
            projected,
            self.planning_pin.clone(),
            Some(selection),
            identity,
        )
    }
}

fn create_prepared_table(
    metadata: &dyn ConnectorMetadata,
    prepared: ConnectorTablePreparation,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    use crate::connector::schema_creation as schema;
    schema::with_schema_creation(context, |creation| {
        metadata.create_prepared_table(prepared, creation)
    })
    .map_err(schema::connector_schema_error)
}

pub fn begin(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<(
    ConnectorControlPlanningPin,
    ConnectorTableIdentity,
    ConnectorRequestContext,
)> {
    if !matches!(
        need.target(),
        novarocks_sql::compiler::CatalogLookupTarget::Table { .. }
    ) {
        return Err(CatalogResolutionError::failed(
            "ordinary relation loader cannot answer a metadata target",
        ));
    }
    let relation = need.relation();
    let planning_pin = crate::connector::metadata_binding_typed(controls, &relation.catalog)
        .map_err(CatalogResolutionError::from_connector)?;
    let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
        &planning_pin,
        context,
    )
    .map_err(CatalogResolutionError::from_connector)?;
    context
        .original_operation_control()
        .check_active()
        .map_err(CatalogResolutionError::from_connector)?;
    let identity = ConnectorTableIdentity {
        catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
        namespace: relation.namespace.as_str().into(),
        table: relation.table.as_str().into(),
    };
    Ok((planning_pin, identity, context))
}

pub fn project_reference(
    need: &CatalogRelationNeed,
    references: &ConnectorReadReferenceFacts,
) -> CatalogResolutionResult<CatalogTimeTravelResolution> {
    let facts = project_iceberg_ref_metadata(references).map_err(CatalogResolutionError::failed)?;
    need.resolve_time_travel(&facts)
        .map_err(|error| CatalogResolutionError::failed(error.to_string()))
}

fn project_current_view(
    current: ConnectorCurrentView,
    planning_pin: ConnectorControlPlanningPin,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryViewMaterialization> {
    let value = current
        .metadata
        .clone()
        .map_err(CatalogResolutionError::from_connector)?;
    let mut projected = project_view(value, planning_pin, expected)?;
    Arc::make_mut(&mut projected.definition).materialized = matches!(
        &current.kind,
        novarocks_connector_types::ConnectorObjectKind::MaterializedView { .. }
    );
    projected.current = Some(Arc::new(current));
    Ok(projected)
}

/// Observe an indexed public name through the same memo used by named relations.
pub async fn load_statement_public_view(
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        impl Default,
    >,
    planning: &ConnectorControlPlanningPin,
    identity: &ConnectorViewIdentity,
    context: ConnectorRequestContext,
) -> CatalogResolutionResult<Option<ConnectorQueryViewMaterialization>> {
    use novarocks_query::preparation::bindings::QueryTableBindingKey;
    let key = QueryTableBindingKey::strict_base(
        identity.catalog_name.as_str(),
        &identity.namespace,
        &identity.view,
    );
    let mut state = bindings.observed_relations.lock().await;
    let key = (key, access_subject(&context));
    if let Some(original) = state.names.get(&key) {
        return match original.clone() {
            Ok(StatementRelationObservation::View(view)) => Ok(Some(view)),
            Ok(StatementRelationObservation::Table(_)) => Ok(None),
            Err(error) => Err(error),
        };
    }
    bindings
        .require_catalog_observation_allowed()
        .map_err(CatalogResolutionError::failed)?;
    let Some(view) = observe_public_view(planning, identity.clone(), context, None)
        .await
        .map_err(CatalogResolutionError::from_connector)?
    else {
        return Ok(None);
    };
    let expected = ConnectorTableIdentity {
        catalog_name: identity.catalog_name.clone(),
        namespace: identity.namespace.clone(),
        table: identity.view.clone(),
    };
    let observed = project_current_view(view, planning.clone(), &expected)?;
    state.names.insert(
        key,
        Ok(StatementRelationObservation::View(observed.clone())),
    );
    Ok(Some(observed))
}

pub fn project_view(
    value: ConnectorViewMetadataValue,
    planning_pin: ConnectorControlPlanningPin,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryViewMaterialization> {
    let dialect = match value.definition.dialect {
        ConnectorViewDialect::Trino => SqlViewDialect::Trino,
    };
    if value.identity.catalog_name != expected.catalog_name
        || value.identity.namespace != expected.namespace
        || value.identity.view != expected.table
    {
        return Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "view observation returned another relation identity",
        )));
    }
    // A standard view without a default catalog resolves within its storing catalog.
    let default_catalog = value
        .definition
        .default_catalog
        .clone()
        .unwrap_or_else(|| expected.catalog_name.as_str().into());
    let definition = Arc::new(SqlViewDefinition {
        materialized: false,
        execution_mode: value.execution_mode,
        identity: novarocks_catalog_types::naming::TableIdentity::new(
            expected.catalog_name.as_str(),
            expected.namespace.as_ref(),
            expected.table.as_ref(),
        ),
        origin: value
            .iceberg_version
            .map_or(SqlViewOrigin::External, |original| SqlViewOrigin::Iceberg {
                uuid: original.uuid,
                version_id: original.version_id,
            }),
        dialect,
        version: value.version,
        raw_sql: value.definition.raw_sql,
        default_catalog,
        default_database: value.definition.default_namespace,
        columns: value
            .definition
            .columns
            .iter()
            .map(|column| SqlViewColumn {
                name: column.name.clone(),
                value_type: column.value_type.clone(),
            })
            .collect(),
    });
    definition.validate().map_err(|error| {
        CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            error,
        ))
    })?;
    Ok(ConnectorQueryViewMaterialization {
        definition,
        current: None,
        planning_pin,
    })
}

pub fn project_derived_view(
    table: novarocks_sql::planning::catalog::ResolvedAnalyzerTable,
    binding: novarocks_sql::binding::SqlTableBindingId,
    view: &ConnectorDerivedView,
) -> CatalogResolutionResult<novarocks_sql::planning::catalog::ResolvedAnalyzerTable> {
    view.definition
        .validate_output_declaration()
        .map_err(CatalogResolutionError::failed)?;
    let identity = novarocks_sql::planning::catalog::materialization_identity_facts(&table);
    let ConnectorViewDialect::Trino = view.definition.dialect;
    if view.definition.default_catalog.as_deref() != Some(identity.catalog())
        || view.definition.default_namespace.as_ref() != identity.namespace()
    {
        return Err(CatalogResolutionError::failed(
            "connector derived view context differs from its source binding",
        ));
    }
    novarocks_sql::planning::catalog::bind_derived_metadata_view(
        table,
        binding,
        &view.name,
        view.definition.raw_sql.clone(),
        view.definition
            .columns
            .iter()
            .map(|column| SqlViewColumn {
                name: column.name.clone(),
                value_type: column.value_type.clone(),
            })
            .collect(),
    )
    .map_err(CatalogResolutionError::failed)
}

pub fn finish_table(
    metadata: ConnectorTableMetadata,
    planning_pin: ConnectorControlPlanningPin,
    selection: Option<SqlTimeTravelSnapshotBindingFacts>,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    if &metadata.identity != expected {
        return Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "table observation returned another relation identity",
        )));
    }
    let resolution = selection
        .as_ref()
        .map_or(ConnectorTableResolution::StrictBaseTable, |binding| {
            ConnectorTableResolution::HistoricalSnapshot(binding.snapshot_id())
        });
    let materialization =
        super::connector_table_materialization_for_resolution(metadata, planning_pin, resolution)
            .map_err(CatalogResolutionError::failed)?;
    Ok(ConnectorQueryRelationMaterialization::Table {
        materialization: Box::new(materialization),
        selection,
    })
}

/// Runs catalog observations on the caller's existing governed I/O operation.
#[async_trait::async_trait]
pub trait RelationIo: Send + Sync {
    async fn metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
        resolution: ConnectorTableResolution,
    ) -> Result<ConnectorTableMetadata, ConnectorError>;
    async fn source_table_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
        namespace: &str,
        table: &str,
    ) -> Result<ConnectorTableMetadata, ConnectorError>;
    async fn current_view(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        request: novarocks_connector_api::connector::ConnectorViewRequest,
    ) -> Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError>;
    async fn view_metadata(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        identity: ConnectorTableIdentity,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError>;
    async fn complete_table_observation(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
        original: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorTablePreparation, ConnectorError>;
}
