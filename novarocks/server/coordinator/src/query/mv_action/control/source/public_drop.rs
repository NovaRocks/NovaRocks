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

use super::*;
use novarocks_connector_api::connector::{
    ConnectorDocumentStorage, ConnectorMaterializedViewMutation, ConnectorMvTablePurgeCondition,
    ConnectorTableRequest, ConnectorTableResolution, ConnectorViewRequest,
    MV_RESULT_DOCUMENT_OWNER,
};
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorObjectKind, ConnectorViewIdentity, DropPolicy,
};
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorTableIdentity, ConnectorTableObjectId,
};
use novarocks_mv::persistence::{
    aggregate_state::AggregateStateBinding, keyed_documents::decode_view_keyed_versions,
};

pub(super) struct PublicDrop {
    view: ConnectorCurrentView,
    storage: Option<PublicDropStorage>,
}

pub(crate) struct PublicDropStorage {
    pub(crate) result: ConnectorTableIdentity,
    pub(crate) object: ConnectorTableObjectId,
    pub(crate) condition: ConnectorMvTablePurgeCondition,
    aggregate_state: Option<AggregateStateBinding>,
}

pub(super) fn drop_mv_not_found(
    target: &MvTarget,
    kind: Option<ConnectorObjectKind>,
) -> MvProviderFailure {
    use novarocks_failure_types::connector_reason::CatalogDdlFailure;
    let name = format!(
        "{}.{}.{}",
        target.catalog().expect("resolved DROP catalog"),
        target.namespace(),
        target.name()
    );
    let message = format!("Materialized view '{name}' does not exist");
    let message = match kind {
        Some(ConnectorObjectKind::Table) => {
            format!("{message}, but a table with that name exists. Did you mean DROP TABLE {name}?")
        }
        Some(ConnectorObjectKind::View) => {
            format!("{message}, but a view with that name exists. Did you mean DROP VIEW {name}?")
        }
        None => message,
        Some(ConnectorObjectKind::MaterializedView { .. }) => {
            unreachable!("the DROP target is a materialized view")
        }
    };
    ddl_failure(CatalogDdlFailure::DropMaterializedViewNotFound(message))
}

impl ControlSource {
    pub(super) async fn prepare_public_drop(
        &self,
        body: &mut Body,
        entrance: &ManagementEntrance,
        planning: &ConnectorControlPlanningPin,
        if_exists: bool,
    ) -> Result<(), MvProviderFailure> {
        use novarocks_mv::management::PublicMvMutationKey;
        let identity = ConnectorViewIdentity {
            instance_id: planning.binding().descriptor().instance_id.clone(),
            namespace: self.target.namespace().into(),
            view: self.target.name().into(),
        };
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(
                    [PublicMvMutationKey::Name(identity.clone())],
                    self.cancelled_or_refused(body.cancel.clone()),
                )
                .await
                .map_err(|error| shared(SharedFailureCause::new(error)))?,
        );
        self.check_business_refusal()?;
        let context =
            crate::connector::context_for_planning_pin_typed(planning, body.context.clone())
                .map_err(connector)?;
        let mut current = None;
        if let Some(capability) = planning.binding().view_metadata()
            && capability
                .view_capabilities(context.clone())
                .await
                .map_err(connector)?
                .load
        {
            current = capability
                .current_view(ConnectorViewRequest {
                    view: identity.clone(),
                    context: context.clone(),
                })
                .await
                .map_err(connector)?;
        }
        let Some(view) = current else {
            let table = ConnectorTableIdentity {
                instance_id: identity.instance_id,
                namespace: identity.namespace,
                table: identity.view,
            };
            return match crate::connector::schema_creation::load_coordinator_table_async(
                planning.binding().metadata().as_ref(),
                ConnectorTableRequest {
                    table,
                    context,
                    resolution: ConnectorTableResolution::StrictBaseTable,
                },
            )
            .await
            {
                Ok(_) => Err(drop_mv_not_found(
                    &self.target,
                    Some(ConnectorObjectKind::Table),
                )),
                Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
                    self.check_business_refusal()?;
                    if if_exists {
                        body.public_noop = true;
                        Ok(())
                    } else {
                        Err(drop_mv_not_found(&self.target, None))
                    }
                }
                Err(error) => Err(connector(error)),
            };
        };
        if !matches!(view.kind, ConnectorObjectKind::MaterializedView { .. }) {
            return Err(drop_mv_not_found(&self.target, Some(view.kind)));
        }
        let catalog = planning
            .binding()
            .catalog_handle()
            .map_err(connector)?
            .clone();
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(
                    [PublicMvMutationKey::View {
                        catalog,
                        uuid: view.version.uuid,
                    }],
                    self.cancelled_or_refused(body.cancel.clone()),
                )
                .await
                .map_err(|error| shared(SharedFailureCause::new(error)))?,
        );
        self.check_business_refusal()?;
        let storage = match observed_drop_storage(planning, &view, context).await {
            Ok(storage) => storage,
            Err(error) => {
                tracing::warn!(view = ?view.identity, %error, "MV DROP could not identify its private storage");
                None
            }
        };
        body.operation = Some(ConnectorCatalogMutationOperation::MaterializedView(
            ConnectorMaterializedViewMutation::Drop {
                view: identity,
                expected_uuid: view.version.uuid,
                policy: if if_exists {
                    DropPolicy::NoOpIfMissing
                } else {
                    DropPolicy::FailIfMissing
                },
            },
        ));
        body.public_drop = Some(PublicDrop { view, storage });
        self.check_business_refusal()
    }

    pub(super) async fn retire_public_drop_storage(&self, body: &Body) {
        let drop = body.public_drop.as_ref().expect("exact public DROP");
        let Some(storage) = &drop.storage else {
            return;
        };
        let planning = body.planning.as_ref().expect("exact public DROP pin");
        let context = self
            .call
            .receiving
            .observation()
            .finalization_context()
            .and_then(|context| context.as_ref().ok())
            .cloned()
            .unwrap_or_else(|| body.context.clone().after_external_effect());
        let permission =
            public_name_no_longer_owns_storage(planning, &drop.view, context.clone()).await;
        match permission {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                tracing::warn!(view = ?drop.view.identity, detail = %error.message(), "MV DROP could not verify the public name before private cleanup");
                return;
            }
        }
        if self.requests.selected() {
            let readiness = body
                .input
                .ports
                .readiness()
                .in_requests(self.requests.clone());
            if let Err(error) = readiness
                .retire_storage_projection(
                    self.operation,
                    &storage.result,
                    &storage.object,
                    Some(drop.view.version.uuid),
                )
                .await
            {
                tracing::warn!(table = ?storage.result, %error, "MV DROP could not retire its storage projection");
            }
        }
        let documents = match planning.derive_document_storage_lease() {
            Ok(documents) => documents,
            Err(error) => {
                tracing::warn!(table = ?storage.result, %error, "MV DROP could not prepare private storage cleanup");
                return;
            }
        };
        let aggregate = match public_drop_aggregate(&documents, storage, &context).await {
            Ok(aggregate) => aggregate,
            Err(error) => {
                tracing::warn!(table = ?storage.result, detail = %error.message(), "MV DROP could not identify its original aggregate storage");
                None
            }
        };
        for (call, table, object, condition) in std::iter::once((
            &self.result_purge,
            storage.result.clone(),
            storage.object.clone(),
            storage.condition.clone(),
        ))
        .chain(
            aggregate
                .map(|(table, object, condition)| (&self.state_drop, table, object, condition)),
        ) {
            if let Err(error) = exact_purge(
                call,
                planning,
                &documents,
                table.clone(),
                object.clone(),
                condition,
                context.clone(),
            )
            .await
            {
                tracing::warn!(?table, ?object, outcome = ?error.kind(), detail = %error.message(), "MV DROP private storage cleanup failed");
            }
        }
    }
}

pub(crate) async fn observed_drop_storage(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<Option<PublicDropStorage>, novarocks_mv::persistence::documents::MvDocumentError> {
    use crate::catalog_application::query_catalog::relation::{
        NamedViewStorage, observe_public_view_storage,
    };
    let storage = observe_public_view_storage(planning, public, context.clone(), None).await?;
    match storage {
        NamedViewStorage::Foreign(table) => {
            let observed = planning
                .derive_document_storage_lease()?
                .project_keyed_documents_from_observed(&table, context)?;
            Ok(Some(PublicDropStorage {
                result: observed.table,
                object: observed.object_id,
                condition: ConnectorMvTablePurgeCondition::ForeignResult,
                aggregate_state: None,
            }))
        }
        NamedViewStorage::Managed { documents, .. } => {
            let Some(root) = documents
                .roots
                .get(MV_RESULT_DOCUMENT_OWNER)
                .filter(|root| !root.dangling)
            else {
                return Ok(None);
            };
            let (_, versions) = decode_view_keyed_versions(&documents, root.identity)?;
            let Some(view) = versions.binding_document.view else {
                return Ok(None);
            };
            if view
                .view_uuid
                .is_some_and(|uuid| uuid != public.version.uuid)
            {
                return Ok(None);
            }
            Ok(Some(PublicDropStorage {
                result: documents.table,
                object: documents.object_id,
                condition: ConnectorMvTablePurgeCondition::ManagedResult(root.identity),
                aggregate_state: versions.binding_document.aggregate_state,
            }))
        }
        NamedViewStorage::OrdinaryView | NamedViewStorage::CannotResolve => Ok(None),
    }
}

pub(crate) async fn public_name_no_longer_owns_storage(
    planning: &ConnectorControlPlanningPin,
    public: &ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<bool, MvProviderFailure> {
    let current = crate::catalog_application::query_catalog::relation::observe_public_view(
        planning,
        public.identity.clone(),
        context,
        None,
    )
    .await
    .map_err(connector)?;
    Ok(current.is_none_or(|current| current.version.uuid != public.version.uuid))
}

pub(crate) async fn public_drop_aggregate(
    documents: &ConnectorDocumentStorage,
    storage: &PublicDropStorage,
    context: &ConnectorRequestContext,
) -> Result<
    Option<(
        ConnectorTableIdentity,
        ConnectorTableObjectId,
        ConnectorMvTablePurgeCondition,
    )>,
    MvProviderFailure,
> {
    use novarocks_connector_api::connector::{
        AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT, ConnectorSlotName,
        KeyedDocumentReadError, aggregate_state_storage_owner,
    };
    use novarocks_connector_types::ConnectorTableObjectBindingFailure;
    let Some(state) = &storage.aggregate_state else {
        return Ok(None);
    };
    let table = state.state_table(&storage.result);
    let object = ConnectorTableObjectId::try_new(bytes::Bytes::from(state.table_uuid.to_string()))
        .map_err(connector)?;
    let observed = match documents
        .observe_keyed_documents_async(crate::mv::domain::staged_create::keyed_request(
            documents,
            table.clone(),
            object.clone(),
            context.clone(),
        ))
        .await
    {
        Ok(observed) => observed,
        Err(KeyedDocumentReadError::Invalid(error))
            if error.kind() == ConnectorErrorKind::NotFound
                || error.table_object_binding_failure()
                    == Some(ConnectorTableObjectBindingFailure::Replaced) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(invalid(error.to_string())),
    };
    let owner = aggregate_state_storage_owner(&observed.slots).map_err(connector)?;
    if !owner.as_ref().is_some_and(|owner| {
        owner == &storage.object
            && state.matches_state_table(
                &storage.result,
                &observed.table,
                &observed.object_id,
                owner,
            )
    }) {
        return Err(invalid(
            "MV DROP aggregate storage ownership differs from the original S binding",
        ));
    }
    let slot =
        ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)
            .map_err(connector)?;
    let slot = observed
        .slots
        .get(&slot)
        .ok_or_else(|| invalid("MV DROP aggregate owner slot is missing"))?
        .clone();
    Ok(Some((
        table,
        object,
        ConnectorMvTablePurgeCondition::ManagedAggregateOwner(slot),
    )))
}

async fn exact_purge(
    call: &CatalogCall,
    planning: &ConnectorControlPlanningPin,
    documents: &ConnectorDocumentStorage,
    table: ConnectorTableIdentity,
    object: ConnectorTableObjectId,
    condition: ConnectorMvTablePurgeCondition,
    context: ConnectorRequestContext,
) -> Result<(), MvProviderFailure> {
    let mutation = documents
        .prepare_mv_table_purge(table, object, condition)
        .map_err(connector)?;
    call.start(
        planning.derive_mutation_lease().map_err(connector)?,
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        mutation,
        context,
    );
    std::future::poll_fn(|cx| {
        call.poll_progress(cx);
        let state = call.state.lock().unwrap_or_else(|p| p.into_inner());
        if !state.exited {
            return Poll::Pending;
        }
        Poll::Ready(state.result.as_ref().expect("terminal purge").clone())
    })
    .await
    .map_err(connector)?;
    match call.receiving.observation().validated_outcome() {
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            finalization: ExternalMutationFinalization::Complete,
            ..
        })) => Ok(()),
        Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, .. })) => Err(rekind(
            mutation_failure(failure.clone()),
            MvProviderFailureKind::CommitUnknown,
        )),
        Some(Ok(
            ExternalMutationOutcome::KnownUncommitted { failure, .. }
            | ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Failed(failure),
                ..
            },
        )) => Err(mutation_failure(failure.clone())),
        Some(Err(error)) => Err(connector(error.clone())),
        None => Err(invalid("MV storage purge has no terminal receipt")),
    }
}

fn mutation_failure(failure: ConnectorMutationFailure) -> MvProviderFailure {
    super::mutation(failure)
}
