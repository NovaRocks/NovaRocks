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
use crate::{
    catalog_application::query_catalog::{
        drop_local_table_registration_if_exists, relation::observe_public_view,
    },
    connector::mutation::{
        CompletedCatalogMutation, MutationDispatchState, ResolvedCatalogMutation,
        present_catalog_mutation_command_result,
    },
    mv::domain::iceberg_guard::inventory::{
        IcebergCascadeChild, PreparedNamespaceCascade, confirm_private_mv_drop,
        prepare_namespace_cascade, recheck_ordinary_cascade_table,
    },
    query::mv_action::{
        observed_drop_storage, public_drop_aggregate, public_name_no_longer_owns_storage,
    },
};
use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT, ConnectorCatalogMutationOperation,
    ConnectorDropTableDataDisposition, ConnectorMaterializedViewMutation,
    ConnectorMvTablePurgeCondition, ConnectorOperationControl, ConnectorSlotName,
    ConnectorTableRequest, ConnectorTableResolution, MV_RESULT_DOCUMENT_OWNER,
};
use novarocks_connector_types::{ConnectorCurrentView, ConnectorObjectKind, DropPolicy};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, ConnectorTableObjectId,
};
use novarocks_mv::management::{ManagedMvTarget, MvManagementPhase, PublicMvMutationKey};

pub(super) async fn run(
    input: Input,
    context: ConnectorRequestContext,
    requests: Option<Arc<dyn novarocks_state_store::StateStoreExecutionRequests>>,
    effects: Arc<Mutex<Effects>>,
) -> Result<(), CommandError> {
    match &input.target {
        Target::PrivateTable(target) => {
            drop_private(&input, target, &context, requests, &effects).await
        }
        Target::CascadeNamespace(namespace) => {
            drop_namespace(&input, namespace, context, requests, &effects).await
        }
        Target::RestrictNamespace(_) => unreachable!("restrictive DROP has its own path"),
    }
}

async fn captured_id(
    pin: &ConnectorControlPlanningPin,
    table: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableObjectId, ConnectorError> {
    let inventory = pin.binding().view_metadata().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Catalog has no exact MV inventory",
        )
    })?;
    inventory
        .observe_mv_inventory_table_id(ConnectorTableRequest {
            table: table.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        })
        .await
}

fn require_no_known_write(
    input: &Input,
    table: &ConnectorTableIdentity,
    object: Option<&ConnectorTableObjectId>,
) -> Result<(), CommandError> {
    let management = input.executor.mv_readiness().management();
    let activity = management.activity_observation(table);
    let unsettled = matches!(
        management.management_phase(table),
        MvManagementPhase::Managing
            | MvManagementPhase::AwaitingCreateBinding
            | MvManagementPhase::AwaitingEffectSettlement { .. }
            | MvManagementPhase::AwaitingConvergence
    );
    let retained = if let Some(object) = object {
        let catalog = input
            .pin
            .binding()
            .catalog_handle()
            .map_err(command_error_from_connector)?
            .clone();
        let target =
            ManagedMvTarget::try_new(catalog, table.clone(), object.clone()).map_err(|error| {
                command_error_from_connector(ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    error.to_string(),
                ))
            })?;
        management
            .observed_unsettled_effect_count(&target)
            .is_some_and(|count| count != 0)
    } else {
        false
    };
    if activity.active || activity.waiting != 0 || activity.stopping || unsettled || retained {
        return Err(CommandError::new(
            CommandErrorKind::Conflict,
            "The MV storage object has locally observed activity or an unsettled effect",
        ));
    }
    Ok(())
}

async fn drop_private(
    input: &Input,
    target: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
    requests: Option<Arc<dyn novarocks_state_store::StateStoreExecutionRequests>>,
    effects: &Mutex<Effects>,
) -> Result<(), CommandError> {
    require_no_known_write(input, target, None)?;
    let expected = match captured_id(&input.pin, target, context).await {
        Ok(object) => object,
        Err(error) if input.if_exists && error.kind() == ConnectorErrorKind::NotFound => {
            return Ok(());
        }
        Err(error) => return Err(command_error_from_connector(error)),
    };
    let proof = confirm_private_mv_drop(&input.pin, target, &expected, context.clone())
        .await
        .map_err(command_error_from_connector)?;
    require_no_known_write(input, target, Some(&expected))?;
    if let Some(owner) = proof.storage_owner() {
        require_no_known_write(input, &owner.table, Some(&owner.object_id))?;
    }
    let (observed, _owner) = proof.into_parts();
    let documents = input
        .pin
        .derive_document_storage_lease()
        .map_err(command_error_from_connector)?;
    let condition = if let Some(root) = observed.roots.get(MV_RESULT_DOCUMENT_OWNER) {
        ConnectorMvTablePurgeCondition::ManagedResult(root.identity)
    } else {
        let slot =
            ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)
                .map_err(command_error_from_connector)?;
        let owner = observed.slots.get(&slot).ok_or_else(|| {
            CommandError::new(
                CommandErrorKind::Conflict,
                "The confirmed aggregate state has no original owner slot",
            )
        })?;
        ConnectorMvTablePurgeCondition::ManagedAggregateOwner(owner.clone())
    };
    let retire_projection = matches!(condition, ConnectorMvTablePurgeCondition::ManagedResult(_));
    let operation = documents
        .prepare_mv_table_purge(observed.table, observed.object_id, condition)
        .map_err(command_error_from_connector)?;
    let operation_id = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
    let committed =
        dispatch_identified(input, operation_id, operation, context.clone(), effects).await?;
    if retire_projection
        && committed.effect == ExternalMutationEffect::Applied
        && let Some(requests) = requests
        && let Err(error) = input
            .executor
            .mv_readiness()
            .in_requests(requests)
            .retire_storage_projection(
                uuid::Uuid::from_bytes(operation_id.to_bytes()),
                target,
                &expected,
                None,
            )
            .await
    {
        tracing::warn!(table = ?target, %error, "Iceberg DROP could not retire the orphan MV storage projection");
    }
    drop_local_table_registration_if_exists(&input.executor, &target.namespace, &target.table)?;
    Ok(())
}

async fn drop_namespace(
    input: &Input,
    namespace: &ConnectorNamespaceIdentity,
    context: ConnectorRequestContext,
    requests: Option<Arc<dyn novarocks_state_store::StateStoreExecutionRequests>>,
    effects: &Mutex<Effects>,
) -> Result<(), CommandError> {
    let children = prepare_namespace_cascade(
        &input.pin,
        namespace.clone(),
        input.if_exists,
        context.clone(),
    )
    .await
    .map_err(command_error_from_connector)?;
    let Some(PreparedNamespaceCascade {
        operation_id,
        children,
    }) = children
    else {
        return Ok(());
    };
    let readiness = requests.map(|requests| input.executor.mv_readiness().in_requests(requests));
    for child in children {
        context
            .check_active()
            .map_err(command_error_from_connector)?;
        match child {
            IcebergCascadeChild::MaterializedView(view) => {
                drop_public_view(input, *view, &context, readiness.as_ref(), effects).await?
            }
            IcebergCascadeChild::View { identity, version } => {
                let observed =
                    observe_public_view(&input.pin, identity.clone(), context.clone(), None)
                        .await
                        .map_err(command_error_from_connector)?;
                if let Some(view) = observed {
                    if view.version.uuid != version.uuid || view.kind != ConnectorObjectKind::View {
                        return Err(changed_child());
                    }
                    dispatch(
                        input,
                        ConnectorCatalogMutationOperation::DropView {
                            view: identity,
                            policy: DropPolicy::NoOpIfMissing,
                        },
                        context.clone(),
                        effects,
                    )
                    .await?;
                }
            }
            IcebergCascadeChild::Table { table, object_id } => {
                if !recheck_ordinary_cascade_table(&input.pin, &table, object_id, &context)
                    .await
                    .map_err(command_error_from_connector)?
                {
                    continue;
                }
                dispatch(
                    input,
                    ConnectorCatalogMutationOperation::DropTable {
                        table: table.clone(),
                        policy: DropPolicy::NoOpIfMissing,
                        data_disposition: ConnectorDropTableDataDisposition::Purge,
                        managed: None,
                    },
                    context.clone(),
                    effects,
                )
                .await?;
                drop_local_table_registration_if_exists(
                    &input.executor,
                    &table.namespace,
                    &table.table,
                )?;
            }
        }
    }
    dispatch_identified(
        input,
        operation_id,
        ConnectorCatalogMutationOperation::DropNamespace {
            namespace: namespace.clone(),
            policy: if input.if_exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
        },
        context,
        effects,
    )
    .await?;
    Ok(())
}

fn changed_child() -> CommandError {
    CommandError::new(
        CommandErrorKind::Conflict,
        "Iceberg CASCADE child changed after exact inventory",
    )
}

fn public_storage_error(error: novarocks_mv::ports::MvProviderFailure) -> CommandError {
    let result = match error.original_failure() {
        Some(cause) => CommandError::from_failure_cause(cause.clone()),
        None => CommandError::new(CommandErrorKind::Failed, error.message().to_owned()),
    };
    result.with_compile_control(error.compile_control_error())
}

async fn drop_public_view(
    input: &Input,
    original: ConnectorCurrentView,
    context: &ConnectorRequestContext,
    readiness: Option<&crate::mv::domain::readiness::MvReadinessExecution>,
    effects: &Mutex<Effects>,
) -> Result<(), CommandError> {
    let catalog = input
        .pin
        .binding()
        .catalog_handle()
        .map_err(command_error_from_connector)?
        .clone();
    let _activity = input
        .executor
        .mv_readiness()
        .management()
        .acquire_public_mv_mutation(
            [
                PublicMvMutationKey::Name(original.identity.clone()),
                PublicMvMutationKey::View {
                    catalog,
                    uuid: original.version.uuid,
                },
            ],
            async {
                input.cancellation.cancelled().await;
            },
        )
        .await
        .map_err(|error| CommandError::from_failure_cause(SharedFailureCause::new(error)))?;
    let Some(view) =
        observe_public_view(&input.pin, original.identity.clone(), context.clone(), None)
            .await
            .map_err(command_error_from_connector)?
    else {
        return Ok(());
    };
    if original.version.uuid != view.version.uuid
        || !matches!(view.kind, ConnectorObjectKind::MaterializedView { .. })
    {
        return Err(changed_child());
    }
    let storage = match observed_drop_storage(&input.pin, &view, context.clone()).await {
        Ok(storage) => storage,
        Err(error) => {
            tracing::warn!(view = ?view.identity, %error, "Iceberg CASCADE could not identify the original MV storage");
            None
        }
    };
    let committed = dispatch(
        input,
        ConnectorCatalogMutationOperation::MaterializedView(
            ConnectorMaterializedViewMutation::Drop {
                view: view.identity.clone(),
                expected_uuid: view.version.uuid,
                policy: DropPolicy::NoOpIfMissing,
            },
        ),
        context.clone(),
        effects,
    )
    .await?;
    let Some(storage) = storage else {
        return Ok(());
    };
    if committed.effect != ExternalMutationEffect::Applied {
        return Ok(());
    }
    let cleanup_context = committed
        .finalization
        .ok_or_else(|| {
            CommandError::new(
                CommandErrorKind::Conflict,
                "Original MV DROP did not grant its storage cleanup phase",
            )
        })?
        .map_err(command_error_from_connector)?;
    if !public_name_no_longer_owns_storage(&input.pin, &view, cleanup_context.clone())
        .await
        .map_err(public_storage_error)?
    {
        return Ok(());
    }
    if let Some(readiness) = readiness
        && let Err(error) = readiness
            .retire_storage_projection(
                uuid::Uuid::now_v7(),
                &storage.result,
                &storage.object,
                Some(view.version.uuid),
            )
            .await
    {
        tracing::warn!(table = ?storage.result, %error, "Iceberg CASCADE could not retire an MV storage projection");
    }
    let documents = input
        .pin
        .derive_document_storage_lease()
        .map_err(command_error_from_connector)?;
    let aggregate = public_drop_aggregate(&documents, &storage, &cleanup_context)
        .await
        .map_err(public_storage_error)?;
    for (table, object, condition) in
        std::iter::once((storage.result, storage.object, storage.condition)).chain(aggregate)
    {
        let operation = documents
            .prepare_mv_table_purge(table, object, condition)
            .map_err(command_error_from_connector)?;
        dispatch(input, operation, cleanup_context.clone(), effects).await?;
    }
    Ok(())
}

struct Committed {
    effect: ExternalMutationEffect,
    finalization: Option<Result<ConnectorRequestContext, ConnectorError>>,
}

async fn dispatch(
    input: &Input,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    effects: &Mutex<Effects>,
) -> Result<Committed, CommandError> {
    dispatch_identified(
        input,
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        operation,
        context,
        effects,
    )
    .await
}

async fn dispatch_identified(
    input: &Input,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    effects: &Mutex<Effects>,
) -> Result<Committed, CommandError> {
    context
        .check_active()
        .map_err(command_error_from_connector)?;
    let receiving = Arc::new(ConnectorCatalogMutationReceiving::new());
    {
        let mut effects = effects.lock().unwrap_or_else(|p| p.into_inner());
        effects.completed = effects.disposition();
        effects.current = Some(receiving.clone());
    }
    let call = crate::connector::mutation::dispatch_catalog_mutation_once_with_lease_async_in(
        &input.lease,
        operation_id,
        operation,
        context,
        &receiving,
    )
    .await;
    let observed = receiving.observation();
    if observed.dispatched() && !observed.provider_exited() {
        return Err(CommandError::new(
            CommandErrorKind::Failed,
            "Original Iceberg DROP provider exit is unproven",
        ));
    }
    let result = match observed.validated_outcome() {
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect,
            finalization,
            cleanup,
            ..
        })) => ResolvedCatalogMutation::KnownCommitted(CompletedCatalogMutation {
            effect: *effect,
            finalization: finalization.clone(),
            cleanup: cleanup.clone(),
        }),
        Some(Ok(ExternalMutationOutcome::KnownUncommitted { failure, cleanup })) => {
            ResolvedCatalogMutation::KnownUncommitted {
                failure: failure.clone(),
                cleanup: cleanup.clone(),
            }
        }
        Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, evidence })) => {
            ResolvedCatalogMutation::CommitUnknown {
                failure: failure.clone(),
                evidence: evidence.clone(),
            }
        }
        Some(Err(error)) => ResolvedCatalogMutation::ContractFailure {
            error: error.clone(),
            dispatch: if observed.dispatched() {
                MutationDispatchState::PossiblyDispatched
            } else {
                MutationDispatchState::ConfirmedNotDispatched
            },
        },
        None => ResolvedCatalogMutation::ContractFailure {
            error: call.err().unwrap_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "Original Iceberg DROP did not return a validated outcome",
                )
            }),
            dispatch: if observed.dispatched() {
                MutationDispatchState::PossiblyDispatched
            } else {
                MutationDispatchState::ConfirmedNotDispatched
            },
        },
    };
    let finalization = observed.finalization_context().cloned();
    drop(observed);
    let completed = present_catalog_mutation_command_result(result)?;
    Ok(Committed {
        effect: completed.effect,
        finalization,
    })
}
