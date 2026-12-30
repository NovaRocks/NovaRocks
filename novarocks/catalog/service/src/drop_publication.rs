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

//! Publish one catalog DROP, preserving the accumulated effects of all children.
pub mod restrict;
use crate::{
    command::CatalogCommandExecutor,
    connector::mutation::{
        CompletedCatalogMutation, MutationSendState, ResolvedCatalogMutation,
        command_error_from_connector, present_catalog_mutation_command_result,
    },
    query_catalog::{drop_local_table_registration_if_exists, relation::observe_public_view},
};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
    ConnectorCatalogMutationSession, ConnectorControlPlanningPin,
    ConnectorDropTableDataDisposition, ConnectorMaterializedViewMutation,
    ConnectorOperationControl, ConnectorRequestContext, ExternalMutationEffect,
    ExternalMutationOutcome,
};
use novarocks_connector_types::{
    ConnectorControlRuntimeId, ConnectorCurrentView, ConnectorError, ConnectorErrorKind,
    ConnectorMutationOperationId, ConnectorNamespaceIdentity, ConnectorObjectKind,
    ConnectorTableIdentity, ConnectorTableObjectId, ConnectorViewIdentity, DropPolicy,
};
use novarocks_query::{
    api::{CommandError, CommandErrorKind, StatementExternalEffectDisposition as Effect},
    cancellation::QueryCancellationView,
};
use std::sync::{Arc, Mutex};
pub enum Target {
    TableHandoff(Box<ConnectorCatalogMutationOperation>),
    PrivateTable(ConnectorTableIdentity),
    CascadeNamespace(ConnectorNamespaceIdentity),
    RestrictNamespace(ConnectorNamespaceIdentity),
}

pub struct Input {
    pub executor: CatalogCommandExecutor,
    pub pin: ConnectorControlPlanningPin,
    pub lease: ConnectorCatalogMutationSession,
    pub target: Target,
    pub cancellation: QueryCancellationView,
    pub if_exists: bool,
}

#[derive(Default)]
pub struct Effects {
    completed: Option<Effect>,
    current: Option<Arc<ConnectorCatalogMutationReceiving>>,
    reconciliation: Option<Arc<ConnectorCatalogMutationReceiving>>,
}

impl Effects {
    fn current_effect(&self) -> Option<Effect> {
        let observed = self.current.as_ref()?.observation();
        if observed.applied_receipt().is_some() {
            return Some(Effect::KnownCommitted);
        }
        match observed.validated_outcome() {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            })) => Some(Effect::KnownCommitted),
            Some(Ok(ExternalMutationOutcome::KnownCommitted { .. })) => None,
            Some(Ok(ExternalMutationOutcome::KnownUncommitted { .. })) => {
                Some(Effect::KnownUncommitted)
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => Some(Effect::CommitUnknown),
            Some(Err(_)) | None
                if observed.connector_call_started() && observed.connector_call_exited() =>
            {
                Some(Effect::CommitUnknown)
            }
            _ => None,
        }
    }

    pub fn connector_exit_unproven(&self) -> bool {
        self.current
            .iter()
            .chain(&self.reconciliation)
            .any(|receiving| {
                let observed = receiving.observation();
                observed.connector_call_started() && !observed.connector_call_exited()
            })
    }

    pub fn disposition(&self) -> Option<Effect> {
        let reconciled = self.reconciliation.as_ref().is_some_and(|receiving| {
            matches!(
                receiving.observation().validated_outcome(),
                Some(Ok(ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::Applied,
                    ..
                }))
            )
        });
        let current = if reconciled {
            Some(Effect::KnownCommitted)
        } else {
            self.current_effect()
        };
        Effect::combine(self.completed, current)
    }
}

pub enum IcebergCascadeChild {
    MaterializedView(Box<novarocks_connector_types::ConnectorCurrentView>),
    View {
        identity: ConnectorViewIdentity,
        version: novarocks_connector_types::ConnectorIcebergViewVersion,
    },
    Table {
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
    },
}

pub struct PreparedNamespaceCascade {
    pub operation_id: novarocks_connector_types::ConnectorMutationOperationId,
    pub children: Vec<IcebergCascadeChild>,
}

#[async_trait::async_trait]
pub trait DropProtection: Send + Sync {
    async fn drop_private(
        &self,
        publication: &DropPublication<'_>,
        target: &ConnectorTableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError>;
    async fn drop_public_view(
        &self,
        publication: &DropPublication<'_>,
        original: ConnectorCurrentView,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError>;
    async fn prepare_namespace_cascade(
        &self,
        pin: &ConnectorControlPlanningPin,
        namespace: ConnectorNamespaceIdentity,
        if_exists: bool,
        context: ConnectorRequestContext,
    ) -> Result<Option<PreparedNamespaceCascade>, ConnectorError>;
    async fn recheck_ordinary_cascade_table(
        &self,
        pin: &ConnectorControlPlanningPin,
        table: &ConnectorTableIdentity,
        expected: ConnectorTableObjectId,
        context: &ConnectorRequestContext,
    ) -> Result<bool, ConnectorError>;
    fn clear_public_view(
        &self,
        runtime: ConnectorControlRuntimeId,
        view: &ConnectorViewIdentity,
        uuid: [u8; 16],
    );
}

/// One protected DROP borrows its original pin, mutation session and effect history.
pub struct DropPublication<'a> {
    input: &'a Input,
    effects: &'a Mutex<Effects>,
}
impl DropPublication<'_> {
    pub fn pin(&self) -> &ConnectorControlPlanningPin {
        &self.input.pin
    }
    pub fn if_exists(&self) -> bool {
        self.input.if_exists
    }
    pub fn forget(&self, table: &ConnectorTableIdentity) -> Result<(), CommandError> {
        drop_local_table_registration_if_exists(
            &self.input.executor,
            &table.namespace,
            &table.table,
        )?;
        Ok(())
    }
    pub async fn invoke(
        &self,
        operation: ConnectorCatalogMutationOperation,
        context: ConnectorRequestContext,
    ) -> Result<Committed, CommandError> {
        invoke(self.input, operation, context, self.effects).await
    }
    pub async fn invoke_identified(
        &self,
        id: ConnectorMutationOperationId,
        operation: ConnectorCatalogMutationOperation,
        context: ConnectorRequestContext,
    ) -> Result<Committed, CommandError> {
        invoke_identified(self.input, id, operation, context, self.effects).await
    }
}
pub async fn run(
    input: Input,
    context: ConnectorRequestContext,
    effects: Arc<Mutex<Effects>>,
) -> Result<(), CommandError> {
    match &input.target {
        Target::TableHandoff(operation) => {
            invoke(&input, operation.as_ref().clone(), context, &effects)
                .await
                .map(|_| ())
        }
        Target::PrivateTable(target) => {
            input
                .executor
                .drops()
                .drop_private(
                    &DropPublication {
                        input: &input,
                        effects: &effects,
                    },
                    target,
                    &context,
                )
                .await
        }
        Target::CascadeNamespace(namespace) => {
            drop_namespace(&input, namespace, context, &effects).await
        }
        Target::RestrictNamespace(_) => unreachable!("restrictive DROP has its own path"),
    }
}

async fn drop_namespace(
    input: &Input,
    namespace: &ConnectorNamespaceIdentity,
    context: ConnectorRequestContext,
    effects: &Mutex<Effects>,
) -> Result<(), CommandError> {
    let children = input
        .executor
        .drops()
        .prepare_namespace_cascade(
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
    for child in children {
        context
            .check_active()
            .map_err(command_error_from_connector)?;
        match child {
            IcebergCascadeChild::MaterializedView(view) => {
                input
                    .executor
                    .drops()
                    .drop_public_view(&DropPublication { input, effects }, *view, &context)
                    .await?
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
                    invoke(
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
                if !input
                    .executor
                    .drops()
                    .recheck_ordinary_cascade_table(&input.pin, &table, object_id, &context)
                    .await
                    .map_err(command_error_from_connector)?
                {
                    continue;
                }
                invoke(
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
    invoke_identified(
        input,
        operation_id,
        ConnectorCatalogMutationOperation::DropNamespace {
            cascade: false,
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

pub fn changed_child() -> CommandError {
    CommandError::new(
        CommandErrorKind::Conflict,
        "Iceberg CASCADE child changed after exact inventory",
    )
}

pub struct Committed {
    pub effect: ExternalMutationEffect,
    pub finalization: Option<Result<ConnectorRequestContext, ConnectorError>>,
}

async fn invoke(
    input: &Input,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    effects: &Mutex<Effects>,
) -> Result<Committed, CommandError> {
    invoke_identified(
        input,
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        operation,
        context,
        effects,
    )
    .await
}

async fn invoke_identified(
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
    let public_drop = match &operation {
        ConnectorCatalogMutationOperation::MaterializedView(
            ConnectorMaterializedViewMutation::Drop {
                view,
                expected_uuid,
                ..
            },
        ) => Some((view.clone(), *expected_uuid)),
        _ => None,
    };
    let call = crate::connector::mutation::invoke_catalog_mutation_once_with_lease_async_in(
        &input.lease,
        operation_id,
        operation,
        context,
        &receiving,
    )
    .await;
    let observed = receiving.observation();
    if observed.connector_call_started() && !observed.connector_call_exited() {
        return Err(CommandError::new(
            CommandErrorKind::Failed,
            "Original Iceberg DROP connector exit is unproven",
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
            send_state: if observed.connector_call_started() {
                MutationSendState::PossiblySent
            } else {
                MutationSendState::ConfirmedNotSent
            },
        },
        None => ResolvedCatalogMutation::ContractFailure {
            error: call.err().unwrap_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "Original Iceberg catalog publication did not return a validated outcome",
                )
            }),
            send_state: if observed.connector_call_started() {
                MutationSendState::PossiblySent
            } else {
                MutationSendState::ConfirmedNotSent
            },
        },
    };
    let finalization = observed.finalization_context().cloned();
    drop(observed);
    // The public effect survives a later finalization or private cleanup failure.
    if let Some((view, uuid)) = public_drop
        && matches!(&result, ResolvedCatalogMutation::KnownCommitted(completed) if completed.effect == ExternalMutationEffect::Applied)
    {
        input
            .executor
            .drops()
            .clear_public_view(input.pin.control_runtime_id(), &view, uuid);
    }
    let completed = present_catalog_mutation_command_result(result)?;
    Ok(Committed {
        effect: completed.effect,
        finalization,
    })
}
