// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Catalog mutations retain the admitted generation through
//! publication, one permitted observation, and actual Connector/CPU/I/O exit.

mod direct;
pub(crate) use direct::prepare_direct;

use crate::connector::mutation::{
    CompletedCatalogMutation, MutationSendState, ResolvedCatalogMutation,
    command_error_from_connector, present_catalog_mutation_command_result,
};
use crate::resolver::ResolvedTableTarget;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceipt,
    ConnectorCatalogMutationReceiving, ConnectorCatalogMutationReconcileRequest,
    ConnectorCatalogMutationRequest, ConnectorMetadataCpuPort, ConnectorOperationControl,
    ConnectorRequestContext, ExternalMutationEffect, ExternalMutationEvidence,
    ExternalMutationOutcome,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_query::preparation::credentials::CatalogMutationCredentials;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    api::{
        CatalogNamespacePropertyBinding, CatalogTablePropertyBinding, CommandContext, CommandError,
        CommandErrorKind, StatementBackendHealthFailure,
        StatementExternalEffectDisposition as Effect,
    },
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue, StatementCommandCompletion,
    },
};
use novarocks_query::{
    cancellation::QueryCancellationView, command_result::product_command_service_error,
    session_error::QueryServiceError, session_outcome::governed_cancellation_error,
};
use novarocks_query::{internal_result_cpu::InternalResultCpu, io_admission::MetadataIoAdmission};
use novarocks_query_results::ResultWindowAlias;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

type Outcome = ExternalMutationOutcome<ConnectorCatalogMutationReceipt>;
type MutationFuture = Pin<Box<dyn Future<Output = CallResult> + Send>>;

enum CallResult {
    GuardRefused(QueryServiceError),
    Connector(Result<(), ConnectorError>),
}

/// Process-owned inputs to the existing MV mutation guard. A SET borrows
/// its own retained generation, I/O admission, control and metadata CPU.
#[derive(Clone)]
pub(crate) struct AlterTableMvGuard {
    protection: Arc<dyn crate::protection::TableProtection>,
}

impl AlterTableMvGuard {
    pub(crate) fn new(protection: Arc<dyn crate::protection::TableProtection>) -> Self {
        Self { protection }
    }

    async fn check(
        self,
        binding: &MutationBinding,
        context: ConnectorRequestContext,
    ) -> Result<(), QueryServiceError> {
        let MutationBinding::Table(table) = binding else {
            return Err(work_service(StatementError::Conflict));
        };
        let identity = table.table();
        let cpu = context
            .metadata_cpu()
            .cloned()
            .ok_or_else(|| work_service(StatementError::Conflict))?;
        let target = ResolvedTableTarget {
            connector_name: table.mutation().descriptor().connector_name.clone(),
            catalog: identity.catalog_name.as_str().to_owned(),
            namespace: identity.namespace.to_string(),
            table: identity.table.to_string(),
        };
        self.protection
            .check_governed_alter(table.planning(), &target, context.clone(), cpu)
            .await?;
        // A cancellation can arrive while the original guard is awaiting
        // metadata. Observe it before installing the Connector mutation call.
        context
            .check_active()
            .map_err(|error| product_command_service_error(command_error_from_connector(error)))
    }
}

#[derive(Debug, Default)]
struct Wake(futures::task::AtomicWaker);
impl novarocks_query::wake::StatusIntakeWake for Wake {
    fn wake(&self) {
        self.0.wake();
    }
}
/// A closed payload prepared by the original planning CPU. The type itself
/// grants no CPU authority: the caller must invoke `try_new` in its actual
/// Table property CPU work, then transfer it after that work really exits.
pub(crate) struct PreparedTableMutationInput {
    binding: MutationBinding,
    original_request: ConnectorCatalogMutationRequest,
    execute_request: ConnectorCatalogMutationRequest,
}
impl PreparedTableMutationInput {
    fn requires_guard(&self) -> bool {
        matches!(
            &self.original_request.operation,
            ConnectorCatalogMutationOperation::SetTableProperties { .. }
                | ConnectorCatalogMutationOperation::CreateTable {
                    replacement: Some(
                        novarocks_connector_api::connector::ConnectorReplacementTarget::Existing { .. }
                    ),
                    ..
                }
        )
    }

    pub(crate) fn try_new(
        binding: CatalogTablePropertyBinding,
        original_request: ConnectorCatalogMutationRequest,
    ) -> Result<Self, CommandError> {
        let table = match &original_request.operation {
            ConnectorCatalogMutationOperation::CreateTable { table, .. }
            | ConnectorCatalogMutationOperation::SetTableProperties { table, .. } => table,
            _ => {
                return Err(CommandError::new(
                    CommandErrorKind::Unsupported,
                    "Table mutation action requires CREATE TABLE or SET PROPERTIES",
                ));
            }
        };
        if table != binding.table() {
            return Err(work_command(StatementError::Conflict));
        }
        Self::checked(MutationBinding::Table(binding), original_request)
    }

    pub(crate) fn try_new_namespace(
        binding: CatalogNamespacePropertyBinding,
        original_request: ConnectorCatalogMutationRequest,
    ) -> Result<Self, CommandError> {
        let ConnectorCatalogMutationOperation::CreateNamespace { namespace, .. } =
            &original_request.operation
        else {
            return Err(CommandError::new(
                CommandErrorKind::Unsupported,
                "Namespace mutation action requires CREATE SCHEMA",
            ));
        };
        if namespace != binding.namespace() {
            return Err(work_command(StatementError::Conflict));
        }
        Self::checked(MutationBinding::Namespace(binding), original_request)
    }

    fn checked(
        binding: MutationBinding,
        original_request: ConnectorCatalogMutationRequest,
    ) -> Result<Self, CommandError> {
        if original_request.target.catalog_name != binding.mutation().descriptor().catalog_name
            || original_request.target.incarnation != binding.planning().binding().incarnation()
        {
            return Err(work_command(StatementError::Conflict));
        }
        if original_request.context.io_admission().is_some()
            || original_request.context.metadata_cpu().is_some()
        {
            return Err(work_command(StatementError::Conflict));
        }
        // SPI execute owns a request while reconciliation borrows the
        // original request. This one necessary body copy belongs to the
        // original planning CPU, never to an Action poll or async body.
        let execute_request = original_request.clone();
        Ok(Self {
            binding,
            original_request,
            execute_request,
        })
    }
}

enum MutationBinding {
    Table(CatalogTablePropertyBinding),
    Namespace(CatalogNamespacePropertyBinding),
}
impl MutationBinding {
    fn mutation(&self) -> &novarocks_connector_api::connector::ConnectorCatalogMutationSession {
        match self {
            Self::Table(binding) => binding.mutation(),
            Self::Namespace(binding) => binding.mutation(),
        }
    }
    fn planning(&self) -> &novarocks_connector_api::connector::ConnectorControlPlanningPin {
        match self {
            Self::Table(binding) => binding.planning(),
            Self::Namespace(binding) => binding.planning(),
        }
    }
}

struct Input {
    binding: MutationBinding,
    request: ConnectorCatalogMutationRequest,
    _credentials: Option<CatalogMutationCredentials>,
}

#[derive(Default)]
struct Call {
    future: Option<MutationFuture>,
    receiving: Arc<ConnectorCatalogMutationReceiving>,
    result: Option<CallResult>,
    started: bool,
    guarded: bool,
    in_poll: bool,
    dropping: bool,
    exited: bool,
}
impl Call {
    fn start_execute(
        &mut self,
        input: Arc<Input>,
        request: ConnectorCatalogMutationRequest,
        guard: Option<AlterTableMvGuard>,
    ) {
        let receiving = self.receiving.clone();
        let guard_input = guard.map(|guard| (guard, Arc::clone(&input), request.context.clone()));
        let execute = async move {
            input
                .binding
                .mutation()
                .execute_async_in(request, &receiving)
                .await
        };
        if let Some((guard, input, context)) = guard_input {
            self.start_guarded(
                async move { guard.check(&input.binding, context).await },
                execute,
            );
        } else {
            assert!(!self.started, "one original catalog execute call");
            self.started = true;
            self.future = Some(Box::pin(
                async move { CallResult::Connector(execute.await) },
            ));
        }
    }
    fn start_guarded(
        &mut self,
        guard: impl Future<Output = Result<(), QueryServiceError>> + Send + 'static,
        execute: impl Future<Output = Result<(), ConnectorError>> + Send + 'static,
    ) {
        assert!(!self.started, "one original guarded catalog execute call");
        self.started = true;
        self.guarded = true;
        self.future = Some(Box::pin(async move {
            match guard.await {
                Ok(()) => CallResult::Connector(execute.await),
                Err(error) => CallResult::GuardRefused(error),
            }
        }));
    }
    fn possible_send(&self) -> bool {
        self.started && (!self.guarded || self.receiving.observation().operation_id().is_some())
    }
    fn guard_refusal(&self) -> Option<&QueryServiceError> {
        match self.result.as_ref() {
            Some(CallResult::GuardRefused(error)) => Some(error),
            _ => None,
        }
    }
    fn start_reconcile(&mut self, input: Arc<Input>, evidence: ExternalMutationEvidence) {
        assert!(!self.started, "one original catalog observation call");
        self.started = true;
        let receiving = self.receiving.clone();
        self.future = Some(Box::pin(async move {
            let result = input
                .binding
                .mutation()
                .reconcile_async_in(
                    &input.request,
                    ConnectorCatalogMutationReconcileRequest {
                        evidence,
                        context: input.request.context.clone(),
                    },
                    &receiving,
                )
                .await;
            CallResult::Connector(result)
        }));
    }
    fn poll(&mut self, cx: &mut Context<'_>) {
        if self.exited || self.in_poll || self.dropping {
            return;
        }
        let Some(future) = self.future.as_mut() else {
            return;
        };
        self.in_poll = true;
        let result = future.as_mut().poll(cx);
        self.in_poll = false;
        if let Poll::Ready(result) = result {
            // SPI kept its raw verdict before Connector Drop. Keep this outer
            // result too, before dropping its original future.
            self.result = Some(result);
            self.dropping = true;
            drop(self.future.take());
            self.dropping = false;
            self.exited = true;
        }
    }
    fn health(&self) -> Option<StatementBackendHealthFailure> {
        (self.in_poll || self.dropping || self.receiving.foreign_exit_unproven()).then(|| {
            StatementBackendHealthFailure::actual_exit_unproven(
                "table mutation original future exit is unproven",
                Arc::new(StatementError::Conflict),
            )
        })
    }
    fn closed(&self) -> bool {
        if !self.started {
            return true;
        }
        let observed = self.receiving.observation();
        // Factory entry determines whether a child exists, not whether a
        // publication happened. It is never an external-effect proof.
        self.exited
            && self.health().is_none()
            && (!observed.connector_call_started() || observed.connector_call_exited())
    }
    fn outcome(&self) -> Result<Outcome, ConnectorError> {
        assert!(
            self.closed() && self.started,
            "actual call exit precedes selection"
        );
        let observed = self.receiving.observation();
        match observed.validated_outcome() {
            Some(Ok(outcome)) => Ok(outcome.clone()),
            Some(Err(error)) => Err(error.clone()),
            None => match self.result.as_ref() {
                Some(CallResult::Connector(Err(error))) => Err(error.clone()),
                _ => Err(ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "table mutation exited without an original validated outcome",
                )),
            },
        }
    }
    fn applied(&self) -> bool {
        self.receiving.observation().applied_receipt().is_some()
    }
}

struct Source {
    pending: Option<PreparedTableMutationInput>,
    input: Option<Arc<Input>>,
    command: CommandContext,
    window: ResultWindowAlias,
    metadata_cpu_source: Option<(InternalResultCpu, tokio::runtime::Handle)>,
    cancellation: QueryCancellationView,
    wake: Arc<Wake>,
    io: Option<Arc<MetadataIoAdmission>>,
    metadata_cpu: Option<Arc<dyn ConnectorMetadataCpuPort>>,
    setup_attempted: bool,
    bootstrap_ready: bool,
    execute: Call,
    alter_guard: Option<AlterTableMvGuard>,
    reconcile: Call,
    initial_unknown: Option<Outcome>,
    resolved: Option<ResolvedCatalogMutation>,
    before_call_failure: Option<QueryServiceError>,
    ordinary_failure: Option<QueryServiceError>,
    health: Option<StatementBackendHealthFailure>,
    closed: bool,
}
impl Source {
    fn health(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.execute.health())
            .or_else(|| self.reconcile.health())
            .or_else(|| self.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                self.metadata_cpu
                    .as_ref()
                    .and_then(|cpu| cpu.local_failure())
                    .map(|cause| {
                        StatementBackendHealthFailure::actual_exit_unproven(
                            "table mutation metadata CPU exit is unproven",
                            cause,
                        )
                    })
            })
    }
    fn effect(&self) -> Option<Effect> {
        let initial = self
            .execute
            .receiving
            .observation()
            .initial_create()
            .is_some()
            .then_some(Effect::KnownCommitted);
        Effect::combine(initial, self.publication_effect())
    }
    fn publication_effect(&self) -> Option<Effect> {
        if self.execute.applied() || self.reconcile.applied() {
            return Some(Effect::KnownCommitted);
        }
        match self.resolved.as_ref() {
            Some(ResolvedCatalogMutation::KnownCommitted(completed)) => match completed.effect {
                ExternalMutationEffect::Applied => Some(Effect::KnownCommitted),
                ExternalMutationEffect::NoOp => None,
            },
            Some(ResolvedCatalogMutation::KnownUncommitted { .. }) => {
                Some(Effect::KnownUncommitted)
            }
            Some(
                ResolvedCatalogMutation::CommitUnknown { .. }
                | ResolvedCatalogMutation::ContractFailure { .. },
            ) => Some(Effect::CommitUnknown),
            // None means no supplied fact; it is never proof of non-commit.
            None if self.execute.possible_send() => Some(Effect::CommitUnknown),
            None => None,
        }
    }
    fn fail_before_call(&mut self, error: QueryServiceError) {
        assert!(!self.execute.started, "do not replace a Connector verdict");
        self.before_call_failure.get_or_insert(error);
    }
    fn setup(&mut self, owner: &mut GovernedActionContext<'_>) {
        if self.setup_attempted || self.before_call_failure.is_some() {
            return;
        }
        self.setup_attempted = true;
        let result = (|| {
            let pending = self.pending.as_ref().expect("one original table input");
            let dependencies = pending
                .binding
                .mutation()
                .initial_dependencies()
                .map_err(command_error_from_connector)?;
            let original = owner
                .execution_owner_slot()
                .as_ref()
                .ok_or_else(|| work_command(StatementError::Conflict))?;
            if !original.same_statement(self.command.scope()) {
                return Err(work_command(StatementError::Conflict));
            }
            if let Some(io) = self.io.as_ref() {
                io.check_original_positive_owner(original)
                    .map_err(work_command)?;
                // The original LIKE Source already activated this Root.
                // The Connector extends that admission when routing each
                // actual target request.
                self.bootstrap_ready = true;
            } else {
                self.io = Some(
                    MetadataIoAdmission::for_original_source(original, dependencies)
                        .map_err(work_command)?,
                );
            }
            Ok::<_, CommandError>(())
        })();
        if let Err(error) = result {
            self.fail_before_call(product_command_service_error(error));
        }
    }
    fn start_execute(&mut self) {
        // The actual bootstrap installs the original Root's dependencies.
        // Authenticate the CPU author only after that paid phase is ready.
        let result = (|| {
            let pending = self.pending.as_ref().expect("one original table input");
            let port = match (&pending.binding, &self.metadata_cpu_source) {
                (MutationBinding::Table(_), Some((cpu, runtime))) => Some(
                    cpu.planning_metadata_cpu_port(
                        self.command.scope(),
                        self.window.clone(),
                        pending.binding.planning(),
                        self.cancellation.clone(),
                        runtime.clone(),
                        self.wake.clone(),
                    )
                    .map_err(work_command)?,
                ),
                (MutationBinding::Namespace(_), None) => None,
                (MutationBinding::Table(table), None) if table.mutation().direct_ddl() => None,
                _ => return Err(work_command(StatementError::Conflict)),
            };
            self.metadata_cpu.clone_from(&port);
            let PreparedTableMutationInput {
                binding,
                mut original_request,
                mut execute_request,
            } = self
                .pending
                .take()
                .expect("one original prepared mutation input");
            // Both requests retain the CPU-prepared bodies. Bind only the
            // original Source ports required by this operation.
            let context = original_request
                .context
                .with_io_admission(self.io.as_ref().unwrap().clone());
            let context = match port {
                Some(port) => context.with_metadata_cpu(port),
                None => context,
            };
            let credentials = matches!(
                original_request.operation,
                ConnectorCatalogMutationOperation::CreateTable { .. }
            )
            .then(|| CatalogMutationCredentials::new(original_request.operation_id));
            let context = match &credentials {
                Some(owner) => {
                    novarocks_query::preparation::request::context_for_planning_pin_typed(
                        binding.planning(),
                        owner.bind(context),
                    )
                    .map_err(command_error_from_connector)?
                }
                None => context,
            };
            original_request.context = context.clone();
            execute_request.context = context;
            let input = Arc::new(Input {
                binding,
                request: original_request,
                _credentials: credentials,
            });
            self.input = Some(input.clone());
            self.execute
                .start_execute(input, execute_request, self.alter_guard.take());
            Ok::<_, CommandError>(())
        })();
        if let Err(error) = result {
            self.fail_before_call(product_command_service_error(error));
        }
    }
    fn progress_io(&mut self, owner: &mut GovernedActionContext<'_>, cx: &mut Context<'_>) {
        let Some(io) = self.io.as_ref() else {
            return;
        };
        let result = if self.bootstrap_ready {
            io.poll_actual_progress_continuing(cx)
        } else if self.before_call_failure.is_none() {
            match owner.execution_owner_slot().as_ref() {
                Some(original) => io.poll_progress(original, cx),
                None => Err(StatementError::Conflict),
            }
        } else {
            return;
        };
        match result {
            Ok(ready) => self.bootstrap_ready |= ready,
            Err(error) => {
                self.ordinary_failure
                    .get_or_insert_with(|| work_service(error.clone()));
                if !self.execute.started {
                    self.fail_before_call(work_service(error));
                }
            }
        }
    }
    fn select(&mut self) {
        if self.resolved.is_some() || !self.execute.started || !self.execute.closed() {
            return;
        }
        if let Some(error) = self.execute.guard_refusal() {
            assert!(
                !self.execute.possible_send(),
                "guard refusal precedes Connector mutation"
            );
            self.before_call_failure
                .get_or_insert_with(|| error.clone());
            return;
        }
        if self.initial_unknown.is_none() {
            match self.execute.outcome() {
                Ok(unknown @ Outcome::CommitUnknown { .. }) => self.initial_unknown = Some(unknown),
                Ok(outcome) => {
                    self.resolved = Some(resolve(outcome));
                    return;
                }
                Err(error) => {
                    // A raw failure supplies no positive non-publication
                    // evidence. Do not infer it from factory entry or text.
                    self.resolved = Some(ResolvedCatalogMutation::ContractFailure {
                        error,
                        send_state: MutationSendState::PossiblySent,
                    });
                    return;
                }
            }
        }
        if !self.reconcile.started {
            let Some(Outcome::CommitUnknown { evidence, .. }) = self.initial_unknown.as_ref()
            else {
                unreachable!()
            };
            self.reconcile
                .start_reconcile(self.input.as_ref().unwrap().clone(), evidence.clone());
        }
        if !self.reconcile.closed() {
            return;
        }
        // Preserve the original one-observation policy, including its raw
        // failure and evidence when observation is negative or refuses.
        self.resolved = Some(select_recovery(
            self.initial_unknown.as_ref().unwrap(),
            self.reconcile.outcome(),
        ));
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.closed {
            return Poll::Ready(());
        }
        if self.health().is_some() || !self.execute.closed() || !self.reconcile.closed() {
            return Poll::Pending;
        }
        if let Some(cpu) = self.metadata_cpu.as_ref() {
            match cpu.poll_closed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    // A failed close is not an actual-exit receipt, even if
                    // the Connector business result is already available.
                    self.health = Some(StatementBackendHealthFailure::actual_exit_unproven(
                        "table mutation metadata CPU close is unproven",
                        Arc::new(error),
                    ));
                    return Poll::Pending;
                }
                Poll::Ready(Ok(())) => {}
            }
            if self.health().is_some() {
                return Poll::Pending;
            }
        }
        if let Some(io) = self.io.as_ref() {
            let withdrawn = if !self.bootstrap_ready && !self.execute.started {
                match io.withdraw_unstarted_in() {
                    Ok(Some(observed)) => {
                        if let Some(error) = observed.into_ordinary_failure() {
                            self.ordinary_failure
                                .get_or_insert_with(|| work_service(error));
                        }
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        self.health = Some(StatementBackendHealthFailure::actual_exit_unproven(
                            "table metadata bootstrap withdrawal is unproven",
                            Arc::new(error),
                        ));
                        return Poll::Pending;
                    }
                }
            } else {
                false
            };
            if !withdrawn {
                match io.poll_actual_quiescent_continuing(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(health)) => {
                        self.health = Some(health);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(observed)) => {
                        if let Some(error) = observed.into_ordinary_failure() {
                            self.ordinary_failure
                                .get_or_insert_with(|| work_service(error));
                        }
                    }
                }
            }
        }
        // The I/O owner still retains its independent cleanup diagnostic;
        // do not invent another business verdict from that secondary fact.
        self.closed = true;
        Poll::Ready(())
    }
    fn result(&mut self) -> Result<StatementActionValue, QueryServiceError> {
        assert!(self.closed, "result follows actual quiescence");
        let primary = match self.resolved.clone() {
            Some(resolved) => match self.input.as_ref().map(|input| &input.request.operation) {
                Some(ConnectorCatalogMutationOperation::DropNamespace { namespace, .. }) => {
                    crate::connector::mutation::present_drop_namespace_result(
                        &namespace.namespace,
                        resolved,
                    )
                }
                _ => present_catalog_mutation_command_result(resolved),
            }
            .map(|_| StatementActionValue::Ok(StatementCommandCompletion::empty()))
            .map_err(product_command_service_error),
            None => Err(self
                .before_call_failure
                .take()
                .expect("pre-call refusal or Connector verdict")),
        };
        // Cleanup can fail a successful command without erasing the effect.
        let selected = match primary {
            Ok(value) => self.ordinary_failure.take().map_or(Ok(value), Err),
            error => error,
        };
        // Validated Applied evidence also survives a later contract refusal.
        // Failure class and actual external-effect knowledge stay separate.
        selected.map_err(|error| match self.effect() {
            Some(effect) => error.attach_external_effect_disposition(effect),
            None => error,
        })
    }
}

struct Action {
    source: Option<Box<Source>>,
    delivered: bool,
    effect: Option<Effect>,
}
impl GovernedStatementAction for Action {
    fn external_effect_disposition(&self) -> Option<Effect> {
        self.source
            .as_ref()
            .and_then(|source| source.effect())
            .or(self.effect)
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.source.as_ref().and_then(|source| source.health())
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if !self.delivered {
            return Ok(());
        }
        if target.is_some() {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "table mutation residual receiver is occupied",
                Arc::new(StatementError::Conflict),
            ));
        }
        *target = self
            .source
            .take()
            .map(|source| source as Box<dyn GovernedStatementResidual>);
        Ok(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        assert!(!self.delivered, "one governed table command result");
        let source = self.source.as_mut().expect("same table mutation Source");
        source.wake.0.register(cx.waker());
        if source.health().is_some() {
            return Poll::Pending;
        }
        if !source.execute.started && source.before_call_failure.is_none() {
            if let Some(reason) = owner.cancellation().reason() {
                source.fail_before_call(governed_cancellation_error(reason));
            }
            if !source.window.belongs_to(owner.scope().results()) {
                source.fail_before_call(work_service(StatementError::Conflict));
            }
        }
        source.setup(owner);
        source.progress_io(owner, cx);
        if source.bootstrap_ready && source.before_call_failure.is_none() && !source.execute.started
        {
            source.start_execute();
        }
        source.execute.poll(cx);
        source.select();
        source.reconcile.poll(cx);
        source.select();
        // The Connector poll may have published another request to this SAME
        // admission. A borrowed wait cancellation never drops these futures.
        source.progress_io(owner, cx);
        if source.health().is_some() {
            return Poll::Pending;
        }
        if source.resolved.is_none() && source.before_call_failure.is_none() {
            return Poll::Pending;
        }
        if let Some(error) = &source.before_call_failure {
            owner.query_cancellation().fail(error);
        } else if let Some(resolved) = source.resolved.clone()
            && let Err(error) = present_catalog_mutation_command_result(resolved)
        {
            owner
                .query_cancellation()
                .fail(&product_command_service_error(error));
        }
        std::task::ready!(source.poll_closed(cx));
        self.effect = source.effect();
        self.delivered = true;
        Poll::Ready(source.result())
    }
}
impl GovernedStatementResidual for Source {
    fn local_cleanup_pending(&self) -> bool {
        true
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        if let Some(health) = self.health() {
            return Poll::Ready(Err(health));
        }
        self.poll_closed(cx)
            .map(|()| Ok(ResidualDisposition::Retired))
    }
}
fn select_recovery(
    original: &Outcome,
    recovery: Result<Outcome, ConnectorError>,
) -> ResolvedCatalogMutation {
    match recovery {
        Ok(Outcome::KnownUncommitted { .. }) | Err(_) => resolve(original.clone()),
        Ok(outcome) => resolve(outcome),
    }
}
fn resolve(outcome: Outcome) -> ResolvedCatalogMutation {
    match outcome {
        Outcome::KnownCommitted {
            effect,
            finalization,
            cleanup,
            ..
        } => ResolvedCatalogMutation::KnownCommitted(CompletedCatalogMutation {
            effect,
            finalization,
            cleanup,
        }),
        Outcome::KnownUncommitted { failure, cleanup } => {
            ResolvedCatalogMutation::KnownUncommitted { failure, cleanup }
        }
        Outcome::CommitUnknown { failure, evidence } => {
            ResolvedCatalogMutation::CommitUnknown { failure, evidence }
        }
    }
}
fn work_command(error: StatementError) -> CommandError {
    CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
}
fn work_service(error: StatementError) -> QueryServiceError {
    product_command_service_error(work_command(error))
}

/// The original planning CPU must have constructed this prepared input and
/// actually closed before handoff. This Action only moves its request bodies;
/// it constructs no parser AST, generation, Root or result window.
pub(crate) fn prepare(
    prepared: PreparedTableMutationInput,
    continued_io: Option<Arc<MetadataIoAdmission>>,
    command: CommandContext,
    cpu: InternalResultCpu,
    cancellation: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    mv_guard: &AlterTableMvGuard,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    let guard = prepared.requires_guard().then(|| mv_guard.clone());
    prepare_owned(
        prepared,
        continued_io,
        command,
        cpu,
        cancellation,
        runtime,
        guard,
    )
    .map(|action| Box::new(action) as Box<dyn GovernedStatementAction>)
}

fn prepare_owned(
    prepared: PreparedTableMutationInput,
    continued_io: Option<Arc<MetadataIoAdmission>>,
    command: CommandContext,
    cpu: InternalResultCpu,
    cancellation: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    guard: Option<AlterTableMvGuard>,
) -> Result<Action, CommandError> {
    prepare_mutation_owned(
        prepared,
        continued_io,
        command,
        Some((cpu, runtime)),
        cancellation,
        guard,
    )
}

pub(crate) fn prepare_namespace(
    prepared: PreparedTableMutationInput,
    command: CommandContext,
    cancellation: QueryCancellationView,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    prepare_mutation_owned(prepared, None, command, None, cancellation, None)
        .map(|action| Box::new(action) as Box<dyn GovernedStatementAction>)
}

fn prepare_mutation_owned(
    prepared: PreparedTableMutationInput,
    continued_io: Option<Arc<MetadataIoAdmission>>,
    command: CommandContext,
    metadata_cpu_source: Option<(InternalResultCpu, tokio::runtime::Handle)>,
    cancellation: QueryCancellationView,
    alter_guard: Option<AlterTableMvGuard>,
) -> Result<Action, CommandError> {
    let requires_guard = prepared.requires_guard();
    if requires_guard != alter_guard.is_some() {
        return Err(work_command(StatementError::Conflict));
    }
    let window = command
        .result_window_alias()
        .ok_or_else(|| work_command(StatementError::Conflict))?;
    if !window.belongs_to(command.scope().results()) {
        return Err(work_command(StatementError::Conflict));
    }
    Ok(Action {
        source: Some(Box::new(Source {
            pending: Some(prepared),
            input: None,
            command,
            window,
            metadata_cpu_source,
            cancellation,
            wake: Arc::new(Wake::default()),
            io: continued_io,
            metadata_cpu: None,
            setup_attempted: false,
            bootstrap_ready: false,
            execute: Call::default(),
            alter_guard,
            reconcile: Call::default(),
            initial_unknown: None,
            resolved: None,
            before_call_failure: None,
            ordinary_failure: None,
            health: None,
            closed: false,
        })),
        delivered: false,
        effect: None,
    })
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use novarocks_connector_api::connector::*;
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorName, ConnectorTableIdentity,
        DdlPropertyChange, DdlPropertyValue, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };
    use std::{
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
        task::Waker,
    };

    struct Connector {
        descriptor: CatalogConnectorBinding,
        epoch: LocalConnectorBindingEpoch,
        released: AtomicBool,
        calls: AtomicUsize,
        drops: AtomicUsize,
        original: Arc<u8>,
        raw_error: bool,
        panic_drop: bool,
        effect: ExternalMutationEffect,
    }
    impl Connector {
        fn new(raw_error: bool, panic_drop: bool) -> Arc<Self> {
            Arc::new(Self {
                descriptor: CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("iceberg").unwrap(),
                    catalog_name: CatalogName::parse("c").unwrap(),
                },
                epoch: novarocks_connector_types::testkit::local_connector_binding_epoch(),
                released: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
                drops: AtomicUsize::new(0),
                original: Arc::new(7),
                raw_error,
                panic_drop,
                effect: ExternalMutationEffect::Applied,
            })
        }
        fn call(self: &Arc<Self>) -> Call {
            self.call_with_guard(None::<std::future::Ready<Result<(), QueryServiceError>>>)
        }
        fn call_with_guard(
            self: &Arc<Self>,
            guard: Option<impl Future<Output = Result<(), QueryServiceError>> + Send + 'static>,
        ) -> Call {
            let session = ConnectorCatalogMutationSession::new(
                self.descriptor.clone(),
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                self.epoch,
                self.clone(),
                || {},
            )
            .unwrap();
            let request = ConnectorCatalogMutationRequest {
                operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
                target: LocalConnectorBindingKey {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    incarnation: self.epoch,
                },
                operation: if guard.is_some() {
                    ConnectorCatalogMutationOperation::SetTableProperties {
                        mv_scope: None,
                        expected_mv: None,
                        table: ConnectorTableIdentity {
                            catalog_name: self.descriptor.catalog_name.clone(),
                            namespace: Arc::from("db"),
                            table: Arc::from("t"),
                        },
                        properties: vec![(
                            Arc::from("gc_enabled"),
                            DdlPropertyChange::Set(DdlPropertyValue::Boolean(false)),
                        )]
                        .into(),
                    }
                } else {
                    ConnectorCatalogMutationOperation::CreateTable {
                        replacement: None,
                        table: ConnectorTableIdentity {
                            catalog_name: self.descriptor.catalog_name.clone(),
                            namespace: Arc::from("db"),
                            table: Arc::from("t"),
                        },
                        columns: Vec::new(),
                        comment: None,
                        properties: Vec::new(),
                        policy: novarocks_connector_types::CreatePolicy::FailIfExists,
                    }
                },
                context: ConnectorRequestContext::try_new(
                    std::time::Instant::now() + std::time::Duration::from_secs(30),
                    novarocks_resource_api::stop::StopSource::new().view(),
                    novarocks_connector_types::testkit::statement_operation_identity(),
                )
                .unwrap(),
            };
            let mut call = Call::default();
            let receiving = call.receiving.clone();
            // Exercise the actual SPI original child and the Action's exact
            // Poll/Drop custody. This is not a metadata CPU fixture.
            let execute = async move { session.execute_async_in(request, &receiving).await };
            if let Some(guard) = guard {
                call.start_guarded(guard, execute);
            } else {
                call.started = true;
                call.future = Some(Box::pin(
                    async move { CallResult::Connector(execute.await) },
                ));
            }
            call
        }
    }
    impl ConnectorCatalogMutation for Connector {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.epoch
        }
        fn execute(&self, _: ConnectorCatalogMutationRequest) -> Result<Outcome, ConnectorError> {
            panic!("no synchronous fallback")
        }
        fn reconcile(
            &self,
            _: ConnectorCatalogMutationReconcileRequest,
        ) -> Result<Outcome, ConnectorError> {
            panic!("no replay")
        }
        fn execute_async<'a>(
            &'a self,
            request: ConnectorCatalogMutationRequest,
            receiving: &'a ConnectorCatalogMutationReceiving,
        ) -> Pin<Box<dyn Future<Output = Result<Outcome, ConnectorError>> + Send + 'a>> {
            assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
            receiving
                .retain_original_owner(ConnectorProcessLocalPayload::new(
                    request.target.clone(),
                    self.original.clone(),
                ))
                .unwrap();
            Box::pin(Child {
                connector: self,
                request,
                receiving,
            })
        }
    }
    struct Child<'a> {
        connector: &'a Connector,
        request: ConnectorCatalogMutationRequest,
        receiving: &'a ConnectorCatalogMutationReceiving,
    }
    impl Future for Child<'_> {
        type Output = Result<Outcome, ConnectorError>;
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            let receipt = ConnectorCatalogMutationReceipt::try_new(
                this.connector.descriptor.clone(),
                this.connector.epoch,
                this.request.operation_id,
                this.request.operation.kind(),
                None,
            )
            .unwrap();
            if !this.connector.raw_error && this.connector.effect == ExternalMutationEffect::Applied
            {
                this.receiving.record_applied_receipt(&receipt).unwrap();
            }
            if !this.connector.released.load(Ordering::Acquire) {
                return Poll::Pending;
            }
            if this.connector.raw_error {
                return Poll::Ready(Err(ConnectorError::from_domain(
                    ConnectorErrorKind::ResourceExhausted,
                    StatementError::Capacity("original table call refusal"),
                )));
            }
            Poll::Ready(Ok(Outcome::KnownCommitted {
                effect: this.connector.effect,
                receipt,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
            }))
        }
    }
    impl Drop for Child<'_> {
        fn drop(&mut self) {
            assert!(self.receiving.observation().raw_outcome().is_some());
            self.connector.drops.fetch_add(1, Ordering::SeqCst);
            assert!(
                !self.connector.panic_drop,
                "actual Connector child destructor failure"
            );
        }
    }
    #[test]
    fn borrowed_wait_does_not_replace_applied_original_or_certify_exit() {
        let connector = Connector::new(false, false);
        let mut call = connector.call();
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut borrowed = Box::pin(std::future::poll_fn(|cx| {
                call.poll(cx);
                Poll::<()>::Pending
            }));
            assert!(borrowed.as_mut().poll(&mut cx).is_pending());
        }
        assert!(call.applied());
        assert!(!call.closed());
        assert_eq!(connector.calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.drops.load(Ordering::SeqCst), 0);
        {
            let observed = call.receiving.observation();
            let actual = observed.original_owner().unwrap().value::<u8>("c").unwrap();
            assert!(Arc::ptr_eq(actual, &connector.original));
            assert!(!observed.connector_call_exited());
        }
        connector.released.store(true, Ordering::Release);
        call.poll(&mut cx);
        assert!(call.closed());
        assert!(matches!(
            call.outcome(),
            Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            })
        ));
        assert_eq!(connector.drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn alter_guard_refusal_has_no_connector_call_and_requires_actual_exit() {
        let connector = Connector::new(false, false);
        let guard_ready = Arc::new(AtomicBool::new(false));
        let guard_view = guard_ready.clone();
        let mut call = connector.call_with_guard(Some(std::future::poll_fn(move |_| {
            if !guard_view.load(Ordering::Acquire) {
                return Poll::Pending;
            }
            Poll::Ready(Err(novarocks_query::command_result::internal_error(
                "original MV guard refused",
            )))
        })));
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut borrowed = Box::pin(std::future::poll_fn(|cx| {
                call.poll(cx);
                Poll::<()>::Pending
            }));
            assert!(borrowed.as_mut().poll(&mut cx).is_pending());
        }
        assert!(!call.possible_send());
        assert!(!call.closed());
        assert_eq!(connector.calls.load(Ordering::SeqCst), 0);
        guard_ready.store(true, Ordering::Release);
        call.poll(&mut cx);
        assert!(call.closed());
        assert!(!call.possible_send());
        assert_eq!(
            call.guard_refusal().unwrap().message(),
            "original MV guard refused"
        );
        assert_eq!(connector.calls.load(Ordering::SeqCst), 0);
        assert_eq!(connector.drops.load(Ordering::SeqCst), 0);
    }
    #[test]
    fn ordinary_table_proceeds_only_after_the_guard_opens() {
        let connector = Connector::new(false, false);
        let guard_ready = Arc::new(AtomicBool::new(false));
        let guard_view = guard_ready.clone();
        let mut call = connector.call_with_guard(Some(std::future::poll_fn(move |_| {
            if guard_view.load(Ordering::Acquire) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })));
        let mut cx = Context::from_waker(Waker::noop());
        call.poll(&mut cx);
        assert!(!call.possible_send());
        assert_eq!(connector.calls.load(Ordering::SeqCst), 0);
        guard_ready.store(true, Ordering::Release);
        call.poll(&mut cx);
        assert!(call.possible_send());
        assert!(!call.closed());
        assert_eq!(connector.calls.load(Ordering::SeqCst), 1);
        connector.released.store(true, Ordering::Release);
        call.poll(&mut cx);
        assert!(call.closed());
        assert!(matches!(call.outcome(), Ok(Outcome::KnownCommitted { .. })));
        assert_eq!(connector.drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn actual_noop_is_not_inferred_from_a_missing_applied_receipt() {
        let mut connector = Connector::new(false, false);
        Arc::get_mut(&mut connector).unwrap().effect = ExternalMutationEffect::NoOp;
        let mut call = connector.call();
        let mut cx = Context::from_waker(Waker::noop());
        call.poll(&mut cx);
        assert!(!call.applied());
        assert!(!call.closed());
        connector.released.store(true, Ordering::Release);
        call.poll(&mut cx);
        assert!(call.closed());
        assert!(matches!(
            call.outcome(),
            Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                ..
            })
        ));
        assert_eq!(connector.calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn raw_error_is_not_an_uncommitted_proof_and_keeps_original_typed_cause() {
        let connector = Connector::new(true, false);
        let mut call = connector.call();
        connector.released.store(true, Ordering::Release);
        call.poll(&mut Context::from_waker(Waker::noop()));
        assert!(call.closed());
        assert!(!call.applied());
        let raw = call.outcome().unwrap_err();
        let expected = std::error::Error::source(&raw)
            .unwrap()
            .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
            .unwrap()
            .clone();
        let projected =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::ContractFailure {
                error: raw,
                send_state: MutationSendState::PossiblySent,
            })
            .unwrap_err();
        let custody = std::error::Error::source(projected.failure_cause().unwrap()).unwrap();
        let primary = std::error::Error::source(custody)
            .unwrap()
            .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
            .unwrap();
        assert_eq!(primary, &expected);
        assert_eq!(
            projected.external_effect_disposition(),
            Some(Effect::CommitUnknown)
        );
        assert!(call.receiving.observation().raw_outcome().is_some());
    }
    #[test]
    fn connector_drop_panic_retains_raw_applied_fact_and_refuses_actual_exit() {
        let connector = Connector::new(false, true);
        let mut call = connector.call();
        connector.released.store(true, Ordering::Release);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            call.poll(&mut Context::from_waker(Waker::noop()));
        }));
        assert!(panic.is_err());
        assert!(call.applied());
        assert!(call.health().is_some());
        assert!(!call.closed());
        assert!(call.receiving.foreign_exit_unproven());
        assert!(matches!(
            call.receiving.observation().raw_outcome(),
            Some(Ok(Outcome::KnownCommitted { .. }))
        ));
        call.poll(&mut Context::from_waker(Waker::noop()));
        assert_eq!(connector.calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn negative_or_failed_observation_keeps_original_unknown_identity() {
        let connector = Connector::new(false, false);
        let evidence = ExternalMutationEvidence::try_new(
            1,
            connector.descriptor.clone(),
            connector.epoch,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            "create-table",
            bytes::Bytes::from_static(b"original"),
        )
        .unwrap();
        let original_failure = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "original lost response",
        );
        let original = Outcome::CommitUnknown {
            failure: original_failure.clone(),
            evidence: evidence.clone(),
        };
        let negative = Outcome::KnownUncommitted {
            failure: ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Conflict,
                "not observed",
            ),
            cleanup: ExternalMutationFinalization::Complete,
        };
        for recovery in [
            Ok(negative),
            Err(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "observation unavailable",
            )),
        ] {
            let ResolvedCatalogMutation::CommitUnknown {
                failure,
                evidence: retained,
            } = select_recovery(&original, recovery)
            else {
                panic!("original unknown must remain");
            };
            assert_eq!(failure, original_failure);
            assert_eq!(retained, evidence);
        }
    }
}

#[cfg(test)]
mod composition_tests;
