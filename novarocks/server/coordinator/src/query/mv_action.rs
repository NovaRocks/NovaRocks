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

//! The original SQL Root owns the entire serial MV command and every tail.
//! A data-producing step alone borrows the common stage author.

mod control;
pub(crate) use control::{
    observed_drop_storage, public_drop_aggregate, public_name_no_longer_owns_storage,
};
mod control_create;
pub(crate) use control::{MvControlRequest, PublicMvDdl};
mod rpc;
mod step;

use crate::mv::domain::application::MvRepartitionFields;
use crate::mv::domain::{application::MvRefreshRequest, iceberg_refresh::IcebergMvCorePorts};
use crate::query_execution::{
    completion_facts::CompletionFactOwners, logical_execution::LogicalExecutionLauncher,
    maintenance::io_admission::MetadataIoAdmission, mv_write::MvRefreshProviderActivation,
};
use crate::state_store::execution::{StateStoreOriginalBinding, StateStoreOriginalOwner};
use novarocks_mv::{
    activity::MvActivityOwner,
    service::{MvKeyedProductService, MvProductOperations},
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::{
        CommandError, CommandErrorKind, StatementBackendHealthFailure,
        StatementExternalEffectDisposition,
    },
    cancellation::QueryCancellationView,
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_connector_types::ConnectorInstanceId;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_sql::planning::mv::SqlMvTarget;
use novarocks_workload_control::{WorkError, WorkScope};
use std::{
    sync::Arc,
    task::{Context, Poll},
};

/// Process composition leaves only. No query admission, owner or runtime is
/// created by copying these handles into the original command.
#[derive(Clone)]
pub(crate) struct MvExecutionServices {
    pub(crate) query_memory_budget_bytes: u64,
    #[cfg(novarocks_dev_controls)]
    pub(crate) controls: Option<Arc<crate::mv::test_controls::MvTestControls>>,
    pub(crate) launcher: Arc<dyn LogicalExecutionLauncher>,
    pub(crate) completion: CompletionFactOwners,
    pub(crate) connector_control: Arc<novarocks_catalog::ConnectorControlHost>,
    pub(crate) blocking: crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
    pub(crate) data: crate::rpc::data_runtime::CoordinatorDataRuntime,
    pub(crate) state_store: Option<StateStoreOriginalBinding>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MvCommandCompletion {
    pub(crate) performed_publication: bool,
}
#[derive(Default)]
struct MvCommandCompletionFacts {
    completed: std::sync::OnceLock<MvCommandCompletion>,
    failure: std::sync::OnceLock<crate::mv::domain::application::MvApplicationError>,
}
#[derive(Clone, Default)]
pub(crate) struct MvCommandCompletionReceiving(Arc<MvCommandCompletionFacts>);
impl MvCommandCompletionReceiving {
    #[cfg(test)]
    pub(crate) fn observed(&self) -> Option<&MvCommandCompletion> {
        self.0.completed.get()
    }
    #[cfg(test)]
    pub(crate) fn observed_failure(
        &self,
    ) -> Option<&crate::mv::domain::application::MvApplicationError> {
        self.0.failure.get()
    }
    fn receive_selected_failure(&self, selected: &Result<(), MvPhaseFailure>) {
        if let Err(MvPhaseFailure {
            domain: Some(domain),
            ..
        }) = selected
        {
            self.0.failure.get_or_init(|| domain.clone());
        }
    }
}

/// A phase business result keeps the original domain policy next to its
/// service projection. control failures without a domain remain None.
#[derive(Clone, Debug)]
pub(super) struct MvPhaseFailure {
    service: QueryServiceError,
    domain: Option<crate::mv::domain::application::MvApplicationError>,
}
impl From<QueryServiceError> for MvPhaseFailure {
    fn from(service: QueryServiceError) -> Self {
        Self {
            service,
            domain: None,
        }
    }
}

/// Classify original evidence before rendering SQL or feeding the retry owner.
pub(crate) fn classify_refresh_execution_failure(
    error: &QueryServiceError,
) -> novarocks_mv::refresh_failure::MvRefreshFailureClass {
    use novarocks_failure_types::{FailureClass, FailureProjection, ResourceScope};
    use novarocks_mv::refresh_failure::MvRefreshFailureClass as Class;
    use novarocks_connector_types::ConnectorErrorKind;

    let cause = error.failure_cause();
    let fact = error
        .execution_failure()
        .map(|failure| failure.fact())
        .or_else(|| cause.map(|cause| cause.failure_fact()));
    if cause
        .and_then(|cause| cause.downcast_ref::<WorkError>())
        .is_some_and(|error| {
            matches!(
                error,
                WorkError::Capacity(_) | WorkError::CapacityWaitTimeout
            )
        })
    {
        return Class::TemporaryShortage;
    }
    if let Some(fact) = fact {
        if fact.reason() == ConnectorErrorKind::Unavailable.failure_fact().reason() {
            return Class::TemporaryShortage;
        }
        match fact
            .resource()
            .and_then(|resource| resource.constraint_scope)
        {
            Some(ResourceScope::Query) => return Class::RecoveryUnavailable,
            Some(ResourceScope::Process) => return Class::TemporaryShortage,
            _ => {}
        }
        if fact.class() == FailureClass::Data
            || fact.reason() == ConnectorErrorKind::Unsupported.failure_fact().reason()
        {
            return Class::InvalidDataOrFormat;
        }
    }
    Class::IncompleteEvidence
}

#[derive(Clone)]
pub(crate) struct CreateRequest {
    pub(crate) target: SqlMvTarget,
    pub(crate) statement: crate::mv::domain::application::MvCreateStatement,
}

pub(crate) enum MvCommandRequest {
    Create(Box<CreateRequest>),
    Control(MvControlRequest),
    Refresh {
        statement: MvRefreshRequest,
        requested: SqlMvTarget,
        session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
        procedure_presentation: Option<novarocks_result_types::ClientPresentationFamily>,
    },
    Repartition {
        statement: MvRefreshRequest,
        target: SqlMvTarget,
        fields: MvRepartitionFields,
    },
}
impl MvCommandRequest {
    fn target(&self) -> &SqlMvTarget {
        match self {
            Self::Create(request) => &request.target,
            Self::Control(request) => request.target(),
            Self::Refresh { requested, .. } => requested,
            Self::Repartition { target, .. } => target,
        }
    }
    fn owner(&self) -> MvActivityOwner {
        match self {
            Self::Create(_) => MvActivityOwner::Create,
            Self::Control(request) => request.owner(),
            Self::Refresh { .. } => MvActivityOwner::ManualRefresh,
            Self::Repartition { .. } => MvActivityOwner::Repartition,
        }
    }
}
pub(super) enum StepRequest {
    Create(Box<CreateRequest>),
    Control(MvControlRequest),
    Iceberg {
        target: SqlMvTarget,
        statement: MvRefreshRequest,
        repartition: Option<MvRepartitionFields>,
        replay: Option<Arc<crate::mv::domain::refresh::pending_fence::PendingFence>>,
    },
}

struct CommandInput {
    state_store: StateStoreOriginalBinding,
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshProviderActivation>,
    product: Arc<MvProductOperations>,
    services: MvExecutionServices,
    request: MvCommandRequest,
    execution: QueryExecutionContext,
}
#[derive(Debug, Default)]
struct MvWake(futures::task::AtomicWaker);
impl crate::wake::StatusIntakeWake for MvWake {
    fn wake(&self) {
        self.0.wake();
    }
}
struct MvAction {
    original: Option<MvCommandOriginal>,
}
struct MvResidual {
    original: MvCommandOriginal,
}

/// The old dependency tail remains in this SAME Root while the next serial
/// step advances. The vector records actual prior Sources, not extra permits.
struct MvCommandOriginal {
    input: Arc<CommandInput>,
    root: WorkScope,
    origin: novarocks_workload_control::ResultWindowAlias,
    retained_health: StatementBackendHealthFailure,
    wake: Arc<MvWake>,
    io: Option<Arc<MetadataIoAdmission>>,
    store: Option<StateStoreOriginalOwner>,
    steps: std::collections::VecDeque<StepRequest>,
    active: Option<step::MvStepOriginal>,
    retry: Option<RefreshRetryWait>,
    retries: u32,
    retired: Vec<step::MvStepOriginal>,
    context_for_next: ConnectorRequestContext,
    progress_refusal: Option<WorkError>,
    initialized: bool,
    selected: Option<Result<(), MvPhaseFailure>>,
    health: Option<StatementBackendHealthFailure>,
    completion: MvCommandCompletionReceiving,
    performed_publication: bool,
    refresh_rows: Option<u64>,
    refresh_proved_no_change: bool,
    #[cfg(novarocks_dev_controls)]
    exit_observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

struct RefreshRetryWait {
    request: StepRequest,
    delay: std::pin::Pin<Box<tokio::time::Sleep>>,
    failure: MvPhaseFailure,
}

pub(crate) fn prepare(
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshProviderActivation>,
    product: Arc<MvKeyedProductService>,
    services: MvExecutionServices,
    request: MvCommandRequest,
    execution: QueryExecutionContext,
    context: ConnectorRequestContext,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    prepare_in(
        current_catalog,
        current_database,
        ports,
        activation,
        product.original_operations(),
        services,
        request,
        execution,
        context,
        MvCommandCompletionReceiving::default(),
    )
}

pub(crate) fn prepare_in(
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshProviderActivation>,
    product: Arc<MvProductOperations>,
    services: MvExecutionServices,
    request: MvCommandRequest,
    execution: QueryExecutionContext,
    context: ConnectorRequestContext,
    completion: MvCommandCompletionReceiving,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    let target = request.target();
    let catalog = target
        .catalog
        .as_deref()
        .or(current_catalog.as_deref())
        .unwrap_or(novarocks_catalog_types::naming::DEFAULT_CATALOG);
    if novarocks_sql::system_table::is_system_table_name(catalog, &target.database) {
        return Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "system catalogs and information_schema are read-only",
        ));
    }
    let state_store = services.state_store.clone().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "MV refresh requires a configured StateStore",
        )
    })?;
    let capacity = execution.result_capacity().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "MV command has no original admitted Root",
        )
    })?;
    let root = capacity.root_scope().clone();
    let origin = capacity.try_window_alias().map_err(|error| {
        CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
    })?;
    // This is only a borrowed original identity. No window/position is
    // acquired until a real data assembly reaches MvPhase.
    let context_for_next = context;
    #[cfg(novarocks_dev_controls)]
    let exit_observation = if matches!(&request, MvCommandRequest::Refresh { .. }) {
        execution
            .test_statement_nomination()
            .and_then(|nomination| services.launcher.resolve_statement_observation(nomination))
    } else {
        None
    };
    let input = Arc::new(CommandInput {
        state_store,
        current_catalog,
        current_database,
        ports,
        activation,
        product,
        services,
        request,
        execution,
    });
    Ok(Box::new(MvAction {
        original: Some(MvCommandOriginal {
            input,
            root,
            origin,
            retained_health: StatementBackendHealthFailure::actual_exit_unproven(
                "MV original action exit is unproven",
                Arc::new(MvActionExitUnproven),
            ),
            wake: Arc::new(MvWake::default()),
            io: None,
            store: None,
            steps: Default::default(),
            active: None,
            retry: None,
            retries: 0,
            retired: Vec::new(),
            context_for_next,
            progress_refusal: None,
            initialized: false,
            selected: None,
            health: None,
            completion,
            performed_publication: false,
            refresh_rows: None,
            refresh_proved_no_change: false,
            #[cfg(novarocks_dev_controls)]
            exit_observation,
        }),
    }))
}
fn service(message: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message.to_string())
}
fn original_error(
    error: impl novarocks_failure_types::FailureProjection + std::error::Error + Send + Sync + 'static,
) -> QueryServiceError {
    QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
}
impl MvCommandOriginal {
    fn selected_value(&self) -> Option<Result<StatementActionValue, QueryServiceError>> {
        let result = self.selected.as_ref()?;
        if result.is_ok() {
            let observed = self
                .completion
                .0
                .completed
                .get_or_init(|| MvCommandCompletion {
                    performed_publication: self.performed_publication,
                });
            assert_eq!(
                observed.performed_publication, self.performed_publication,
                "one original MV command completion"
            );
        }
        self.completion.receive_selected_failure(result);
        Some(
            result
                .clone()
                .and_then(|()| {
                    use novarocks_query::session_control::StatementCommandCompletion;
                    let completion = match &self.input.request {
                        MvCommandRequest::Refresh {
                            procedure_presentation: Some(family),
                            ..
                        } => {
                            use crate::table_maintenance::result::{
                                MaintenanceReportShape, PreparedMaintenanceReport,
                            };
                            let producer =
                                novarocks_query::api::LocalResultProducer::try_new_with_error(
                                    &self.root,
                                    self.origin.clone(),
                                    *family,
                                )?;
                            let local = PreparedMaintenanceReport::prepare(
                                producer,
                                MaintenanceReportShape::EmptyProcedure,
                            )?
                            .finish_procedure(None)?;
                            return Ok(StatementActionValue::Local(local));
                        }
                        MvCommandRequest::Refresh { .. } => match self.refresh_rows {
                            Some(rows) => StatementCommandCompletion::new(rows),
                            None if self.refresh_proved_no_change
                                && !self.performed_publication =>
                            {
                                StatementCommandCompletion::new(0)
                            }
                            None => {
                                return Err(service("MV refresh has no confirmed row count").into());
                            }
                        },
                        _ => StatementCommandCompletion::empty(),
                    };
                    Ok(StatementActionValue::Ok(completion))
                })
                .map_err(|failure| match self.observed_effect() {
                    Some(disposition) => failure
                        .service
                        .attach_external_effect_disposition(disposition),
                    None => failure.service,
                }),
        )
    }
    fn observed_effect(&self) -> Option<StatementExternalEffectDisposition> {
        // Each retained original owns its current publication knowledge. A
        // dispatched operation may still prove KnownUncommitted or NoOp; its
        // provisional Unknown must not become a second, permanent fact here.
        // Retired originals remain retained, including after physical close,
        // so prior steps still contribute their own actual effects.
        let mut observed = self
            .active
            .as_ref()
            .and_then(step::MvStepOriginal::external_effect_disposition);
        for original in &self.retired {
            observed = fold_effect(observed, original.external_effect_disposition());
        }
        observed
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                self.active
                    .as_ref()
                    .and_then(step::MvStepOriginal::local_health_failure)
            })
            .or_else(|| {
                self.retired
                    .iter()
                    .find_map(step::MvStepOriginal::local_health_failure)
            })
    }
    fn poll_initialize(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.initialized {
            return Poll::Ready(Ok(()));
        }
        if !self.origin.is_for_scope(owner.scope()) {
            return Poll::Ready(Err(service("MV action borrowed another original Root")));
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| service("MV action lost its original Root owner"))?;
        if self.io.is_none() {
            let mut dependencies = self.input.state_store.blocking_dependency_facts().to_vec();
            if !matches!(&self.input.request, MvCommandRequest::Control(_)) {
                let catalog = self
                    .input
                    .request
                    .target()
                    .catalog
                    .as_deref()
                    .ok_or_else(|| service("MV write requires an Iceberg catalog"))?;
                let selected = self
                    .input
                    .ports
                    .connector_control()
                    .acquire_current(&ConnectorInstanceId::parse(catalog).map_err(original_error)?)
                    .map_err(original_error)?;
                let write = self
                    .input
                    .services
                    .connector_control
                    .acquire_exact_write_stack(selected.control_runtime_id())
                    .map_err(original_error)?;
                let profile = write.session().io_profile().map_err(original_error)?;
                dependencies.extend_from_slice(profile.initial_dependencies());
            }
            self.io = Some(
                MetadataIoAdmission::for_original_source(work, dependencies)
                    .map_err(original_error)?,
            );
            // Install the sole original SS owner before constructing ANY weak
            // repository request context or polling a foreign future.
            self.store = Some(
                self.input
                    .state_store
                    .for_root(self.root.clone())
                    .map_err(QueryServiceError::from_failure_cause)?,
            );
        }
        match self.io.as_ref().unwrap().poll_progress(work, cx) {
            Ok(false) => return Poll::Pending,
            Err(error) => return Poll::Ready(Err(original_error(error))),
            Ok(true) => {}
        }
        self.steps.push_back(match &self.input.request {
            MvCommandRequest::Create(request) => StepRequest::Create(request.clone()),
            MvCommandRequest::Control(request) => StepRequest::Control(request.clone()),
            MvCommandRequest::Refresh {
                statement,
                requested,
                ..
            } => StepRequest::Iceberg {
                target: requested.clone(),
                statement: statement.clone(),
                repartition: None,
                replay: None,
            },
            MvCommandRequest::Repartition {
                statement,
                target,
                fields,
            } => StepRequest::Iceberg {
                target: target.clone(),
                statement: statement.clone(),
                repartition: Some(fields.clone()),
                replay: None,
            },
        });
        self.initialized = true;
        Poll::Ready(Ok(()))
    }
    fn poll_business(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.wake.0.register(cx.waker());
        if let Some(result) = self.selected_value() {
            return Poll::Ready(result);
        }
        if let Poll::Ready(Err(error)) = self.poll_initialize(owner, cx) {
            self.selected = Some(Err(error.into()));
        }
        if !self.initialized {
            return match self.selected_value() {
                Some(result) => Poll::Ready(result),
                None => Poll::Pending,
            };
        }
        // Drive the actual independent receipts before polling a domain
        // future that may currently be waiting for one of those receipts.
        self.poll_original_progress(cx);
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        loop {
            // Prior business Ready does not drive its Provider or tail.
            // Poll each original here even while the next serial step waits;
            // ordinary Pending never gates that next step's business work.
            self.poll_retired_progress(cx);
            if self.local_health_failure().is_some() {
                return Poll::Pending;
            }
            if self.selected.is_some() {
                break;
            }
            if let Some(retry) = self.retry.as_mut() {
                use std::future::Future;
                if let Some(reason) = QueryCancellationView::governed(
                    owner.cancellation().clone(),
                    owner.timeout_ms(),
                )
                .reason()
                {
                    self.selected = Some(Err(crate::query::cancellation_error(reason).into()));
                    self.retry.take();
                    break;
                }
                let previous = self.retired.last().expect("retired original retry attempt");
                if !previous.physical_exit_observed() || retry.delay.as_mut().poll(cx).is_pending()
                {
                    return Poll::Pending;
                }
                let retry = self.retry.take().unwrap();
                if self
                    .context_for_next
                    .original_operation_control()
                    .check_active()
                    .is_err()
                {
                    self.selected = Some(Err(retry.failure));
                    break;
                }
                self.steps.push_front(retry.request);
            }
            if self.active.is_none() {
                let Some(request) = self.steps.pop_front() else {
                    self.selected = Some(Ok(()));
                    break;
                };
                match step::MvStepOriginal::new(
                    self.input.clone(),
                    self.io.as_ref().unwrap().clone(),
                    self.store.as_ref().unwrap(),
                    request,
                    self.context_for_next.clone(),
                    self.wake.clone(),
                ) {
                    Ok(step) => self.active = Some(step),
                    Err(error) => {
                        self.selected = Some(Err(error.into()));
                        break;
                    }
                }
            }
            let polled = self.active.as_mut().unwrap().poll_business(
                self.store.as_ref().unwrap(),
                owner,
                cx,
            );
            match polled {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    let active = self.active.take().unwrap();
                    let result = result.and_then(|()| {
                        self.performed_publication |= active.performed_publication();
                        self.refresh_proved_no_change = active.refresh_proved_no_change();
                        if let Some(rows) = active.refresh_rows() {
                            let total = self
                                .refresh_rows
                                .unwrap_or(0)
                                .checked_add(rows)
                                .filter(|total| i64::try_from(*total).is_ok())
                                .ok_or_else(|| {
                                    MvPhaseFailure::from(service(
                                        "MV command count exceeds signed bigint",
                                    ))
                                })?;
                            self.refresh_rows = Some(total);
                        }
                        Ok(())
                    });
                    let request = result.as_ref().err().and_then(|failure| {
                        use novarocks_mv::refresh_failure::MvRefreshFailureClass as Class;
                        (classify_refresh_execution_failure(&failure.service)
                            == Class::TemporaryShortage)
                            .then(|| active.strict_retry_request())
                            .flatten()
                    });
                    self.retired.push(active);
                    if let (Some(request), Err(failure)) = (request, &result) {
                        self.retries = self.retries.saturating_add(1);
                        let delay = self.input.product.strict_refresh_retry_delay(self.retries);
                        let now = tokio::time::Instant::now();
                        if let Some(wake_at) = now.checked_add(delay)
                            && wake_at
                                < tokio::time::Instant::from_std(self.context_for_next.deadline())
                        {
                            self.retry = Some(RefreshRetryWait {
                                request,
                                delay: Box::pin(tokio::time::sleep_until(wake_at)),
                                failure: failure.clone(),
                            });
                            continue;
                        }
                    }
                    match result {
                        Err(error) => {
                            self.selected = Some(Err(error));
                            break;
                        }
                        Ok(()) => {
                            self.retries = 0;
                            self.context_for_next =
                                self.context_for_next.clone().after_external_effect();
                        }
                    }
                }
            }
            // Earlier actual cleanup remains in retired; it is never used as
            // an admission condition for the next independent business step.
        }
        Poll::Ready(self.selected_value().expect("selected original MV result"))
    }
    fn poll_retired_progress(&mut self, cx: &mut Context<'_>) {
        for original in &mut self.retired {
            if let Poll::Ready(Err(error)) = original.poll_closed(cx) {
                self.health.get_or_insert(error);
            }
        }
    }
    fn poll_original_progress(&mut self, cx: &mut Context<'_>) {
        if let Some(io) = &self.io
            && let Err(error) = io.poll_continuing(cx)
        {
            // Admission refusal is not a physical-exit verdict. The
            // same admitted child and its raw outcome remain retained.
            self.progress_refusal.get_or_insert(error);
        }
        if let Some(store) = &self.store
            && let Err(cause) = store.poll_progress(cx)
        {
            self.health.get_or_insert_with(|| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "MV original StateStore progress is unproven",
                    Arc::new(cause),
                )
            });
        }
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.wake.0.register(cx.waker());
        self.poll_original_progress(cx);
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        let mut pending = false;
        let mut failed = None;
        let mut receive = |polled| match polled {
            Poll::Pending => pending = true,
            Poll::Ready(Err(error)) => {
                failed.get_or_insert(error);
            }
            Poll::Ready(Ok(())) => {}
        };
        if let Some(active) = self.active.as_mut() {
            receive(active.poll_closed(cx));
        }
        for original in &mut self.retired {
            receive(original.poll_closed(cx));
        }
        if let Some(error) = failed {
            self.health = Some(error);
            return Poll::Pending;
        }
        // Logical inventory may remain in these same originals after their
        // last possible domain request. Release the StateStore and MIO physical
        // resources independently, while retaining the original lease/custody.
        let physical_closed = self
            .active
            .as_ref()
            .is_none_or(step::MvStepOriginal::physical_exit_observed)
            && self
                .retired
                .iter()
                .all(step::MvStepOriginal::physical_exit_observed);
        if pending && !physical_closed {
            return Poll::Pending;
        }
        if !self.initialized
            && let Some(io) = &self.io
        {
            match io.withdraw_unstarted_in() {
                Ok(Some(_actual_withdrawal)) => {
                    self.io = None;
                }
                Ok(None) => {}
                Err(error) => {
                    self.health = Some(StatementBackendHealthFailure::actual_exit_unproven(
                        "MV unstarted original withdrawal is unproven",
                        Arc::new(error),
                    ));
                    return Poll::Pending;
                }
            }
        }
        // No domain future or CPU creator can start another request now.
        if let Some(store) = self.store.as_mut() {
            store.request_close();
            match store.poll_closed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(cause)) => {
                    self.health = Some(StatementBackendHealthFailure::actual_exit_unproven(
                        "MV original StateStore close is unproven",
                        Arc::new(cause),
                    ));
                    return Poll::Pending;
                }
                Poll::Ready(Ok(())) => {}
            }
        }
        if let Some(io) = &self.io {
            match io.poll_actual_quiescent_continuing(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    self.health = Some(error);
                    return Poll::Pending;
                }
                Poll::Ready(Ok(_)) => {}
            }
        }
        if pending {
            Poll::Pending
        } else {
            #[cfg(novarocks_dev_controls)]
            if let Some(observation) = self.exit_observation.take() {
                observation.observe_mv_action_actual_exit(self.observed_effect());
            }
            Poll::Ready(Ok(()))
        }
    }
}
impl GovernedStatementAction for MvAction {
    fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        self.original
            .as_ref()
            .and_then(MvCommandOriginal::observed_effect)
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.original
            .as_ref()
            .and_then(MvCommandOriginal::local_health_failure)
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        // The receiving slot is checked before the unique original is moved.
        if target.is_some() {
            return Err(self
                .original
                .as_ref()
                .expect("original MV handoff")
                .retained_health
                .clone());
        }
        if let Some(original) = self.original.take() {
            *target = Some(Box::new(MvResidual { original }));
        }
        Ok(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.original
            .as_mut()
            .expect("original MV action not handed off")
            .poll_business(owner, cx)
    }
}
impl GovernedStatementResidual for MvResidual {
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.original.poll_retirement(cx)
    }
}

#[derive(Debug)]
struct MvActionExitUnproven;
impl std::fmt::Display for MvActionExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV original action poll or retirement did not return normally")
    }
}
impl std::error::Error for MvActionExitUnproven {}

fn fold_effect(
    a: Option<StatementExternalEffectDisposition>,
    b: Option<StatementExternalEffectDisposition>,
) -> Option<StatementExternalEffectDisposition> {
    StatementExternalEffectDisposition::combine(a, b)
}
