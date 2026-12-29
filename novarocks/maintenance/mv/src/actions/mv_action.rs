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
mod expiry;
pub use control::{MvControlRequest, PublicMvDdl};
mod rpc;
mod step;

use crate::domain::application::MvRepartitionFields;
use crate::domain::{application::MvRefreshRequest, iceberg_refresh::IcebergMvCorePorts};
use crate::execution::write::MvRefreshConnectorActivation;
use crate::service::{MvKeyedProductService, MvProductOperations};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::CatalogName;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::logical_execution::LogicalExecutionLauncher;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::{
        CommandError, CommandErrorKind, StatementBackendHealthFailure,
        StatementExternalEffectDisposition,
    },
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_sql::planning::mv::SqlMvTarget;
use std::{
    sync::Arc,
    task::{Context, Poll},
};

/// Process composition leaves only. No query admission, owner or runtime is
/// created by copying these handles into the original command.
#[derive(Clone)]
pub struct MvExecutionServices {
    pub query_memory_budget_bytes: u64,
    #[cfg(novarocks_dev_controls)]
    pub controls: Option<Arc<crate::test_controls::MvTestControls>>,
    pub launcher: Arc<dyn LogicalExecutionLauncher>,
    pub completion: crate::execution::MvWriteReads,
    pub connector_control: Arc<novarocks_catalog::ConnectorControlHost>,
    pub blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
    pub data: tokio::runtime::Handle,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MvCommandCompletion {
    pub performed_publication: bool,
}
#[derive(Default)]
struct MvCommandCompletionFacts {
    completed: std::sync::OnceLock<MvCommandCompletion>,
    failure: std::sync::OnceLock<crate::domain::application::MvApplicationError>,
}
#[derive(Clone, Default)]
pub struct MvCommandCompletionReceiving(Arc<MvCommandCompletionFacts>);
impl MvCommandCompletionReceiving {
    #[cfg(test)]
    pub fn observed(&self) -> Option<&MvCommandCompletion> {
        self.0.completed.get()
    }
    #[cfg(test)]
    pub fn observed_failure(&self) -> Option<&crate::domain::application::MvApplicationError> {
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
    domain: Option<crate::domain::application::MvApplicationError>,
}
impl From<QueryServiceError> for MvPhaseFailure {
    fn from(service: QueryServiceError) -> Self {
        Self {
            service,
            domain: None,
        }
    }
}

/// Classify the original evidence before rendering the SQL failure.
pub fn classify_refresh_execution_failure(
    error: &QueryServiceError,
) -> crate::refresh_failure::MvRefreshFailureClass {
    use crate::refresh_failure::MvRefreshFailureClass as Class;
    use novarocks_connector_types::ConnectorErrorKind;
    use novarocks_failure_types::{FailureClass, FailureProjection, ResourceScope};

    if error
        .execution_failure()
        .and_then(|input| input.cluster_memory_failure())
        .is_some()
    {
        return Class::RecoveryUnavailable;
    }
    let cause = error.failure_cause();
    let fact = error
        .execution_failure()
        .map(|failure| failure.fact())
        .or_else(|| cause.map(|cause| cause.failure_fact()));
    if cause
        .and_then(|cause| cause.downcast_ref::<StatementError>())
        .is_some_and(|error| matches!(error, StatementError::Capacity(_)))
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
pub struct CreateRequest {
    pub target: SqlMvTarget,
    pub statement: crate::domain::application::MvCreateStatement,
}

pub enum MvCommandRequest {
    Create(Box<CreateRequest>),
    Control(MvControlRequest),
    Refresh {
        statement: MvRefreshRequest,
        requested: SqlMvTarget,
        statement_started_at: std::time::SystemTime,
        session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
    },
    Repartition {
        statement: MvRefreshRequest,
        target: SqlMvTarget,
        fields: MvRepartitionFields,
    },
}
impl MvCommandRequest {
    fn computes(&self) -> bool {
        matches!(self, Self::Refresh { .. } | Self::Repartition { .. })
    }
    fn target(&self) -> &SqlMvTarget {
        match self {
            Self::Create(request) => &request.target,
            Self::Control(request) => request.target(),
            Self::Refresh { requested, .. } => requested,
            Self::Repartition { target, .. } => target,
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
    },
}

struct CommandInput {
    activity: crate::activity::MvActivityRegistration,
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshConnectorActivation>,
    product: Arc<MvProductOperations>,
    services: MvExecutionServices,
    request: MvCommandRequest,
    execution: QueryExecutionContext,
}
#[derive(Debug, Default)]
struct MvWake(futures::task::AtomicWaker);
impl novarocks_query::wake::StatusIntakeWake for MvWake {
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

// Design: ADR-0329 (docs/adr/ADR-0329-start-each-logical-execution-at-most-once.md)
/// A command advances only after success. A failed step stays in the
/// original Root for physical cleanup and cannot return to the request queue.
struct CommandSteps<S> {
    steps: std::collections::VecDeque<StepRequest>,
    active: Option<S>,
    retired: Vec<S>,
    context_for_next: ConnectorRequestContext,
    selected: Option<Result<(), MvPhaseFailure>>,
}

impl<S> CommandSteps<S> {
    fn new(context_for_next: ConnectorRequestContext) -> Self {
        Self {
            steps: Default::default(),
            active: None,
            retired: Vec::new(),
            context_for_next,
            selected: None,
        }
    }

    fn poll_step(
        &mut self,
        create: impl FnOnce(StepRequest, ConnectorRequestContext) -> Result<S, QueryServiceError>,
        poll: impl FnOnce(&mut S) -> Poll<Result<(), MvPhaseFailure>>,
    ) -> Poll<()> {
        if self.selected.is_some() {
            return Poll::Ready(());
        }
        if self.active.is_none() {
            let Some(request) = self.steps.pop_front() else {
                self.selected = Some(Ok(()));
                return Poll::Ready(());
            };
            match create(request, self.context_for_next.clone()) {
                Ok(step) => self.active = Some(step),
                Err(error) => {
                    self.selected = Some(Err(error.into()));
                    return Poll::Ready(());
                }
            }
        }
        let Poll::Ready(result) = poll(self.active.as_mut().unwrap()) else {
            return Poll::Pending;
        };
        self.retired.push(self.active.take().unwrap());
        match result {
            Err(error) => self.selected = Some(Err(error)),
            Ok(()) => self.context_for_next = self.context_for_next.clone().after_external_effect(),
        }
        Poll::Ready(())
    }
}

#[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
pub mod exercise;

/// The old dependency tail remains in this SAME Root while the next serial
/// step advances. The vector records actual prior Sources, not extra permits.
struct MvCommandOriginal {
    activity: Option<crate::activity::MvActivityPermit>,
    input: Arc<CommandInput>,
    origin: novarocks_query_results::ResultWindowAlias,
    retained_health: StatementBackendHealthFailure,
    wake: Arc<MvWake>,
    io: Option<Arc<MetadataIoAdmission>>,
    sequence: CommandSteps<step::MvStepOriginal>,
    progress_refusal: Option<StatementError>,
    initialized: bool,
    health: Option<StatementBackendHealthFailure>,
    completion: MvCommandCompletionReceiving,
    performed_publication: bool,
    expiry: expiry::RefreshExpiry,
    refresh_rows: Option<u64>,
    refresh_proved_no_change: bool,
    #[cfg(novarocks_dev_controls)]
    exit_observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

pub fn prepare(
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshConnectorActivation>,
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

pub fn prepare_in(
    current_catalog: Option<String>,
    current_database: String,
    ports: IcebergMvCorePorts,
    activation: Arc<dyn MvRefreshConnectorActivation>,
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
    let capacity = execution.result_capacity().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "MV command has no original admitted Root",
        )
    })?;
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
    let activity = product.begin_activity().map_err(|_| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "MV activity admission is closed",
        )
    })?;
    let input = Arc::new(CommandInput {
        activity: activity.registration(),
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
            activity: Some(activity),
            input,
            origin,
            retained_health: StatementBackendHealthFailure::actual_exit_unproven(
                "MV original action exit is unproven",
                Arc::new(MvActionExitUnproven),
            ),
            wake: Arc::new(MvWake::default()),
            io: None,
            sequence: CommandSteps::new(context_for_next),
            progress_refusal: None,
            initialized: false,
            health: None,
            completion,
            performed_publication: false,
            expiry: expiry::RefreshExpiry::default(),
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
        let result = self.sequence.selected.as_ref()?;
        if result.is_ok() && !self.expiry.done() {
            return None;
        }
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
        // possibly sent operation may still prove KnownUncommitted or NoOp; its
        // provisional Unknown must not become a second, permanent fact here.
        // Retired originals remain retained, including after physical close,
        // so prior steps still contribute their own actual effects.
        let mut observed = self
            .sequence
            .active
            .as_ref()
            .and_then(step::MvStepOriginal::external_effect_disposition);
        for original in &self.sequence.retired {
            observed = fold_effect(observed, original.external_effect_disposition());
        }
        observed
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                self.sequence
                    .active
                    .as_ref()
                    .and_then(step::MvStepOriginal::local_health_failure)
            })
            .or_else(|| {
                self.sequence
                    .retired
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
        if !self.origin.belongs_to(owner.scope().results()) {
            return Poll::Ready(Err(service("MV action borrowed another original Root")));
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| service("MV action lost its original Root owner"))?;
        if self.io.is_none() {
            let mut dependencies = Vec::new();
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
                    .acquire_current(&CatalogName::parse(catalog).map_err(original_error)?)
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
        }
        match self.io.as_ref().unwrap().poll_progress(work, cx) {
            Ok(false) => return Poll::Pending,
            Err(error) => return Poll::Ready(Err(original_error(error))),
            Ok(true) => {}
        }
        self.sequence.steps.push_back(match &self.input.request {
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
            },
            MvCommandRequest::Repartition {
                statement,
                target,
                fields,
            } => StepRequest::Iceberg {
                target: target.clone(),
                statement: statement.clone(),
                repartition: Some(fields.clone()),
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
        if self.sequence.selected.is_none()
            && let Poll::Ready(Err(error)) = self.poll_initialize(owner, cx)
        {
            self.sequence.selected = Some(Err(error.into()));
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
            // Prior business Ready does not drive its Connector or tail.
            // Poll each original here even while the next serial step waits;
            // ordinary Pending never gates that next step's business work.
            self.poll_retired_progress(cx);
            if self.local_health_failure().is_some() {
                return Poll::Pending;
            }
            if self.sequence.selected.is_some() {
                break;
            }
            if self
                .sequence
                .poll_step(
                    |request, context| {
                        step::MvStepOriginal::new(
                            self.input.clone(),
                            self.io.as_ref().unwrap().clone(),
                            request,
                            context,
                            self.wake.clone(),
                        )
                    },
                    |active| {
                        active.poll_business(owner, cx).map(|result| {
                            result.and_then(|()| {
                                let published = active.performed_publication();
                                self.performed_publication |= published;
                                if let Some(start) =
                                    expiry::refresh_start(&self.input.request, published)
                                {
                                    match active.expiry_targets() {
                                        Ok(targets) => self.expiry.decide(start, targets),
                                        Err(error) => expiry::RefreshExpiry::missing_binding(
                                            owner.decision().map(|decision| decision.query_id()),
                                            &error,
                                        ),
                                    }
                                }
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
                            })
                        })
                    },
                )
                .is_pending()
            {
                return Poll::Pending;
            }
            // Earlier actual cleanup remains in retired; it is never used as
            // an admission condition for the next independent business step.
        }
        if matches!(&self.sequence.selected, Some(Ok(()))) {
            let io = self
                .io
                .as_ref()
                .expect("initialized MV command has original I/O");
            let polled = self.expiry.poll_business(
                self.input.services.connector_control.as_ref(),
                owner.decision().map(|decision| decision.query_id()),
                &self.sequence.context_for_next,
                io,
                || {
                    owner.query_cancellation().reason().is_none()
                        && io.health_failure().is_none()
                        && self
                            .sequence
                            .retired
                            .iter()
                            .all(|step| step.local_health_failure().is_none())
                },
                cx,
            );
            if let Err(error) = std::task::ready!(polled) {
                self.health = Some(error);
                return Poll::Pending;
            }
        }
        Poll::Ready(self.selected_value().expect("selected original MV result"))
    }
    fn poll_retired_progress(&mut self, cx: &mut Context<'_>) {
        for original in &mut self.sequence.retired {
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
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        self.wake.0.register(cx.waker());
        if let Some(io) = &self.io
            && let Err(error) = io.poll_actual_progress_continuing(cx)
        {
            self.progress_refusal.get_or_insert(error);
        }
        if let Some(error) = self.local_health_failure() {
            return Poll::Ready(Err(error));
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
        if let Some(active) = self.sequence.active.as_mut() {
            receive(active.poll_closed(cx));
        }
        for original in &mut self.sequence.retired {
            receive(original.poll_closed(cx));
        }
        let expiry = self.expiry.poll_retirement(cx);
        let expiry_pending = expiry.is_pending();
        receive(expiry);
        if let Some(error) = failed {
            self.health = Some(error.clone());
            return Poll::Ready(Err(error));
        }
        // Logical inventory may remain in these same originals after their
        // last possible domain request. Release the MIO physical
        // resources independently, while retaining the original lease/custody.
        let physical_closed = self
            .sequence
            .active
            .as_ref()
            .is_none_or(step::MvStepOriginal::physical_exit_observed)
            && self
                .sequence
                .retired
                .iter()
                .all(step::MvStepOriginal::physical_exit_observed);
        if expiry_pending || (pending && !physical_closed) {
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
                    return Poll::Ready(Err(self.health.clone().unwrap()));
                }
            }
        }
        if let Some(io) = &self.io {
            match io.poll_actual_quiescent_continuing(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    self.health = Some(error.clone());
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(Ok(_)) => {}
            }
        }
        // Unknown effects retain their original evidence after the last
        // physical request exits. They do not keep local objects occupied.
        self.expiry.release_after_io();
        self.activity.take();
        if pending {
            Poll::Ready(Ok(ResidualDisposition::Retained))
        } else {
            #[cfg(novarocks_dev_controls)]
            if let Some(observation) = self.exit_observation.take() {
                observation.observe_mv_action_actual_exit(self.observed_effect());
            }
            Poll::Ready(Ok(ResidualDisposition::Retired))
        }
    }
}
impl GovernedStatementAction for MvAction {
    fn reports_progress(&self) -> bool {
        self.original
            .as_ref()
            .is_none_or(|original| original.input.request.computes())
    }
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
    fn local_cleanup_pending(&self) -> bool {
        self.original.activity.is_some()
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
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

#[cfg(all(feature = "test-support", novarocks_dev_controls))]
pub use step::PublishedState;
