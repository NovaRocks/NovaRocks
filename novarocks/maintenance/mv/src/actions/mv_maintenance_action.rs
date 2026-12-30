// SPDX-License-Identifier: Apache-2.0

//! ADR-0411. One public statement owns the result window, storage activity and each
//! successive table operation. Only a fully merged report leaves this action.
use crate::command::MvCommandExecutor;
use crate::domain::application::document_application_error;
use crate::domain::maintenance::OwnedStorage;
use crate::domain::maintenance::OwnedTarget;
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorMvStorageScope};
use novarocks_connector_types::ConnectorViewIdentity;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError, CommandErrorKind},
    command_result::{internal_error, procedure_command_error, product_command_service_error},
    session_error::QueryServiceError,
    session_outcome::cancellation_error,
};
use novarocks_query::{
    api::{
        LocalResultProducer, StatementBackendHealthFailure as Health,
        StatementExternalEffectDisposition as Effect,
    },
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        ResidualDisposition, StatementActionValue,
    },
    sql::property_evaluation::DdlPropertyConstantPort,
};
use novarocks_result_types::ClientPresentationFamily;
use novarocks_table_maintenance::MaintenanceTarget;
use novarocks_table_maintenance::execution::MaintenanceRequestContext;
use novarocks_table_maintenance::execution::MvMaintenanceStep;
use novarocks_table_maintenance::execution::command::BoundMaintenanceProcedure;
use novarocks_table_maintenance::execution::command::MaintenanceCommandExecutor;
use novarocks_table_maintenance::execution::command::PreparedTableExecute;
use novarocks_table_maintenance::statement::result::PreparedMaintenanceReport;
use novarocks_table_maintenance::statement::result::StepOutput;
use std::sync::Arc;

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
};

type StorageCheck = (Option<ConnectorMvStorageScope>, Option<i64>);
type Observation<T> = Pin<Box<dyn Future<Output = Result<T, QueryServiceError>> + Send>>;

pub fn prepare(
    executor: MaintenanceCommandExecutor,
    access: novarocks_access_control::StatementAccess,
    mv: &MvCommandExecutor,
    source: &str,
    node: &novarocks_sql_parser::ast::TrinoMaterializedViewExecute,
    request: RequestContext,
    command: CommandContext,
    started: std::time::SystemTime,
    constants: &mut dyn DdlPropertyConstantPort,
    #[cfg(novarocks_dev_controls)] observation: Option<
        novarocks_query::preparation_diagnostics::StatementObservationHandle,
    >,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    let session = request.session();
    let family = session.presentation().copied().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "MV maintenance requires a client presentation",
        )
    })?;
    let (name, planning) = mv
        .trino_target_planning(&node.table.name, &request, source)
        .map_err(procedure_command_error)?;
    let procedure = MaintenanceCommandExecutor::bind_mv_procedure(
        source,
        node,
        &planning,
        request.execution(),
        started,
        constants,
    )?;
    let public = ConnectorViewIdentity {
        catalog_name: planning.binding().descriptor().catalog_name.clone(),
        namespace: name.namespace.into(),
        view: name.table.into(),
    };
    let activity = mv.begin_maintenance()?;
    let pin = planning.clone();
    let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
        &planning,
        command.connector_context().clone(),
    )
    .map_err(crate::domain::application::connector_application_error)
    .map_err(procedure_command_error)?;
    let procedure_kind = procedure.kind();
    let resolve = Box::pin(async move {
        let view = crate::domain::maintenance::maintenance_view(&pin, &public, context.clone())
            .await
            .map_err(document_application_error)?;
        novarocks_query::sql::table_operation::check_target_policies(
            &access,
            public.catalog_name.as_str(),
            novarocks_access_control::TableName::new(
                public.namespace.as_ref(),
                public.view.as_ref(),
            ),
            async {
                let metadata = view.metadata.as_ref().map_err(|error| {
                    crate::domain::application::connector_application_error(error.clone())
                })?;
                Ok(metadata
                    .definition
                    .columns
                    .iter()
                    .map(|column| column.name.to_string())
                    .collect())
            },
        )
        .await?;
        OwnedStorage::resolve(pin, view, context, procedure_kind, activity)
            .await
            .map_err(document_application_error)
    });
    Ok(Box::new(Action {
        executor,
        procedure,
        request,
        command,
        planning,
        family,
        #[cfg(novarocks_dev_controls)]
        observation,
        resolve: Some(resolve),
        storage: None,
        recheck: None,
        report: None,
        sequence: Sequence::default(),
    }))
}

struct Step {
    action: Box<dyn GovernedStatementAction>,
    output: StepOutput,
}

struct Action {
    executor: MaintenanceCommandExecutor,
    procedure: BoundMaintenanceProcedure,
    request: RequestContext,
    command: CommandContext,
    planning: ConnectorControlPlanningPin,
    family: ClientPresentationFamily,
    #[cfg(novarocks_dev_controls)]
    observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
    resolve: Option<Observation<OwnedStorage>>,
    storage: Option<OwnedStorage>,
    recheck: Option<Observation<StorageCheck>>,
    report: Option<PreparedMaintenanceReport>,
    sequence: Sequence,
}

#[derive(Default)]
struct Sequence {
    next: usize,
    step: Option<Step>,
    residual: Option<Box<dyn GovernedStatementResidual>>,
    effect: Option<Effect>,
    health: Option<Health>,
}

impl Action {
    fn prepare_report(
        &self,
        owner: &GovernedActionContext<'_>,
    ) -> Result<PreparedMaintenanceReport, QueryServiceError> {
        let window = if matches!(self.procedure, BoundMaintenanceProcedure::Optimize { .. }) {
            owner.scope().check().map_err(|e| {
                QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(e),
                )
            })?;
            owner.scope().results().local().retain_alias()
        } else {
            owner
                .result_window_alias()
                .ok_or_else(|| internal_error("MV maintenance lost its original result window"))?
        };
        let producer = LocalResultProducer::try_new_with_error(owner.scope(), window, self.family)?;
        PreparedMaintenanceReport::prepare(producer, self.procedure.report_shape())
    }

    fn prepare_step(
        &self,
        owned: &OwnedTarget,
        scope: Option<ConnectorMvStorageScope>,
    ) -> Result<Step, QueryServiceError> {
        let table = owned.table();
        let target = MaintenanceTarget {
            catalog: table.catalog_name.as_str().to_owned(),
            namespace: table.namespace.to_string(),
            table: table.table.to_string(),
        };
        let output = StepOutput::default();
        let session = self.request.session();
        let prepared = self
            .executor
            .prepare_bound_maintenance(
                MaintenanceRequestContext {
                    current_catalog: session.current_catalog(),
                    current_database: session.current_database(),
                },
                self.request.execution(),
                self.command.connector_context(),
                target,
                self.planning.clone(),
                self.procedure.clone(),
                self.family,
                Some(MvMaintenanceStep {
                    table: owned.table().clone(),
                    target: owned.constraint(),
                    scope,
                    output: output.clone(),
                }),
                #[cfg(novarocks_dev_controls)]
                self.observation.clone(),
            )
            .map_err(product_command_service_error)?;
        let action = match prepared {
            PreparedTableExecute::Action(action) => action,
            PreparedTableExecute::Metadata(call) => {
                novarocks_table_maintenance::metadata_action::prepare_metadata_action(
                    &self.request,
                    &self.command,
                    self.family,
                    Some(output.clone()),
                    || Ok(*call),
                )
                .map_err(product_command_service_error)?
            }
        };
        Ok(Step { action, output })
    }

    fn poll_sequence(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.report.is_none() {
            self.report = Some(self.prepare_report(owner)?);
        }
        if let Some(resolve) = self.resolve.as_mut() {
            if let Some(reason) = owner.query_cancellation().reason() {
                return Poll::Ready(Err(cancellation_error(reason)));
            }
            let storage = ready!(resolve.as_mut().poll(cx))?;
            tracing::info!(
                query_id=?owner.decision().map(|d|d.query_id()), procedure=?self.procedure.kind(),
                view=?storage.public_name(),result_snapshot=?storage.targets()[0].observed_snapshot(),
                state_selected=storage.targets().len()>1,
                "Selected MV maintenance storage"
            );
            self.storage = Some(storage);
            self.resolve = None;
        }
        loop {
            ready!(self.sequence.poll_exit(cx));
            let storage = self.storage.as_ref().expect("resolved MV ownership");
            let Some(target) = storage.targets().get(self.sequence.next) else {
                return Poll::Ready(
                    self.report
                        .take()
                        .expect("original report")
                        .finish()
                        .map(StatementActionValue::Local),
                );
            };
            if self.sequence.step.is_none() {
                check_before_start(owner)?;
                let check = self.recheck.get_or_insert_with(|| {
                    let storage = storage.clone();
                    let target = target.clone();
                    Box::pin(async move {
                        storage
                            .recheck(&target)
                            .await
                            .map_err(document_application_error)
                    })
                });
                let (scope, snapshot) = ready!(check.as_mut().poll(cx))?;
                tracing::info!(query_id=?owner.decision().map(|d|d.query_id()),storage=?target.role(),object=?target.object(),?snapshot,"Observed MV maintenance target");
                self.recheck = None;
                check_before_start(owner)?;
                self.sequence.step = Some(self.prepare_step(target, scope)?);
            }
            let outcome = ready!(self.sequence.poll_table(owner, cx, target.role()))?;
            self.report
                .as_mut()
                .expect("original report")
                .merge(outcome)?;
        }
    }
}

fn check_before_start(owner: &GovernedActionContext<'_>) -> Result<(), QueryServiceError> {
    match owner.query_cancellation().reason() {
        Some(reason) => Err(cancellation_error(reason)),
        None => Ok(()),
    }
}

impl Sequence {
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(residual) = self.residual.as_mut() {
            match ready!(residual.poll_retirement(cx)) {
                Ok(ResidualDisposition::Retired) => self.residual = None,
                Ok(ResidualDisposition::Retained) => return self.unproven(exit_failure()),
                Err(failure) => return self.unproven(failure),
            }
        }
        Poll::Ready(())
    }

    fn poll_table(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        role: novarocks_connector_api::connector::ConnectorMvStorageRole,
    ) -> Poll<Result<novarocks_table_maintenance::MaintenanceActionOutcome, QueryServiceError>>
    {
        let step = self.step.as_mut().expect("prepared table");
        let result = ready!(step.action.poll_action(owner, cx));
        let observed = step.action.external_effect_disposition();
        self.effect = Effect::combine(self.effect, observed);
        let query_id = owner.decision().map(|d| d.query_id());
        if let Err(error) = result {
            tracing::warn!(?query_id,storage=?role,effect=?observed,"MV maintenance failed");
            return Poll::Ready(Err(error));
        }
        let outcome = step.output.take()?;
        tracing::info!(?query_id,storage=?role,effect=?observed,metrics=?outcome,"Completed MV maintenance step");
        if let Err(failure) = step.action.handoff_residual_in(&mut self.residual) {
            return self.unproven(failure);
        }
        self.step = None;
        self.next += 1;
        Poll::Ready(Ok(outcome))
    }

    fn unproven<T>(&mut self, failure: Health) -> Poll<T> {
        self.health = Some(failure);
        Poll::Pending
    }
}

fn exit_failure() -> Health {
    Health::actual_exit_unproven(
        "MV maintenance step exit is unproven",
        Arc::new(novarocks_query::statement_error::StatementError::Conflict),
    )
}

impl GovernedStatementAction for Action {
    fn reports_progress(&self) -> bool {
        self.sequence
            .step
            .as_ref()
            .is_none_or(|step| step.action.reports_progress())
    }
    fn external_effect_disposition(&self) -> Option<Effect> {
        Effect::combine(
            self.sequence.effect,
            self.sequence
                .step
                .as_ref()
                .and_then(|s| s.action.external_effect_disposition()),
        )
    }
    fn local_health_failure(&self) -> Option<Health> {
        self.sequence.health.clone().or_else(|| {
            self.sequence
                .step
                .as_ref()
                .and_then(|s| s.action.local_health_failure())
        })
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), Health> {
        if target.is_some() {
            return Err(exit_failure());
        }
        if let Some(step) = self.sequence.step.as_mut() {
            step.action
                .handoff_residual_in(&mut self.sequence.residual)?;
        }
        if let Some(child) = self.sequence.residual.take() {
            *target = Some(Box::new(Residual {
                child,
                _storage: self.storage.take(),
            }));
        }
        Ok(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.poll_sequence(owner, cx)
            .map_err(|error| match self.external_effect_disposition() {
                Some(effect) => error.attach_external_effect_disposition(effect),
                None => error,
            })
    }
}

struct Residual {
    child: Box<dyn GovernedStatementResidual>,
    _storage: Option<OwnedStorage>,
}

impl GovernedStatementResidual for Residual {
    fn local_cleanup_pending(&self) -> bool {
        self.child.local_cleanup_pending()
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, Health>> {
        self.child.poll_retirement(cx)
    }
}

#[cfg(test)]
mod tests;
