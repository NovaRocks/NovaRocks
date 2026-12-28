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

//! The original write session, its computation observers and publication.
//! The maintenance product requests each cohort and decides commit or abort.
use super::rewrite_computation::{ReadyRewriteCohort, RewriteCohortComputation};
use super::rewrite_preparation::{RewriteCohortCpuOriginal, RewritePreparationCustody};
use super::*;
use crate::{
    planning::WriteSource,
    statement_publication::{CommittedWriteEffect, StatementPublication},
    write_session::{ConnectorWriteSession, WriteBeginReceiving},
};
use novarocks_connector_api::connector::{
    ConnectorMetadataCpuPort, ConnectorRewritePrepared, RewriteCpuInput, RewriteCpuPort,
    SharedConnectorDistributedRewrite,
};
use novarocks_connector_types::{ConnectorError, LakePublicationTarget};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::StatementBackendHealthFailure,
    blocking_io::ConnectorBlockingIoSupervisor,
    cancellation::deadlines::StatementContext,
    io_admission::MetadataIoAdmission,
    logical_execution::{InitialComputationReservation, LogicalExecutionLauncher},
    session_control::GovernedActionContext,
    session_error::{QueryServiceError, QueryServiceErrorKind},
    statement_computation::StatementTail,
};
use std::task::{Context, Poll};

#[derive(Clone)]
pub struct RewriteServices {
    pub functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
    pub carrier: novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
    pub source: Arc<dyn Fn() -> Arc<WriteSource> + Send + Sync>,
    pub launcher: Arc<dyn LogicalExecutionLauncher>,
    pub blocking: ConnectorBlockingIoSupervisor,
}
pub enum RewriteError {
    Connector(ConnectorError),
    Compilation(novarocks_sql::compiler::SqlCompileError),
    Preparation(String),
}
fn service(error: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, error.to_string())
}
pub struct RewriteWriter {
    services: RewriteServices,
    root: StatementContext,
    context: ConnectorRequestContext,
    cpu: Arc<dyn RewriteCpuPort>,
    binding_cpu: Arc<dyn ConnectorMetadataCpuPort>,
    rewrite: SharedConnectorDistributedRewrite,
    session: Option<distributed_rewrite::ConnectorDistributedRewriteSession>,
    original_write: Arc<std::sync::Mutex<Option<Arc<ConnectorWriteSession>>>>,
    begin: Arc<WriteBeginReceiving>,
    begin_source:
        Option<Arc<dyn novarocks_connector_api::connector::ConnectorRewriteWriteBeginSource>>,
    write_stack: Option<novarocks_catalog::ConnectorWriteStackPin>,
    seal: Option<Arc<RewriteCohortCpuOriginal>>,
    connector: Option<Arc<WriteSource>>,
    preparation: RewritePreparationCustody,
    prepared: Option<PreparedDistributedRewriteCohort>,
    computation: Option<RewriteCohortComputation>,
    ready: Option<ReadyRewriteCohort>,
    publication: StatementPublication,
    receipt: Option<novarocks_connector_api::connector::ConnectorDistributedRewriteReceipt>,
}
impl RewriteWriter {
    pub fn cpu_source_type() -> std::any::TypeId {
        std::any::TypeId::of::<RewriteCohortCpuOriginal>()
    }
    pub fn new(
        services: RewriteServices,
        root: StatementContext,
        execution: &QueryExecutionContext,
        context: ConnectorRequestContext,
        rewrite: SharedConnectorDistributedRewrite,
        cpu: Arc<dyn RewriteCpuPort>,
        binding_cpu: Arc<dyn ConnectorMetadataCpuPort>,
        write_stack: novarocks_catalog::ConnectorWriteStackPin,
        target: LakePublicationTarget,
    ) -> Self {
        let original_write = Arc::new(std::sync::Mutex::new(None));
        let begin = WriteBeginReceiving::for_statement(
            original_write.clone(),
            Arc::clone(execution.session_property_inputs()),
        );
        let publication = StatementPublication::new(crate::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::LakePublicationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("a freshly generated UUIDv7 is a valid lake publication ID"),
            novarocks_connector_types::LakePublicationFamily::MetadataMaintenance,
            target,
            None,
        ));
        Self {
            services,
            root,
            context,
            rewrite,
            cpu,
            binding_cpu,
            session: None,
            original_write,
            begin,
            begin_source: None,
            write_stack: Some(write_stack),
            seal: None,
            connector: None,
            preparation: Default::default(),
            prepared: None,
            computation: None,
            ready: None,
            publication,
            receipt: None,
        }
    }
    pub fn publication(&self) -> &StatementPublication {
        &self.publication
    }
    pub fn has_session(&self) -> bool {
        self.session.is_some()
    }
    pub async fn begin(
        &mut self,
        prepared: &ConnectorRewritePrepared,
    ) -> Result<bool, RewriteError> {
        let plan = prepared.plan.clone();
        let rewrite = self.rewrite.clone();
        let cpu = self.cpu.clone();
        if !plan.cohorts().is_empty() {
            let request_source = RewriteCohortCpuOriginal::begin_request_original(
                plan.clone(),
                rewrite.clone(),
                prepared.table.identity.clone(),
                self.context.clone(),
                prepared.capture.clone(),
            );
            self.seal = Some(request_source.clone());
            let mut input = Some(novarocks_connector_api::connector::RewriteCpuInput(
                request_source.clone(),
            ));
            cpu.submit_in(&mut input).map_err(RewriteError::Connector)?;
            std::future::poll_fn(|cx| cpu.poll_finished(cx))
                .await
                .map_err(RewriteError::Connector)?;
            let mut formed = None;
            request_source
                .take_begin_request_in(&mut formed)
                .map_err(RewriteError::Compilation)?;
            let (request, properties) = formed.expect("same original CPU request receiving");
            // The actual CPU turn joined; the original request has moved into
            // its receiving path. No stale Source overlaps the later seal Source.
            drop(self.seal.take());
            drop(request_source);
            let stack = self
                .write_stack
                .take()
                .expect("same selected original write lease");
            let capture = prepared.capture.clone();
            let begin = self.begin.clone();
            let metadata_cpu = self.binding_cpu.clone();
            ConnectorWriteSession::begin_rewrite_scoped_in(
                stack,
                properties,
                request,
                &begin,
                &mut self.begin_source,
                cpu.as_ref(),
                &metadata_cpu,
                capture,
            )
            .await
            .map_err(RewriteError::Connector)?;
        }
        let write = self
            .original_write
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        self.seal = Some(RewriteCohortCpuOriginal::seal_original(
            plan, rewrite, write,
        ));
        let mut input = Some(RewriteCpuInput(self.seal.as_ref().unwrap().clone()));
        cpu.submit_in(&mut input).map_err(RewriteError::Connector)?;
        std::future::poll_fn(|cx| cpu.poll_finished(cx))
            .await
            .map_err(RewriteError::Connector)?;
        let Self { seal, session, .. } = self;
        seal.as_ref()
            .unwrap()
            .take_sealed_in(session)
            .map_err(RewriteError::Compilation)?;
        drop(self.seal.take());

        Ok(self.session.as_ref().unwrap().is_noop())
    }
    pub fn poll_admit(
        &mut self,
        execution: &QueryExecutionContext,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Poll<Result<(QueryExecutionContext, ConnectorRequestContext), QueryServiceError>> {
        if self.computation.is_none() {
            let original = self
                .session
                .as_ref()
                .ok_or_else(|| service("Rewrite cohort has no original session"))?;
            let write = original
                .write_session()
                .ok_or_else(|| service("Rewrite empty plan cannot request a cohort"))?;
            let runtime = &self.services;
            let initial = InitialComputationReservation::new(
                runtime.launcher.reserve_identity().map_err(service)?,
            )
            .map_err(service)?;
            self.computation = Some(RewriteCohortComputation::empty(
                self.root.clone(),
                initial,
                Arc::clone(execution.workers()),
                runtime.launcher.clone(),
                write.clone(),
                #[cfg(novarocks_dev_controls)]
                observation,
            ));
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| service("Rewrite cohort lost its original Root"))?;
        std::task::ready!(self.computation.as_mut().unwrap().poll_admit(io, work, cx))?;
        let computation = self.computation.as_ref().unwrap();
        let execution = computation
            .preparation_execution(execution)
            .map_err(service)?;
        let cancellation = novarocks_query::cancellation::QueryCancellationView::governed(
            execution.result_capacity().unwrap().scope().cancellation(),
            None,
        );
        let context = novarocks_query::preparation::request::query_connector_request_context(
            self.context.deadline(),
            cancellation,
            self.context.identity().clone(),
        )
        .map_err(service)?
        .with_publication_from(&self.context)
        .map_err(service)?
        .with_io_admission(io.clone());
        let context = computation
            .preparation_context(
                context,
                #[cfg(novarocks_dev_controls)]
                execution.test_statement_nomination(),
            )
            .map_err(service)?;

        Poll::Ready(Ok((execution, context)))
    }
    pub async fn prepare(
        &mut self,
        ordinal: usize,
        execution: &QueryExecutionContext,
        context: &ConnectorRequestContext,
    ) -> Result<(), RewriteError> {
        let engine = RewritePlanning {
            execution,
            connector_context: context,
            kernel: &self.services,
        };
        let session = self.session.as_ref().unwrap().clone();
        let id = session.plan().cohorts()[ordinal].cohort_id();
        self.preparation = Default::default();
        drop(self.connector.take());
        self.connector = Some((self.services.source)());
        let connector = self.connector.as_ref().unwrap().clone();
        let capacity = execution.result_capacity().unwrap().clone();
        execution
            .cancellation()
            .within_planning_limit(
                super::rewrite_preparation::prepare_original_cohort_in(
                    &mut self.preparation,
                    &engine,
                    &session,
                    id,
                    &self.rewrite,
                    self.cpu.as_ref(),
                    connector.as_ref(),
                    capacity,
                ),
                |e| e.to_string(),
            )
            .await
            .map_err(RewriteError::Preparation)?;
        let mut receiving = None;
        self.preparation
            .take_prepared_in(&mut receiving)
            .map_err(|e| RewriteError::Preparation(e.into()))?;
        let prepared = receiving.unwrap().map_err(RewriteError::Compilation)?;
        self.preparation
            .retire_transferred()
            .map_err(|e| RewriteError::Preparation(e.into()))?;
        drop(self.connector.take());
        self.prepared = Some(prepared);
        Ok(())
    }
    pub fn install_prepared(&mut self) -> Result<(), QueryServiceError> {
        let prepared = self.prepared.take().expect("The cohort has been prepared");
        self.computation
            .as_mut()
            .unwrap()
            .install_prepared(prepared)
    }
    pub fn poll_cohort(
        &mut self,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        tail: &mut Option<StatementTail>,
        health: &mut Option<StatementBackendHealthFailure>,
    ) -> Poll<Result<(), QueryServiceError>> {
        let computation = self.computation.as_mut().unwrap();
        std::task::ready!(computation.poll_ready(&self.services.blocking, io, owner, cx))?;
        computation
            .handoff_ready_in(&mut self.ready, tail)
            .map_err(|failure| {
                *health = Some(failure.clone());
                service(failure.detail())
            })?;
        self.computation.take();
        Poll::Ready(Ok(()))
    }
    pub fn retire_ready(&mut self) {
        drop(self.ready.take());
    }
    pub fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.connector
            .as_ref()
            .and_then(|p| p.local_health_failure())
            .or_else(|| {
                self.computation
                    .as_ref()
                    .and_then(RewriteCohortComputation::local_health_failure)
            })
    }
    pub fn poll_settle(&mut self, abort: bool, cx: &mut Context<'_>) -> Poll<()> {
        let session = self
            .original_write
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        self.publication
            .poll_settle(session.as_ref(), &self.context, abort, cx)
    }
    pub async fn finalize(
        &mut self,
    ) -> Result<
        Option<&novarocks_connector_api::connector::ConnectorDistributedRewriteReceipt>,
        RewriteError,
    > {
        let receipt = match self.publication.committed_effect() {
            Some(CommittedWriteEffect::Applied(receipt)) => receipt.clone(),
            Some(CommittedWriteEffect::NoOp) => return Ok(None),
            None => {
                return Err(RewriteError::Preparation(
                    "Rewrite has no original committed receipt".into(),
                ));
            }
        };
        if self.seal.is_some() || self.receipt.is_some() {
            return Err(RewriteError::Preparation(
                "Rewrite finalization already has an original invocation".into(),
            ));
        }
        self.seal = Some(RewriteCohortCpuOriginal::finalize_original(
            self.session.as_ref().unwrap().clone(),
            receipt,
        ));
        let mut input = Some(RewriteCpuInput(self.seal.as_ref().unwrap().clone()));
        self.cpu
            .submit_in(&mut input)
            .map_err(RewriteError::Connector)?;
        std::future::poll_fn(|cx| self.cpu.poll_finished(cx))
            .await
            .map_err(RewriteError::Connector)?;
        self.seal
            .as_ref()
            .unwrap()
            .take_receipt_in(&mut self.receipt)
            .map_err(RewriteError::Compilation)?;
        drop(self.seal.take());
        Ok(self.receipt.as_ref())
    }
    pub async fn close_preparation(
        &mut self,
        refused: bool,
    ) -> Result<(), StatementBackendHealthFailure> {
        if let Some(connector) = self.connector.as_ref() {
            self.preparation
                .close(self.cpu.as_ref(), connector.as_ref())
                .await?;
        } else {
            std::future::poll_fn(|cx| self.cpu.poll_closed(cx))
                .await
                .map_err(|e| {
                    StatementBackendHealthFailure::actual_exit_unproven(
                        if refused {
                            "Rewrite refused CPU exit is unproven"
                        } else {
                            "Rewrite CPU close is unproven"
                        },
                        Arc::new(e),
                    )
                })?;
        }
        if !refused && let Some(begin) = self.begin_source.as_ref() {
            begin.close(self.cpu.as_ref()).await.map_err(|e| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "Rewrite original WriteBegin close is unproven",
                    Arc::new(e),
                )
            })?;
        }
        Ok(())
    }
    pub async fn close_computation(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if let Some(computation) = self.computation.as_mut() {
            std::future::poll_fn(|cx| computation.poll_actual_exit(cx)).await?;
        }
        Ok(())
    }
    pub fn retire_refused(&mut self) {
        drop(self.computation.take());
        self.preparation = Default::default();
        drop(self.connector.take());
    }
    pub async fn close_publication(&mut self) -> Result<(), StatementBackendHealthFailure> {
        std::future::poll_fn(|cx| self.poll_settle(true, cx)).await;
        std::future::poll_fn(|cx| self.publication.poll_retirement(cx)).await;
        if let Some(failure) = self.publication.local_health_failure() {
            return Err(failure);
        }
        if let Some(failure) = self.begin.local_health_failure() {
            return Err(failure);
        }
        Ok(())
    }
}
