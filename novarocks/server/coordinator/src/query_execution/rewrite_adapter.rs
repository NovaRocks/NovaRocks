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

//! Wire the table maintenance product to the original table write session.

use novarocks_connector_api::connector::{
    ConnectorDistributedRewriteReceipt, ConnectorRequestContext, ConnectorRewritePrepared,
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext, api::StatementBackendHealthFailure,
    io_admission::MetadataIoAdmission, session_control::GovernedActionContext,
    session_error::QueryServiceError, statement_computation::StatementTail,
};
use std::{
    sync::Arc,
    task::{Context, Poll},
};

use novarocks_coordination_types::ExecutionEffect;
use novarocks_table_maintenance::execution::rewrite_port::{
    Publication, RewriteFactory, RewriteStart, RewriteWriter, WriteFailure,
};
use novarocks_table_write::{
    rewrite::{RewriteError, RewriteServices, RewriteWriter as Writer},
    statement_publication::CommittedWriteEffect,
};
pub(crate) struct Writers(pub RewriteServices);
impl RewriteFactory for Writers {
    fn cpu_source_type(&self) -> std::any::TypeId {
        Writer::cpu_source_type()
    }
    fn writer(&self, start: RewriteStart<'_>) -> Box<dyn RewriteWriter> {
        Box::new(Adapter(Writer::new(
            self.0.clone(),
            start.root,
            start.execution,
            start.context,
            start.rewrite,
            start.cpu,
            start.binding_cpu,
            start.write_stack,
            start.target,
        )))
    }
}
struct Adapter(Writer);
fn failure(error: RewriteError) -> WriteFailure {
    match error {
        RewriteError::Connector(e) => WriteFailure::Connector(e),
        RewriteError::Compilation(e) => WriteFailure::Compilation(e),
        RewriteError::Preparation(e) => WriteFailure::Preparation(e),
    }
}
#[async_trait::async_trait]
impl RewriteWriter for Adapter {
    fn has_session(&self) -> bool {
        self.0.has_session()
    }
    fn publication(&self) -> Publication<'_> {
        let p = self.0.publication();
        Publication {
            effect: p.committed_effect().map(|effect| match effect {
                CommittedWriteEffect::Applied(_) => ExecutionEffect::External,
                CommittedWriteEffect::NoOp => ExecutionEffect::None,
            }),
            needed: p.committed_needed(),
            disposition: p.disposition(),
            outcome: &p.outcome,
            abort_outcome: &p.abort_outcome,
            refusal: &p.refusal,
        }
    }
    async fn begin(&mut self, prepared: &ConnectorRewritePrepared) -> Result<bool, WriteFailure> {
        self.0.begin(prepared).await.map_err(failure)
    }
    fn poll_admit(
        &mut self,
        execution: &QueryExecutionContext,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Poll<Result<(QueryExecutionContext, ConnectorRequestContext), QueryServiceError>> {
        self.0.poll_admit(
            execution,
            io,
            owner,
            cx,
            #[cfg(novarocks_dev_controls)]
            observation,
        )
    }
    async fn prepare(
        &mut self,
        ordinal: usize,
        execution: &QueryExecutionContext,
        context: &ConnectorRequestContext,
    ) -> Result<(), WriteFailure> {
        self.0
            .prepare(ordinal, execution, context)
            .await
            .map_err(failure)
    }
    fn install_prepared(&mut self) -> Result<(), QueryServiceError> {
        self.0.install_prepared()
    }
    fn poll_cohort(
        &mut self,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        tail: &mut Option<StatementTail>,
        health: &mut Option<StatementBackendHealthFailure>,
    ) -> Poll<Result<(), QueryServiceError>> {
        self.0.poll_cohort(io, owner, cx, tail, health)
    }
    fn retire_ready(&mut self) {
        self.0.retire_ready()
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.0.local_health_failure()
    }
    fn poll_settle(&mut self, abort: bool, cx: &mut Context<'_>) -> Poll<()> {
        self.0.poll_settle(abort, cx)
    }
    async fn finalize(
        &mut self,
    ) -> Result<Option<&ConnectorDistributedRewriteReceipt>, WriteFailure> {
        self.0.finalize().await.map_err(failure)
    }
    async fn close_preparation(
        &mut self,
        refused: bool,
    ) -> Result<(), StatementBackendHealthFailure> {
        self.0.close_preparation(refused).await
    }
    async fn close_computation(&mut self) -> Result<(), StatementBackendHealthFailure> {
        self.0.close_computation().await
    }
    fn retire_refused(&mut self) {
        self.0.retire_refused()
    }
    async fn close_publication(&mut self) -> Result<(), StatementBackendHealthFailure> {
        self.0.close_publication().await
    }
}
