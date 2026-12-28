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

//! A single writer for one OPTIMIZE, borrowed across the product's decisions.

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

use novarocks_connector_api::connector::{
    ConnectorMetadataCpuPort, ConnectorWriteAbortOutcome, RewriteCpuPort,
    SharedConnectorDistributedRewrite,
    write_stack::{ConnectorWriteNeededReady, ConnectorWritePublicationCompletion},
};
use novarocks_connector_types::{
    ConnectorError, LakePublicationDisposition, LakePublicationTarget,
};
use novarocks_coordination_types::ExecutionEffect;
use novarocks_query::cancellation::deadlines::StatementContext;

pub struct RewriteStart<'a> {
    pub root: StatementContext,
    pub execution: &'a QueryExecutionContext,
    pub context: ConnectorRequestContext,
    pub rewrite: SharedConnectorDistributedRewrite,
    pub cpu: Arc<dyn RewriteCpuPort>,
    pub binding_cpu: Arc<dyn ConnectorMetadataCpuPort>,
    pub write_stack: novarocks_catalog::ConnectorWriteStackPin,
    pub target: LakePublicationTarget,
}
pub trait RewriteFactory: Send + Sync {
    fn cpu_source_type(&self) -> std::any::TypeId;
    fn writer(&self, start: RewriteStart<'_>) -> Box<dyn RewriteWriter>;
}
pub struct Publication<'a> {
    pub effect: Option<ExecutionEffect>,
    pub needed: Option<&'a ConnectorWriteNeededReady>,
    pub disposition: Option<LakePublicationDisposition>,
    pub outcome: &'a Option<Result<ConnectorWritePublicationCompletion, ConnectorError>>,
    pub abort_outcome: &'a Option<Result<ConnectorWriteAbortOutcome, ConnectorError>>,
    pub refusal: &'a Option<ConnectorError>,
}
pub enum WriteFailure {
    Connector(ConnectorError),
    Compilation(novarocks_sql::compiler::SqlCompileError),
    Preparation(String),
}
#[async_trait::async_trait]
pub trait RewriteWriter: Send {
    fn has_session(&self) -> bool;
    fn publication(&self) -> Publication<'_>;
    async fn begin(&mut self, prepared: &ConnectorRewritePrepared) -> Result<bool, WriteFailure>;
    fn poll_admit(
        &mut self,
        execution: &QueryExecutionContext,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Poll<Result<(QueryExecutionContext, ConnectorRequestContext), QueryServiceError>>;
    async fn prepare(
        &mut self,
        ordinal: usize,
        execution: &QueryExecutionContext,
        context: &ConnectorRequestContext,
    ) -> Result<(), WriteFailure>;
    fn install_prepared(&mut self) -> Result<(), QueryServiceError>;
    fn poll_cohort(
        &mut self,
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
        tail: &mut Option<StatementTail>,
        health: &mut Option<StatementBackendHealthFailure>,
    ) -> Poll<Result<(), QueryServiceError>>;
    fn retire_ready(&mut self);
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure>;
    fn poll_settle(&mut self, abort: bool, cx: &mut Context<'_>) -> Poll<()>;
    async fn finalize(
        &mut self,
    ) -> Result<Option<&ConnectorDistributedRewriteReceipt>, WriteFailure>;
    async fn close_preparation(
        &mut self,
        refused: bool,
    ) -> Result<(), StatementBackendHealthFailure>;
    async fn close_computation(&mut self) -> Result<(), StatementBackendHealthFailure>;
    fn retire_refused(&mut self);
    async fn close_publication(&mut self) -> Result<(), StatementBackendHealthFailure>;
}
