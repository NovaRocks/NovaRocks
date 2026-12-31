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

//! Borrow the installed catalog, access policy and system sources of one write.
use novarocks_catalog::query_bindings::StatementCatalog;
use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_connector_api::connector::{ConnectorRequestContext, read_stack::ConnectorSession};
use novarocks_query::{
    admitted_query_context::{QueryResultCapacityBinding, ViewOwners},
    cancellation::{QueryCancellationView, deadlines::StatementContext},
    preparation::{
        CompilationAccess, ConnectorCreatorMode, ReadAccessSink,
        attempt_access::FrozenConnectorReadAccess, bindings::BindingScope,
    },
    sql::session::registry::SessionPropertyInputs,
};
use novarocks_sql::compiler::{
    AccessRecord, CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact, ConnectorReadNeed,
    SqlCompileControl, SqlCompileError, SqlFactBatch, SqlNeedBatch, SystemTableSnapshotFact,
    SystemTableSnapshotNeed,
};
use std::sync::Arc;
pub type WriteBindings = BindingScope<StatementCatalog, ()>;
pub use novarocks_query::preparation::SystemTableSourcePolicy;
pub struct WriteScope {
    pub access: CompilationAccess<WriteBindings>,
    pub policy: SystemTableSourcePolicy,
    pub overlays: Vec<QueryLocalTableOverlay>,
}
impl WriteScope {
    pub fn binding_only(
        view_owners: &ViewOwners,
        bindings: Arc<WriteBindings>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        Self::new(
            ConnectorCreatorMode::BindingOnly,
            view_owners,
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )
    }
    pub(crate) fn new(
        creator_mode: ConnectorCreatorMode,
        view_owners: &ViewOwners,
        bindings: Arc<WriteBindings>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, novarocks_query::statement_error::StatementError> {
        let access = CompilationAccess::new(
            creator_mode,
            view_owners,
            bindings,
            connector_context,
            current_catalog,
            work_scope,
            capacity,
        )?;
        Ok(Self {
            access,
            policy: SystemTableSourcePolicy::Query,
            overlays: Vec::new(),
        })
    }
    pub fn with_query_local_overlays(mut self, overlays: Vec<QueryLocalTableOverlay>) -> Self {
        self.overlays = overlays;
        self
    }
    pub fn with_system_table_source_policy(mut self, policy: SystemTableSourcePolicy) -> Self {
        self.policy = policy;
        self
    }
    pub fn with_snapshot_planning_owned(
        self,
        control: SqlCompileControl,
        cancellation: QueryCancellationView,
    ) -> WriteSnapshot {
        WriteSnapshot {
            scope: self,
            control,
            cancellation,
        }
    }
}
pub struct WriteSnapshot {
    pub scope: WriteScope,
    pub control: SqlCompileControl,
    pub cancellation: QueryCancellationView,
}

pub type WriteEncoding =
    Result<crate::compiler::PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError>;
pub type EncodeWrite = Box<dyn FnOnce() -> WriteEncoding + Send>;
#[async_trait::async_trait]
pub trait WriteFacts: novarocks_query::service::explain_action::ExplainPrefix {
    fn description_catalog(
        &self,
        requests: novarocks_query::read_catalog::ReadRequests,
        bindings: &WriteBindings,
    ) -> Result<Arc<dyn novarocks_query::read_catalog::OriginalCatalog>, String>;
    fn install_rewrite(
        &self,
        access: CompilationAccess<WriteBindings>,
        session: ConnectorSession,
        properties: Arc<SessionPropertyInputs>,
    ) -> Result<(), String>;
    fn install(
        &self,
        input: WriteSnapshot,
        session: ConnectorSession,
        properties: Arc<SessionPropertyInputs>,
    ) -> Result<(), String>;
    async fn resolve_analysis_facts(
        &self,
        batch: SqlNeedBatch,
    ) -> Result<SqlFactBatch, SqlCompileError>;
    async fn check_relation_access(
        &self,
        relations: &[AccessRecord],
    ) -> Result<(), SqlCompileError>;
    async fn resolve_connector_reads(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<Vec<ConnectorReadFact>, SqlCompileError> {
        self.resolve_connector_reads_typed(needs, taken)
            .await
            .map_err(|error| error.into_compile())
    }
    async fn resolve_connector_reads_typed(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<Vec<ConnectorReadFact>, novarocks_query::connector_read_facts::ConnectorReadError>;
    async fn resolve_write_snapshots(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError>;
    async fn encode_write(
        &self,
        dispatcher: novarocks_query::cpu::DispatchExecutor,
        work: EncodeWrite,
    ) -> WriteEncoding;
}
pub type WriteSource = dyn WriteFacts;
impl dyn WriteFacts {
    pub async fn resolve_catalog_relations(
        &self,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
        match self
            .resolve_analysis_facts(SqlNeedBatch::CatalogRelations(
                needs.to_vec().into_boxed_slice(),
            ))
            .await?
        {
            SqlFactBatch::CatalogRelations(answer) => Ok(answer.into_vec()),
            _ => Err(SqlCompileError::Compilation(
                "completion catalog port returned another fact family".into(),
            )),
        }
    }
    /// Bind the source and check its access on the installed statement owner.
    /// The caller plans the result inside its own planning segment.
    pub(crate) async fn bind_dml_source(
        &self,
        cpu: &crate::execution::planning_cpu::WritePlanningCpu,
        preparation: novarocks_sql::compiler::SqlDmlCatalogPreparation,
        state: &crate::kernel::DmlExecutionKernel,
    ) -> Result<novarocks_sql::compiler::SqlBoundQuery, novarocks_sql::compiler::SqlCompileError>
    {
        use novarocks_sql::compiler::{
            SqlCompileError, SqlDmlAnalysisProgress, SqlFactBatch, SqlNeedBatch,
        };
        let functions = Arc::clone(state.function_catalog());
        let sealed_functions = Arc::clone(state.sealed_functions());
        let policy = state.constant_policy();
        let mut progress = cpu
            .run("begin_analysis", move |_| {
                preparation.begin_analysis(functions.as_ref(), sealed_functions, policy)
            })
            .await?;
        let mut analyzed = loop {
            match progress {
                SqlDmlAnalysisProgress::Ready(analyzed) => break *analyzed,
                SqlDmlAnalysisProgress::TableChanges(pending) => {
                    let batch = SqlNeedBatch::TableChanges(pending.needs().into());
                    let SqlFactBatch::TableChanges(facts) =
                        self.resolve_analysis_facts(batch).await?
                    else {
                        return Err(SqlCompileError::Compilation(
                            "completion table function port returned another fact family".into(),
                        ));
                    };
                    progress = cpu
                        .run("resume_table_changes", move |_| pending.resume(facts))
                        .await?;
                }
                SqlDmlAnalysisProgress::RelationArgument(pending) => {
                    let batch = SqlNeedBatch::RelationArguments(pending.needs());
                    break match self.resolve_analysis_facts(batch).await? {
                        SqlFactBatch::RelationArguments(facts) => {
                            cpu.run("resume", move |_| pending.resume(facts)).await
                        }
                        _ => Err(SqlCompileError::Compilation(
                            "completion relation argument port returned another fact family".into(),
                        )),
                    }?;
                }
            }
        };
        self.check_relation_access(&analyzed.take_relation_access())
            .await?;
        Ok(analyzed)
    }
}
