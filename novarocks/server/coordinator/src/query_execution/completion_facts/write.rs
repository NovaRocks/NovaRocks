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

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    preparation::{ReadAccessSink, attempt_access::FrozenConnectorReadAccess},
    sql::session::registry::SessionPropertyInputs,
};
use novarocks_sql::compiler::{
    AccessRecord, ConnectorReadFact, ConnectorReadNeed, SqlCompileError, SqlFactBatch,
    SqlNeedBatch, SystemTableSnapshotFact, SystemTableSnapshotNeed,
};

use super::{
    CompletionFactOwners, CoordinatorCompletionCustody, StatementFactScope,
    install_coordinator_fact_source,
};
use novarocks_table_write::planning::{EncodeWrite, WriteEncoding, WriteFacts, WriteSnapshot};
pub(crate) struct InstalledWriteFacts {
    pub(crate) custody: Arc<CoordinatorCompletionCustody>,
    pub(crate) owners: Result<CompletionFactOwners, String>,
}
#[async_trait::async_trait]
impl WriteFacts for InstalledWriteFacts {
    fn description_catalog(
        &self,
        requests: novarocks_query::read_catalog::ReadRequests,
        bindings: &novarocks_table_write::planning::WriteBindings,
    ) -> Result<Arc<dyn novarocks_query::read_catalog::OriginalCatalog>, String> {
        Ok(self.owners.clone()?.open_for_write(requests, bindings))
    }
    fn install_rewrite(
        &self,
        access: novarocks_query::preparation::CompilationAccess<
            novarocks_table_write::planning::WriteBindings,
        >,
        session: ConnectorSession,
        properties: Arc<SessionPropertyInputs>,
    ) -> Result<(), String> {
        install_coordinator_fact_source(
            &self.custody,
            self.owners.clone()?,
            StatementFactScope::from_access(access.with_storage(Default::default())),
            session,
            properties,
        )
    }

    fn install(
        &self,
        input: WriteSnapshot,
        session: ConnectorSession,
        properties: Arc<SessionPropertyInputs>,
    ) -> Result<(), String> {
        let scope =
            StatementFactScope::from_access(input.scope.access.with_storage(Default::default()))
                .with_system_table_source_policy(input.scope.policy)
                .with_query_local_overlays(input.scope.overlays)
                .with_snapshot_planning_owned(input.control, input.cancellation);
        install_coordinator_fact_source(
            &self.custody,
            self.owners.clone()?,
            scope,
            session,
            properties,
        )
    }
    async fn resolve_analysis_facts(
        &self,
        batch: SqlNeedBatch,
    ) -> Result<SqlFactBatch, SqlCompileError> {
        self.custody.resolve_analysis_facts(batch).await
    }
    async fn check_relation_access(
        &self,
        relations: &[AccessRecord],
    ) -> Result<(), SqlCompileError> {
        self.custody.check_relation_access(relations).await
    }
    async fn resolve_connector_reads_typed(
        &self,
        needs: &[ConnectorReadNeed],
        taken: &ReadAccessSink<FrozenConnectorReadAccess>,
    ) -> Result<Vec<ConnectorReadFact>, novarocks_query::connector_read_facts::ConnectorReadError>
    {
        self.custody
            .resolve_connector_reads_typed(needs, taken)
            .await
    }
    async fn resolve_write_snapshots(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        self.custody.resolve_write_snapshots(needs).await
    }
    async fn encode_write(
        &self,
        dispatcher: novarocks_query::cpu::DispatchExecutor,
        work: EncodeWrite,
    ) -> WriteEncoding {
        self.custody
            .encode_write(
                dispatcher,
                work,
                novarocks_table_write::dml::error::DmlExecutionError::Compilation,
            )
            .await
    }
}
#[async_trait::async_trait]
impl novarocks_query::service::explain_action::ExplainPrefix for InstalledWriteFacts {
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.custody.local_health_failure()
    }
    async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        self.custody.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::service::explain_action::ExplainPrefix;
    use novarocks_query::{cancellation::QueryCancellationSource, cpu::DispatchExecutorOwner};
    use novarocks_table_write::execution::planning_cpu::tests::controlled;
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };
    use tokio::sync::oneshot;
    #[tokio::test]
    async fn closing_after_the_encoding_waiter_leaves_observes_the_original_exit() {
        let mut owner = DispatchExecutorOwner::new();
        let cpu = controlled(&owner, &QueryCancellationSource::new());
        let source = InstalledWriteFacts {
            custody: CoordinatorCompletionCustody::new(),
            owners: Err("No catalog required for encoding".into()),
        };
        let (started, entered) = oneshot::channel();
        let (resume, release) = mpsc::channel::<()>();
        let marker = Arc::new(());
        let retained = Arc::downgrade(&marker);
        {
            let encode = cpu.encode(&source, move |_| {
                let _ = started.send(());
                let _ = release.recv();
                drop(marker);
                Err("late encoding error".into())
            });
            tokio::pin!(encode);
            tokio::select! {
                _ = &mut encode => panic!("encoding exited before release"),
                started = entered => started.unwrap(),
            }
        }
        let close = source.close();
        tokio::pin!(close);
        let pending = futures::poll!(&mut close).is_pending();
        let held = retained.upgrade().is_some();
        drop(resume);
        if pending {
            close.await.unwrap();
        }
        let released = retained.upgrade().is_none();
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(20))
            .await
            .unwrap();
        assert!(pending && held && released);
    }
}
