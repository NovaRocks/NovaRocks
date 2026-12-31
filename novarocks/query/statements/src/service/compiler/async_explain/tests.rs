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

use super::*;
use crate::{
    admitted_query_context::QueryResultCapacityBinding,
    cancellation::{QueryCancellationView, deadlines::StatementContext},
    completion_custody::{
        CoordinatorCompletionCustody, PreparedShowQuery, ShowInput, SystemPlanning,
    },
    preparation::{
        CatalogFactPort, ConnectorReadFactPort, MaterializedViewFactPort,
        QueryCompletionFactSource, ReadAccessSink, StatisticsFactPort, SystemTableSnapshotFactPort,
        attempt_access::FrozenConnectorReadAccess,
    },
    read_catalog::{LogicalCatalog, ReadScope},
    service::explain_action,
    sql::session::registry::SessionPropertyInputs,
    statement_workers::{StatementWorkers, testkit::TestWorkerTopology},
};
use async_trait::async_trait;
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_types::CatalogName;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{
    AccessRecord, CatalogQualifications, CatalogRelationFact, CatalogRelationNeed,
    ConnectorReadFact, ConnectorReadNeed, MaterializedViewFact, MaterializedViewNeed,
    StatisticsFact, StatisticsNeed, SystemTableSnapshotFact, SystemTableSnapshotNeed,
};
use std::sync::{Mutex, RwLock};

#[derive(Clone, Copy)]
enum Outcome {
    Success,
    AccessDenied,
    CancelDuringAccess,
    CatalogError,
    CloseFailure,
    JsonSuccess,
    JsonDenied,
    JsonCloseFailure,
    IoSuccess,
    IoTopologyFailure,
    DisplayDenied,
    IoCloseFailure,
    ReadSuccess,
    ReadDisplayDenied,
}

#[derive(Clone)]
struct Catalog {
    scope: StatementContext,
    outcome: Outcome,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl ReadCatalog for Catalog {
    fn open(&self, _: ReadRequests) -> Result<Arc<dyn OriginalCatalog>, String> {
        Ok(Arc::new(self.clone()))
    }

    fn with_runtime_metadata(
        &self,
        _: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    ) -> Arc<dyn ReadCatalog> {
        panic!("validation must use the original catalog")
    }

    fn blocking_io(&self) -> &crate::blocking_io::ConnectorBlockingIoSupervisor {
        panic!("validation cannot execute a read")
    }

    fn dispatch_executor(&self) -> &crate::cpu::DispatchExecutor {
        panic!("validation borrows the admitted CPU")
    }

    fn local(&self) -> &Arc<RwLock<novarocks_sql::planning::catalog::PlannerMemoryCatalog>> {
        panic!("validation must use the original catalog")
    }
}

#[async_trait]
impl OriginalCatalog for Catalog {
    fn qualify(&self, _: &[CatalogName]) -> Result<CatalogQualifications, SqlCompileError> {
        Ok(CatalogQualifications::default())
    }

    fn install_qualification_source(&self, cpu: &CoordinatorPlanningCpuSource) {
        let catalog = self.clone();
        cpu.install_catalog_qualification_source(move |names| catalog.qualify(names));
    }

    fn capture_local_views(
        &self,
        _: crate::view::LocalViewSnapshot,
    ) -> Result<(), SqlCompileError> {
        panic!("validation uses the original view bindings")
    }

    async fn seal_catalog_observations(&self) {
        self.events.lock().unwrap().push("seal");
    }

    fn install(
        &self,
        _: ReadScope,
        custody: &CoordinatorCompletionCustody,
        _: ConnectorSession,
        _: Arc<SessionPropertyInputs>,
    ) -> Result<(), String> {
        let catalog = Arc::new(self.clone());
        let facts = QueryCompletionFactSource::new(
            catalog.clone(),
            catalog.clone(),
            catalog.clone(),
            catalog.clone(),
            catalog.clone(),
        );
        custody.install_analysis_for_test(Arc::new(facts), catalog);
        Ok(())
    }

    fn logical(&self, _: ReadScope) -> Arc<dyn LogicalCatalog> {
        panic!("session explain detail must not select a plan for VALIDATE")
    }
}

#[async_trait]
impl CatalogFactPort for Catalog {
    async fn check_relation_access(
        &self,
        relations: &[AccessRecord],
    ) -> Result<(), SqlCompileError> {
        self.events.lock().unwrap().push("access");
        assert!(relations.is_empty());
        if matches!(self.outcome, Outcome::AccessDenied) {
            return Err(SqlCompileError::Analyze(AnalyzeError::permission_denied(
                "access refused",
                novarocks_sql_parser::SYNTHETIC,
            )));
        }
        if matches!(self.outcome, Outcome::CancelDuringAccess) {
            self.scope
                .cancel(novarocks_query_admission::CancellationReason::Requested);
            return std::future::pending().await;
        }
        Ok(())
    }

    async fn resolve_relations(
        &self,
        _: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
        self.events.lock().unwrap().push("catalog");
        Err(SqlCompileError::Analyze(AnalyzeError::view_is_recursive(
            "bad_view", None,
        )))
    }
}

#[async_trait]
impl StatisticsFactPort for Catalog {
    async fn resolve_statistics(
        &self,
        _: &[StatisticsNeed],
    ) -> Result<Vec<StatisticsFact>, String> {
        panic!("validation cannot request optimizer statistics")
    }
}

#[async_trait]
impl MaterializedViewFactPort for Catalog {
    async fn resolve_materialized_views(
        &self,
        _: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
        panic!("validation cannot select a rewrite")
    }
}

#[async_trait]
impl ConnectorReadFactPort for Catalog {
    type Access = FrozenConnectorReadAccess;
    async fn resolve_connector_reads(
        &self,
        _: &[ConnectorReadNeed],
        _: &ReadAccessSink<Self::Access>,
    ) -> Result<Vec<ConnectorReadFact>, SqlCompileError> {
        panic!("validation cannot freeze a scan")
    }
}

#[async_trait]
impl SystemTableSnapshotFactPort for Catalog {
    async fn resolve_system_tables(
        &self,
        _: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        panic!("validation cannot fetch snapshots")
    }
}

#[async_trait]
impl SystemPlanning for Catalog {
    async fn check_plan_names(
        &self,
        _: &novarocks_sql::compiler::PlanNames,
    ) -> Result<(), SqlCompileError> {
        self.events.lock().unwrap().push("display");
        if matches!(
            self.outcome,
            Outcome::DisplayDenied | Outcome::JsonDenied | Outcome::ReadDisplayDenied
        ) {
            return Err(SqlCompileError::Analyze(AnalyzeError::permission_denied(
                "display refused",
                novarocks_sql_parser::SYNTHETIC,
            )));
        }
        Ok(())
    }

    async fn prepare_show_query(
        &self,
        _: ShowInput,
        _: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        _: &SessionPropertyInputs,
    ) -> Result<PreparedShowQuery, CoordinatorQueryCompilerError> {
        panic!("unexpected SHOW")
    }

    async fn resolve_write_snapshots(
        &self,
        _: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        panic!("validation cannot fetch write snapshots")
    }

    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        None
    }

    async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        self.events.lock().unwrap().push("close");
        if matches!(
            self.outcome,
            Outcome::CloseFailure | Outcome::IoCloseFailure | Outcome::JsonCloseFailure
        ) {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "analysis source did not exit",
                Arc::new(std::io::Error::other("source close failed")),
            ));
        }
        Ok(())
    }
}

async fn prepare_description(outcome: Outcome) {
    let (_service, capacity, owner, _session) = explain_action::tests::statement().await;
    let events = Arc::new(Mutex::new(Vec::new()));
    let scope = owner.scope().clone();
    let cancellation = QueryCancellationView::governed(scope.cancellation(), None);
    let read_request = matches!(outcome, Outcome::ReadSuccess | Outcome::ReadDisplayDenied);
    let topology = TestWorkerTopology::new(usize::from(read_request));
    if matches!(outcome, Outcome::IoTopologyFailure) {
        topology.fail(novarocks_coordination::WorkerTopologyError::Unavailable {
            message: "topology unavailable".into(),
        });
    }
    let workers = Arc::new(StatementWorkers::new(
        topology.clone(),
        Default::default(),
        None,
        cancellation.clone(),
    ));
    let execution = QueryExecutionContext::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        workers,
        None,
        cancellation,
        Default::default(),
        crate::preparation::request::test_statement_settings(),
    );
    let session = crate::preparation::testing::test_request_context(Some("iceberg"), "db");
    let context = RequestContext::new(session.session().clone(), execution)
        .with_result_capacity(
            QueryResultCapacityBinding::try_new(&scope, owner.result_window_alias().unwrap())
                .unwrap(),
        )
        .unwrap();
    let catalog = Arc::new(Catalog {
        scope: scope.clone(),
        outcome,
        events: events.clone(),
    });
    let functions = crate::completed_plan_fixture::identity_only();
    let compiler = CoordinatorQueryCompiler::new(
        Arc::new(functions.metadata().clone()),
        CompiledPackageCarrier::for_test(),
        catalog,
        #[cfg(novarocks_dev_controls)]
        None,
        crate::preparation::test_constant_policy(),
        functions,
    );
    let dispatcher = crate::cpu::DispatchExecutorOwner::new();
    let cpu = CoordinatorPlanningCpuSource::new(dispatcher.executor());
    let custody = CoordinatorCompletionCustody::new();
    let io = crate::read_io::ReadMetadataIoSource::new(
        scope.clone(),
        explain_action::explain_preparation_profile(&[], 1).unwrap(),
    );
    let sql = if matches!(outcome, Outcome::CatalogError) {
        "SELECT k FROM bad_view"
    } else {
        "SELECT 1"
    };
    let json_request = matches!(
        outcome,
        Outcome::JsonSuccess | Outcome::JsonDenied | Outcome::JsonCloseFailure
    );
    let io_request = matches!(
        outcome,
        Outcome::IoSuccess
            | Outcome::DisplayDenied
            | Outcome::IoCloseFailure
            | Outcome::IoTopologyFailure
    );
    let query = crate::completed_plan_fixture::parse_query(sql);
    if read_request {
        let result = compiler
            .prepare_read_async(
                ReadStatementInput {
                    query: ReadCompilerInput::Query(query),
                    timing: None,
                    #[cfg(novarocks_dev_controls)]
                    observation: None,
                },
                CoordinatorQueryPurpose::ClientRows,
                &context,
                Some(crate::preparation::contract::synthetic_query_options()),
                &scope,
                CoordinatorCompletionPorts {
                    connector: &custody,
                    cpu: &cpu,
                },
                io.clone(),
                #[cfg(novarocks_dev_controls)]
                None,
            )
            .await;
        cpu.close().await.unwrap();
        let Ok(Ok(PreparedQueryOperation::LogicalRead(read))) = result else {
            panic!("a refused description must not refuse the read")
        };
        let (_, template, _) = read.into_parts();
        let shown = template.plan_display().unwrap().publish();
        let withheld = matches!(outcome, Outcome::ReadDisplayDenied);
        assert_eq!(shown == shown.restricted(), withheld);
        assert_eq!(
            *events.lock().unwrap(),
            ["access", "display", "seal", "close"]
        );
        drop((template, context, custody, compiler, scope, io, cpu));
        owner.finish();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        return;
    }
    let explain = if json_request {
        ExplainInput::distributed_json(query, true)
    } else if io_request {
        ExplainInput::io(query)
    } else {
        ExplainInput::validate(query)
    };
    let result = compiler
        .prepare_explain_async(
            explain,
            crate::sql::session::ExplainDetail::Logical,
            &context,
            None,
            &scope,
            ExplainPreparationPorts {
                connector: &custody,
                cpu: &cpu,
                io: io.clone(),
                timing: None,
                query_local_overlays: Vec::new(),
                original_context: None,
            },
        )
        .await;
    cpu.close().await.unwrap();
    assert_eq!(topology.reads(), usize::from(io_request || json_request));
    let first = match outcome {
        Outcome::IoTopologyFailure => {
            assert!(matches!(
                result,
                Ok(Err(CoordinatorQueryCompilerError::Application(_)))
            ));
            "access"
        }
        Outcome::JsonSuccess => {
            let Ok(Ok(PreparedAsyncExplain::LogicalJson(body))) = result else {
                panic!("expected LOGICAL distributed output")
            };
            let document: serde_json::Value = serde_json::from_str(&body).unwrap();
            let fragments = document.as_object().unwrap();
            assert_eq!(
                fragments
                    .values()
                    .filter(|root| root["name"] == "Output")
                    .count(),
                1
            );
            "access"
        }
        Outcome::IoSuccess => {
            let Ok(Ok(PreparedAsyncExplain::Json(body))) = result else {
                panic!("expected the query IO document")
            };
            let document: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(document["inputTableColumnInfos"], serde_json::json!([]));
            assert!(document.get("outputTable").is_none());
            "access"
        }
        Outcome::Success => {
            assert!(matches!(result, Ok(Ok(PreparedAsyncExplain::Valid))));
            "access"
        }
        Outcome::AccessDenied | Outcome::DisplayDenied | Outcome::JsonDenied => {
            assert!(matches!(result,
                Ok(Err(CoordinatorQueryCompilerError::Analyze(error)))
                    if error.kind() == AnalyzeErrorKind::PermissionDenied
            ));
            "access"
        }
        Outcome::CancelDuringAccess => {
            assert!(matches!(
                result,
                Ok(Err(CoordinatorQueryCompilerError::Control(
                    novarocks_scalar_types::CompileControlError::Cancelled
                )))
            ));
            "access"
        }
        Outcome::CatalogError => {
            assert!(matches!(
                result,
                Ok(Err(CoordinatorQueryCompilerError::Analyze(error)))
                    if error.kind() == AnalyzeErrorKind::ViewIsRecursive
            ));
            "catalog"
        }
        Outcome::ReadSuccess | Outcome::ReadDisplayDenied => unreachable!(),
        Outcome::CloseFailure | Outcome::IoCloseFailure | Outcome::JsonCloseFailure => {
            assert!(result.is_err());
            assert!(custody.local_health_failure().is_some());
            "access"
        }
    };
    if (io_request || json_request) && !matches!(outcome, Outcome::IoTopologyFailure) {
        assert_eq!(*events.lock().unwrap(), [first, "display", "seal", "close"]);
    } else {
        assert_eq!(*events.lock().unwrap(), [first, "seal", "close"]);
    }
    drop((context, custody, compiler, scope, io, cpu));
    owner.finish();
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[tokio::test]
async fn validation_ignores_logical_detail_and_closes_without_reading_the_worker_count() {
    prepare_description(Outcome::Success).await;
}

#[tokio::test]
async fn failed_and_cancelled_validation_seals_observations_and_preserves_the_failure() {
    prepare_description(Outcome::CatalogError).await;
    prepare_description(Outcome::AccessDenied).await;
    prepare_description(Outcome::CancelDuringAccess).await;
    prepare_description(Outcome::CloseFailure).await;
}

#[tokio::test]
async fn io_checks_display_before_closing_and_preserves_denial_and_exit_failures() {
    prepare_description(Outcome::IoSuccess).await;
    prepare_description(Outcome::IoTopologyFailure).await;
    prepare_description(Outcome::DisplayDenied).await;
    prepare_description(Outcome::IoCloseFailure).await;
}

#[tokio::test]
async fn distributed_display_releases_the_original_access_on_success_denial_and_close_failure() {
    prepare_description(Outcome::JsonSuccess).await;
    prepare_description(Outcome::JsonDenied).await;
    prepare_description(Outcome::JsonCloseFailure).await;
}

#[tokio::test]
async fn a_read_runs_without_plan_descriptions_its_submitter_cannot_see() {
    prepare_description(Outcome::ReadSuccess).await;
    prepare_description(Outcome::ReadDisplayDenied).await;
}
