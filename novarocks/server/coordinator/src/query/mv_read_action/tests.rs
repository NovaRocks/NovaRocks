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

//! Original metadata admission and CPU composition of the prepared Explain Source.
use super::*;
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;
use crate::query_execution::internal_result_cpu::InternalResultCpuOwner;
use novarocks_query::{cancellation::QueryCancellationView, cpu::CoordinatorCpuExecutorConfig};
use novarocks_workload_control::{
    ControlStorageConfig, ResultCapacityConfig, ResultWindowGrant, RootWork, WorkClass,
    WorkRequest, WorkloadConfig, WorkloadControl,
    joint_admission::{JointProgress, JointProgressDriver, ResponsibilityConfig},
};
use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};

async fn with_original_driver<F: std::future::Future>(
    control: &WorkloadControl,
    driver: &mut JointProgressDriver,
    future: F,
) -> F::Output {
    tokio::pin!(future);
    loop {
        match driver.step() {
            JointProgress::More => tokio::task::yield_now().await,
            JointProgress::Idle(revision) => {
                tokio::select! {
                    biased;
                    result = &mut future => return result,
                    // A pending original can itself record progress. Give its
                    // forwarder and the original timeout a scheduler turn.
                    _ = control.wait_progress(revision) => tokio::task::yield_now().await,
                }
            }
        }
    }
}

struct Fixture {
    explain_ports: Option<IcebergMvCorePorts>,
    cpu: InternalResultCpuOwner,
    control: WorkloadControl,
    driver: JointProgressDriver,
    root: RootWork,
    local: Option<ResultWindowGrant>,
    state: Option<State>,
}
impl Fixture {
    async fn for_explain(level: Option<novarocks_sql::compiler::ExplainLevel>) -> Self {
        Self::with_source_explain(level, None).await
    }
    async fn with_source_explain(
        level: Option<novarocks_sql::compiler::ExplainLevel>,
        source: Option<Arc<source_projection_tests::SourceFixture>>,
    ) -> Self {
        let mut control = WorkloadControl::try_new_counted(WorkloadConfig {
            root_limit: 8,
            business_limit: 8,
            query_concurrency_limit: 8,
            scope_records_limit: 8,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let (_, mut driver) = control
            .configure_responsibility(ResponsibilityConfig {
                work_per_turn: NonZeroUsize::new(7).unwrap(),
            })
            .unwrap();
        control
            .configure_control_storage(ControlStorageConfig::new(8, &[]))
            .unwrap();
        control
            .configure_result_capacity(ResultCapacityConfig::V1)
            .unwrap();
        let cpu = InternalResultCpuOwner::try_new(
            CoordinatorCpuExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
            &mut control,
        )
        .unwrap();
        control.mark_ready().unwrap();
        let (root, local) = control
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let scope = root.owner.scope();
        let origin = local.retain_alias();
        let producer = LocalResultProducer::try_new(
            &scope,
            origin.clone(),
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
        )
        .unwrap();
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &control,
                &mut driver,
                std::future::poll_fn(|cx| {
                    let ready = io.poll_progress(&root.owner, cx).unwrap();
                    if ready {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            ),
        )
        .await
        .unwrap();
        let input = {
            let level = level.expect("Explain fixture requires an explicit level");
            let ports = if let Some(source) = &source {
                source.ports()
            } else {
                let host = Arc::new(novarocks_catalog::ConnectorControlHost::new());
                {
                    let trc_catalog = Arc::new(
                        crate::catalog_application::query_catalog::new_query_catalog_service(),
                    );
                    let trc_controls = host.clone();
                    let trc_system_relations = std::sync::Arc::new(
                        novarocks_query::system_tables::SystemTableRegistry::try_new([])
                            .expect("sealed declaration fixture"),
                    );
                    IcebergMvCorePorts::new(
                        Arc::new(
                            novarocks_builtin_functions::build_builtin_engine_function_catalog()
                                .unwrap(),
                        ),
                        trc_catalog.clone(),
                        None,
                        trc_controls.clone(),
                        host,
                        Default::default(),
                        Arc::new(
                            novarocks_connector_api::connector::UnavailableMvStorageObservationPort,
                        ),
                        crate::application::test_constant_policy(),
                        Arc::new(novarocks_query::view::QueryViewService::new()),
                        trc_system_relations,
                        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
                    )
                }
            };
            Box::new(MvExplainPreparationInput {
                optimizer_settings: Default::default(),
                query_memory_budget_bytes: 2 * 1024 * 1024 * 1024,
                session_properties: None,
                ports,
                current_catalog: Some("ice".into()),
                current_database: if source.is_some() { "sales" } else { "db" }.into(),
                statement: crate::mv::domain::application::MvRefreshRequest {
                    name_parts: vec![
                        source
                            .as_ref()
                            .map_or("missing_mv", |source| source.view_name())
                            .into(),
                    ],
                    mode: crate::mv::domain::application::MvRefreshRequestMode::IncrementalAllowed,
                },
                level,
                context: novarocks_connector_api::connector::ConnectorRequestContext::try_new(
                    Instant::now() + Duration::from_secs(5),
                    novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
                    4096,
                    64 * 1024,
                    novarocks_connector_types::testkit::statement_operation_identity(),
                )
                .unwrap(),
            })
        };
        let explain_ports = input.ports.clone();
        let mut state = State {
            family: novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            runtime: tokio::runtime::Handle::current(),
            cancellation: QueryCancellationView::governed(scope.cancellation().unwrap(), None),
            scope,
            origin: Some(origin),
            producer: Some(producer),
            input: Some(input),
            explain: None,
            io: Some(io),
            original: None,
            job: None,
            marker: None,
            cpu: cpu.runtime(),
            raw_health: None,
            ordinary_io: None,
            wake: Arc::new(Wake::default()),
            in_foreign: false,
            selected: false,
            closed: false,
        };
        state.install_original().unwrap();
        Self {
            explain_ports: Some(explain_ports),
            cpu,
            control,
            driver,
            root,
            local: Some(local),
            state: Some(state),
        }
    }
    async fn business(&mut self) -> Result<StatementActionValue, QueryServiceError> {
        let state = self.state.as_mut().unwrap();
        let driver = &mut self.driver;
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &self.control,
                driver,
                std::future::poll_fn(|cx| {
                    state.wake.0.register(cx.waker());
                    state.poll_prepared(cx)
                }),
            ),
        )
        .await
        .expect("original metadata and CPU owners must make progress")
    }
    async fn close(mut self, cancelled: bool) {
        let state = self.state.as_mut().unwrap();
        let driver = &mut self.driver;
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &self.control,
                driver,
                std::future::poll_fn(|cx| state.poll_close(cx)),
            ),
        )
        .await
        .expect("same original CPU/MIO close")
        .unwrap();
        drop(self.state.take());
        drop(self.explain_ports.take());
        drop(self.local.take());
        if cancelled {
            self.root.owner.complete_after_terminal_cancel_settled();
        } else {
            self.root.owner.complete();
        }
        self.root.business.release();
        drop(self.driver);
        drop(self.control);
        self.cpu
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn explain_original_keeps_the_same_reader_and_its_named_catalog_failure() {
    let mut fixture =
        Fixture::for_explain(Some(novarocks_sql::compiler::ExplainLevel::Costs)).await;
    let original = fixture
        .state
        .as_ref()
        .unwrap()
        .explain
        .as_ref()
        .unwrap()
        .reader
        .clone();
    let error = match fixture.business().await {
        Err(error) => error,
        Ok(_) => panic!("the missing catalog has no target definition to explain"),
    };
    let state = fixture.state.as_ref().unwrap();
    let explain = state.explain.as_ref().unwrap();
    assert!(Arc::ptr_eq(&original, &explain.reader));
    let Err(domain) = explain.result.as_ref().unwrap() else {
        panic!("the original reader failure remains in its receiving slot");
    };
    assert_eq!(
        domain.kind(),
        crate::mv::domain::application::MvApplicationErrorKind::Engine
    );
    assert_eq!(
        domain
            .original_failure()
            .and_then(|cause| cause.downcast_ref::<novarocks_connector_types::ConnectorError>())
            .expect("the original catalog lookup failure remains typed")
            .kind(),
        novarocks_connector_types::ConnectorErrorKind::NotFound
    );
    assert_eq!(error, domain_error(domain.clone()));
    assert!(state.local_health().is_none());
    assert!(state.job.is_none());
    drop(fixture.state.as_mut().unwrap().origin.take());
    drop(fixture.local.take());
    assert_eq!(
        fixture.control.snapshot().result_windows.held_positions,
        [0; 4]
    );
    assert_eq!(fixture.control.snapshot().root_responsibilities, 1);
    let weak = Arc::downgrade(&original);
    drop(original);
    fixture.close(false).await;
    assert!(
        weak.upgrade().is_none(),
        "the same reader/gate closes with its original owner"
    );
}

#[test]
fn explain_domain_projection_preserves_actual_connector_cause_and_missing_pure_identity() {
    use crate::mv::domain::application::MvApplicationErrorKind;
    use novarocks_failure_types::FailureProjection;
    let domain = MvApplicationError::from_connector(
        MvApplicationErrorKind::Engine,
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            "actual metadata admission refusal",
        ),
    );
    let cause = domain.original_failure().unwrap().clone();
    let selected = domain_error(domain);
    assert_eq!(selected.failure_cause(), Some(&cause));
    assert_eq!(
        selected.execution_failure().unwrap().fact(),
        cause.failure_fact()
    );
    assert!(
        selected.compile_control_error().is_none(),
        "a Connector refusal is not a compiler source"
    );

    let compile = novarocks_sql::compiler::SqlCompileError::from(
        novarocks_functions::FunctionBindingError::UnavailableImplementation(
            novarocks_functions::FunctionOverloadId::try_new("fixture/mv-explain/missing-pure-v1")
                .unwrap(),
        ),
    );
    let novarocks_sql::compiler::SqlCompileError::Analyze(ref analyze) = compile else {
        panic!("the actual SQL author provides the missing-pure identity");
    };
    let expected = analyze.code();
    let selected = domain_error(MvApplicationError::from_compile(compile));
    assert_eq!(
        selected.user_error().unwrap().code().as_str(),
        expected.as_str()
    );
    assert!(selected.failure_cause().is_none());
    assert!(selected.compile_control_error().is_none());

    let selected = domain_error(MvApplicationError::from_compile(
        novarocks_sql::compiler::SqlCompileError::ResourceExhausted,
    ));
    assert_eq!(
        selected.compile_control_error(),
        Some(novarocks_scalar_types::CompileControlError::ResourceExhausted)
    );
}

#[path = "tests/source_projection_tests.rs"]
mod source_projection_tests;
