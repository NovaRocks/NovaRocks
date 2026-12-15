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

//! Real planning-CPU ownership, cancellation and whole-SET refusal probes.
use super::super::{
    SessionNamespace, TrinoSessionWork, lower_trino_session_action, resolve_database_context,
};
use super::*;
use crate::task_execution::blocking_io::tests::OriginalExecutorsFixture;
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_query::sql::session::registry::{
    SessionCatalogPropertyAdmission, SessionCatalogPropertyPort, SessionPropertyValue,
};
use novarocks_query::sql::trino_admission::{TrinoStatementAction, admit_trino_statement};
use novarocks_query::statement_kind::StatementKind;
use novarocks_sql::compiler::{SqlCancellationObservation, SqlFunctionCatalog};
use novarocks_workload_control::{
    ResultCapacityConfig, ResultWindowAlias, ResultWindowClass, RootWork, WorkClass, WorkRequest,
    WorkloadConfig, WorkloadControl,
};
use std::sync::{
    Condvar, RwLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

struct SystemOnly;
impl SessionCatalogPropertyPort for SystemOnly {
    fn session_property_catalog(
        &self,
        _: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
        panic!("a system property has no catalog scope")
    }
}

struct CheckpointGate {
    armed: AtomicBool,
    cancelled: AtomicBool,
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    release: Condvar,
    thread: Mutex<Option<std::thread::ThreadId>>,
}
impl CheckpointGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(true),
            cancelled: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            release: Condvar::new(),
            thread: Mutex::new(None),
        })
    }
    fn release(&self) {
        *self.released.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.release.notify_all();
    }
}
impl SqlCancellationObservation for CheckpointGate {
    fn is_cancelled(&self) -> bool {
        if self.armed.swap(false, Ordering::SeqCst) {
            *self.thread.lock().unwrap() = Some(std::thread::current().id());
            self.entered.notify_one();
            let mut released = self.released.lock().unwrap();
            while !*released {
                let waited = self
                    .release
                    .wait_timeout(released, Duration::from_secs(5))
                    .unwrap();
                released = waited.0;
                assert!(
                    !waited.1.timed_out() || *released,
                    "the test must release the actual CPU checkpoint"
                );
            }
        }
        self.cancelled.load(Ordering::SeqCst)
    }
}
struct ReleaseGate(Arc<CheckpointGate>);
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct Fixture {
    executors: OriginalExecutorsFixture,
    cpu: Arc<CoordinatorPlanningCpuSource>,
    workload: WorkloadControl,
    root: RootWork,
    window: ResultWindowAlias,
    registry: Arc<SessionPropertyRegistry>,
    live: SessionSqlState,
}
impl Fixture {
    fn new(capacity: ResultCapacityConfig) -> Self {
        let (executors, _supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(
                tokio::runtime::Handle::current(),
            );
        let cpu = CoordinatorPlanningCpuSource::new(executors.dispatcher());
        let workload = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        workload.configure_result_capacity(capacity).unwrap();
        workload.mark_ready().unwrap();
        let (root, window) = workload
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let window = window.retain_alias();
        let registry = Arc::new(SessionPropertyRegistry::new().unwrap());
        let mut live = SessionSqlState::default();
        live.apply_effects(&novarocks_query::session_effects::SessionEffects::property(
            registry
                .prepare_sql("novarocks_pipeline_dop", SessionPropertyValue::Integer(7))
                .unwrap(),
        ))
        .unwrap();
        Self {
            executors,
            cpu,
            workload,
            root,
            window,
            registry,
            live,
        }
    }
    fn input(&self, sql: &str, control: SqlCompileControl) -> SessionPropertyCpuInput {
        let source: Arc<str> = Arc::from(sql);
        let (_, TrinoSessionWork::Mutation(mutation)) = parse_session_action(sql) else {
            panic!("one original SET SESSION");
        };
        self.mutation_input(
            source,
            SessionPropertyMutation {
                mutation: Box::new(mutation),
                parameters: None,
                catalogs: Arc::new(SystemOnly),
            },
            control,
        )
    }
    fn mutation_input(
        &self,
        source: Arc<str>,
        mutation: SessionPropertyMutation,
        control: SqlCompileControl,
    ) -> SessionPropertyCpuInput {
        let functions: Arc<dyn SqlFunctionCatalog> =
            Arc::new(novarocks_builtin_functions::build_builtin_engine_function_catalog().unwrap());
        SessionPropertyCpuInput {
            source,
            mutation,
            staged: self.live.clone(),
            statement_time: crate::application::test_statement_time(),
            registry: Arc::clone(&self.registry),
            interpreter: Arc::new(
                crate::query_execution::required_constant_eval::test_required_constant_interpreter(
                ),
            ),
            control,
            scope: self.root.owner.scope(),
            window: self.window.clone(),
            catalog: Arc::new(RwLock::new(
                novarocks_sql::planning::catalog::PlannerMemoryCatalog::default(),
            )),
            functions,
            policy: crate::application::test_constant_policy(),
        }
    }
    fn tail(&self) -> SetTail {
        SetTail {
            planning_cpu: Arc::clone(&self.cpu),
            preparation: None,
            prepared: None,
            health: None,
        }
    }
    async fn close(mut self, tail: SetTail) {
        drop(tail);
        self.cpu.close().await.unwrap();
        drop(self.cpu);
        self.executors.shutdown().await;
        assert_eq!(
            self.window.retained_payload_bytes(),
            0,
            "output/source backing really dropped independently of CPU exit"
        );
        drop(self.window);
        self.root.owner.complete();
        self.root.business.release();
        assert_eq!(self.workload.snapshot().root_responsibilities, 0);
    }
}
fn poll_context() -> Context<'static> {
    Context::from_waker(std::task::Waker::noop())
}
async fn closed(tail: &mut SetTail) {
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| tail.poll_closed(cx)),
    )
    .await
    .unwrap();
    assert!(tail.local_health_failure().is_none());
}
fn assert_old_live(fixture: &Fixture) {
    assert_eq!(fixture.live.execution_settings().pipeline_dop(), Some(7));
    assert_eq!(
        fixture
            .live
            .render_session_property("novarocks_pipeline_dop")
            .as_deref(),
        Some("7")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn set_borrowed_wait_drop_keeps_real_cpu_and_result_custody_distinct() {
    let fixture = Fixture::new(ResultCapacityConfig::V1);
    let gate = CheckpointGate::new();
    let release = ReleaseGate(Arc::clone(&gate));
    let mut tail = fixture.tail();
    tail.start(fixture.input(
        "SET SESSION novarocks_pipeline_dop = 2 + 0",
        SqlCompileControl::new(None, gate.clone()),
    ));
    let mut borrowed = Box::pin(std::future::poll_fn(|cx| tail.poll_preparation(cx)));
    assert!(borrowed.as_mut().poll(&mut poll_context()).is_pending());
    drop(borrowed);
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    assert_ne!(
        gate.thread.lock().unwrap().unwrap(),
        std::thread::current().id()
    );
    assert!(tail.preparation.is_some());
    assert!(tail.prepared.is_none());
    assert!(
        tail.poll_closed(&mut poll_context()).is_pending(),
        "a blocked actual worker is not closed"
    );
    assert_old_live(&fixture);
    drop(release);
    closed(&mut tail).await;
    let PreparedSessionProperties { staged, effects } = tail.prepared.take().unwrap().unwrap();
    assert_eq!(staged.execution_settings().pipeline_dop(), Some(2));
    assert_old_live(&fixture);
    assert!(
        fixture.window.retained_payload_bytes() > 0,
        "CPU exit does not destroy the received typed result"
    );
    drop(staged);
    assert!(
        fixture.window.retained_payload_bytes() > 0,
        "the original effect consumer still owns the CV"
    );
    drop(effects);
    assert_eq!(fixture.window.retained_payload_bytes(), 0);
    fixture.close(tail).await;
}

#[tokio::test(flavor = "current_thread")]
async fn set_cancel_observation_waits_for_original_cpu_exit_without_property14() {
    let fixture = Fixture::new(ResultCapacityConfig::V1);
    let gate = CheckpointGate::new();
    let release = ReleaseGate(Arc::clone(&gate));
    let mut tail = fixture.tail();
    tail.start(fixture.input(
        "SET SESSION novarocks_pipeline_dop = 2 + 0",
        SqlCompileControl::new(None, gate.clone()),
    ));
    let mut borrowed = Box::pin(std::future::poll_fn(|cx| tail.poll_preparation(cx)));
    assert!(borrowed.as_mut().poll(&mut poll_context()).is_pending());
    drop(borrowed);
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    gate.cancelled.store(true, Ordering::SeqCst);
    assert!(tail.poll_closed(&mut poll_context()).is_pending());
    assert_old_live(&fixture);
    drop(release);
    closed(&mut tail).await;
    let error = match tail.prepared.take().unwrap() {
        Err(error) => error,
        Ok(_) => panic!("cancelled CPU cannot publish prepared state"),
    };
    assert!(
        error
            .user_error()
            .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
    );
    assert_eq!(
        error.compile_control_error(),
        Some(novarocks_scalar_types::CompileControlError::Cancelled)
    );
    assert_old_live(&fixture);
    drop(error);
    fixture.close(tail).await;
}

#[tokio::test(flavor = "current_thread")]
async fn set_whole_cpu_business_failure_is_atomic_and_resource_source_is_not_property14() {
    for resource_refusal in [false, true] {
        let mut capacity = ResultCapacityConfig::V1;
        if resource_refusal {
            capacity.all_objects_bytes[1] = 1;
        }
        let fixture = Fixture::new(capacity);
        let mut tail = fixture.tail();
        tail.start(fixture.input(
            "SET SESSION query_max_run_time = concat(CAST(2 + 1 / 0 AS varchar), 's')",
            SqlCompileControl::unbounded(),
        ));
        closed(&mut tail).await;
        let error = match tail.prepared.take().unwrap() {
            Err(error) => error,
            Ok(_) => panic!("the assignment must reject"),
        };
        assert_old_live(&fixture);
        if resource_refusal {
            assert!(
                error.user_error().is_none_or(
                    |error| error.code().as_str() != "sql.admit.invalid_session_property"
                )
            );
            let Some(novarocks_scalar_types::CompileControlError::Source(source)) =
                error.compile_control_error()
            else {
                panic!("original Root resource refusal remains in the compile-control port");
            };
            assert!(source.downcast_ref::<WorkError>().is_some());
            assert_eq!(source.failure_fact().class(), FailureClass::Resource);
        } else {
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.invalid_session_property"
            );
            assert!(
                error.message().contains("query_max_run_time"),
                "the assignment authored the actual Data refusal"
            );
            assert_eq!(
                error.failure_cause().unwrap().failure_fact().class(),
                FailureClass::Data
            );
        }
        drop(error);
        fixture.close(tail).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn scoped_set_and_reset_use_the_same_catalog_key_and_original_cpu() {
    use novarocks_connector_types::{
        ConnectorInstanceId, ConnectorProviderBindingKey, ConnectorProviderId, ProviderBindingEpoch,
    };
    use novarocks_mv::session_properties::{
        INCREMENTAL_REFRESH_ENABLED, incremental_refresh_enabled_declaration,
    };
    use novarocks_query::sql::session::registry::{
        CatalogPropertyDeclarationFactory, CatalogPropertyIdentity, CatalogPropertyMetadata,
        PropertyDeclaration, SessionPropertyError,
    };

    struct IcebergDeclarations(ConnectorProviderId);
    impl CatalogPropertyDeclarationFactory for IcebergDeclarations {
        fn provider_id(&self) -> &ConnectorProviderId {
            &self.0
        }
        fn declarations(
            &self,
            _: &CatalogPropertyIdentity,
            _: &[(String, String)],
        ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
            Ok(vec![incremental_refresh_enabled_declaration()?])
        }
    }

    struct ObservedCatalog(Arc<CatalogPropertyMetadata>);
    impl SessionCatalogPropertyPort for ObservedCatalog {
        fn session_property_catalog(
            &self,
            name: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            assert_eq!(name, "lake");
            Ok(SessionCatalogPropertyAdmission::Ready(Arc::clone(&self.0)))
        }
    }

    let provider_id = ConnectorProviderId::parse("iceberg").unwrap();
    let registry = Arc::new(
        SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(IcebergDeclarations(
            provider_id.clone(),
        ))])
        .unwrap(),
    );
    let instance_id = ConnectorInstanceId::parse("lake").unwrap();
    let binding_key = ConnectorProviderBindingKey {
        instance_id: instance_id.clone(),
        incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
    };
    let identity = CatalogPropertyIdentity {
        attachment_id: uuid::Uuid::from_u128(1),
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId::from_bytes(
            [1; 16],
        ),
        instance_id,
        provider_id,
        generation: 1,
        binding_key: binding_key.clone(),
    };
    let metadata = Arc::new(registry.bind_catalog("lake", identity, &[]).unwrap());
    for (source, expected_kind) in [
        (
            r#"SET SESSION "LAKE"."INCREMENTAL_REFRESH_ENABLED" = false OR false"#,
            StatementKind::SetSession,
        ),
        (
            r#"RESET SESSION "LAKE"."INCREMENTAL_REFRESH_ENABLED""#,
            StatementKind::ResetSession,
        ),
    ] {
        let reset = expected_kind == StatementKind::ResetSession;
        let mut capacity = ResultCapacityConfig::V1;
        if reset {
            // A value evaluation could not allocate even its first backing.
            capacity.all_objects_bytes[1] = 1;
        }
        let mut fixture = Fixture::new(capacity);
        fixture.registry = Arc::clone(&registry);
        if reset {
            let value = metadata
                .prepare_header("lake", INCREMENTAL_REFRESH_ENABLED, "false")
                .unwrap();
            fixture
                .live
                .apply_effects(&novarocks_query::session_effects::SessionEffects::property(
                    value,
                ))
                .unwrap();
        }
        let (kind, TrinoSessionWork::Mutation(mutation)) = parse_session_action(source) else {
            panic!("expected a scoped mutation");
        };
        assert_eq!(kind, expected_kind);
        let mut tail = fixture.tail();
        tail.start(fixture.mutation_input(
            Arc::from(source),
            SessionPropertyMutation {
                mutation: Box::new(mutation),
                parameters: None,
                catalogs: Arc::new(ObservedCatalog(Arc::clone(&metadata))),
            },
            SqlCompileControl::unbounded(),
        ));
        closed(&mut tail).await;
        let PreparedSessionProperties { staged, effects } = tail.prepared.take().unwrap().unwrap();
        let existing = SessionPropertyValue::Boolean(false);
        let get = |state: &SessionSqlState| {
            state
                .property_inputs()
                .read_catalog_override_for_binding(&binding_key, INCREMENTAL_REFRESH_ENABLED)
                .cloned()
        };
        assert_eq!(get(&fixture.live), reset.then_some(existing.clone()));
        assert_eq!(get(&staged), (!reset).then_some(existing));
        assert_old_live(&fixture);
        assert_eq!(staged.execution_settings().pipeline_dop(), Some(7));
        let canonical = format!("lake.{INCREMENTAL_REFRESH_ENABLED}");
        if reset {
            assert_eq!(effects.reset_properties().collect::<Vec<_>>(), [canonical]);
            assert_eq!(effects.set_properties().count(), 0);
            assert_eq!(fixture.window.retained_payload_bytes(), 0);
            assert_eq!(
                staged
                    .property_inputs()
                    .raw_catalog_value("lake", INCREMENTAL_REFRESH_ENABLED),
                None
            );
        } else {
            assert_eq!(
                effects.set_properties().collect::<Vec<_>>(),
                [(canonical, "false".into())]
            );
            assert!(effects.reset_properties().next().is_none());
            assert!(fixture.window.retained_payload_bytes() > 0);
        }
        drop(staged);
        drop(effects);
        fixture.close(tail).await;
    }
}

fn parse_session_action(source: &str) -> (StatementKind, TrinoSessionWork) {
    let statement = novarocks_sql_parser::parser::parse_statement(source).unwrap();
    let TrinoStatementAction::Session(action) = admit_trino_statement(source, statement).unwrap()
    else {
        panic!("expected an admitted session action");
    };
    lower_trino_session_action(action)
}

#[tokio::test(flavor = "current_thread")]
async fn trino_set_time_zone_uses_original_scoped_constants_and_effects() {
    use novarocks_query::session_effects::SessionEffects;
    use novarocks_scalar_types::TimeZoneKey;

    for (source, expected_zone, expected_error) in [
        ("SET TIME ZONE 'UTC'", Some("UTC"), None),
        (
            "SET TIME ZONE 'America/Los_Angeles'",
            Some("America/Los_Angeles"),
            None,
        ),
        ("SET TIME ZONE 'GMT+0'", Some("UTC"), None),
        ("SET TIME ZONE '+' || '14:00'", Some("+14:00"), None),
        (
            "SET TIME ZONE INTERVAL '-05:30' HOUR TO MINUTE",
            Some("-05:30"),
            None,
        ),
        ("SET TIME ZONE LOCAL", None, None),
        ("SET TIME ZONE 42", None, Some("sql.analyze.type_mismatch")),
        (
            "SET TIME ZONE INTERVAL '1' MONTH",
            None,
            Some("sql.analyze.type_mismatch"),
        ),
        (
            "SET TIME ZONE INTERVAL '00:00:01' HOUR TO SECOND",
            None,
            Some("sql.analyze.invalid_literal"),
        ),
        (
            "SET TIME ZONE INTERVAL '00:00:00.0000001' HOUR TO SECOND",
            Some("UTC"),
            None,
        ),
        (
            "SET TIME ZONE INTERVAL '00:00:00.0000001' HOUR TO SECOND(7)",
            None,
            Some("sql.analyze.invalid_literal"),
        ),
        (
            "SET TIME ZONE INTERVAL '14:01' HOUR TO MINUTE",
            None,
            Some("query.execution.invalid_function_argument"),
        ),
    ] {
        let mut fixture = Fixture::new(ResultCapacityConfig::V1);
        let original = TimeZoneKey::parse("Asia/Shanghai").unwrap();
        let original_effects: SessionEffects = fixture
            .registry
            .prepare_trino_time_zone(Some(original))
            .unwrap();
        fixture.live.apply_effects(&original_effects).unwrap();

        let (kind, TrinoSessionWork::Mutation(mutation)) = parse_session_action(source) else {
            panic!("SET TIME ZONE must use the original mutation action");
        };
        assert_eq!(kind, StatementKind::SetTimeZone);
        let mut tail = fixture.tail();
        tail.start(fixture.mutation_input(
            Arc::from(source),
            SessionPropertyMutation {
                mutation: Box::new(mutation),
                parameters: None,
                catalogs: Arc::new(SystemOnly),
            },
            SqlCompileControl::unbounded(),
        ));
        closed(&mut tail).await;
        match (tail.prepared.take().unwrap(), expected_zone, expected_error) {
            (Ok(prepared), Some(expected), None) => {
                assert_eq!(
                    prepared.effects.set_properties().collect::<Vec<_>>(),
                    [("time_zone_id".to_owned(), expected.to_owned())]
                );
                assert_eq!(prepared.effects.reset_properties().count(), 0);
                assert_eq!(
                    prepared.staged.effective_time_zone(TimeZoneKey::UTC).name(),
                    expected
                );
            }
            (Ok(prepared), None, None) => {
                assert_eq!(
                    prepared.effects.reset_properties().collect::<Vec<_>>(),
                    ["time_zone_id"]
                );
                assert_eq!(prepared.effects.set_properties().count(), 0);
                assert_eq!(
                    prepared.staged.effective_time_zone(TimeZoneKey::UTC),
                    TimeZoneKey::UTC
                );
            }
            (Err(error), _, Some(expected)) => {
                assert_eq!(
                    error.user_error().unwrap().code().as_str(),
                    expected,
                    "{source}"
                );
            }
            (Err(error), _, None) => panic!("{source}: {error}"),
            (Ok(_), _, Some(expected)) => panic!("{source} should fail with {expected}"),
        }
        assert_eq!(fixture.live.effective_time_zone(TimeZoneKey::UTC), original);
        fixture.close(tail).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn trino_system_set_and_reset_do_not_consult_the_catalog() {
    for (source, expected_kind, expected_dop) in [
        (
            r#"SET SESSION "NOVAROCKS_PIPELINE_DOP" = 1 + 2"#,
            StatementKind::SetSession,
            Some(3),
        ),
        (
            r#"RESET SESSION "NOVAROCKS_PIPELINE_DOP""#,
            StatementKind::ResetSession,
            None,
        ),
    ] {
        let fixture = Fixture::new(ResultCapacityConfig::V1);
        let (kind, TrinoSessionWork::Mutation(mutation)) = parse_session_action(source) else {
            panic!("expected a scoped mutation");
        };
        assert_eq!(kind, expected_kind);
        let mut tail = fixture.tail();
        tail.start(fixture.mutation_input(
            Arc::from(source),
            SessionPropertyMutation {
                mutation: Box::new(mutation),
                parameters: None,
                catalogs: Arc::new(SystemOnly),
            },
            SqlCompileControl::unbounded(),
        ));
        closed(&mut tail).await;
        let PreparedSessionProperties { staged, effects } = tail.prepared.take().unwrap().unwrap();
        assert_old_live(&fixture);
        assert_eq!(staged.execution_settings().pipeline_dop(), expected_dop);
        if expected_kind == StatementKind::ResetSession {
            assert_eq!(effects.set_properties().count(), 0);
            assert_eq!(
                effects.reset_properties().collect::<Vec<_>>(),
                ["novarocks_pipeline_dop"]
            );
        } else {
            assert_eq!(effects.reset_properties().count(), 0);
            assert_eq!(
                effects.set_properties().collect::<Vec<_>>(),
                [(String::from("novarocks_pipeline_dop"), String::from("3"))]
            );
        }
        drop(staged);
        drop(effects);
        fixture.close(tail).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn trino_use_preserves_identifiers_and_resolves_the_actual_namespace() {
    use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorStopOwner};
    use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
    use novarocks_query::session_error::QueryServiceErrorKind;
    use novarocks_query::sql::catalog::{SessionCatalogPort, SessionCatalogService};
    use novarocks_query::sql::trino_admission::UseAdmitError;

    #[derive(Default)]
    struct NamespaceCatalog(Mutex<Vec<String>>);
    impl SessionCatalogPropertyPort for NamespaceCatalog {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            panic!("USE does not evaluate a catalog property")
        }
    }
    #[async_trait::async_trait]
    impl SessionCatalogPort for NamespaceCatalog {
        fn database_exists(&self, database: &str) -> Result<bool, QueryServiceError> {
            self.0.lock().unwrap().push(format!("local:{database}"));
            Ok(true)
        }

        fn require_external_catalog_ready(&self, catalog: &str) -> Result<(), QueryServiceError> {
            self.0.lock().unwrap().push(format!("ready:{catalog}"));
            match catalog {
                "missing_cat" | "lake.other" => Err(UseAdmitError::catalog_not_found(catalog)),
                "forbidden" => Err(QueryServiceError::new(
                    QueryServiceErrorKind::PermissionDenied,
                    "original catalog authorization refusal",
                )),
                _ => Ok(()),
            }
        }

        async fn external_namespace_exists(
            &self,
            _: ConnectorRequestContext,
            _: &QueryResultCapacityBinding,
            catalog: &str,
            database: &str,
        ) -> Result<bool, QueryServiceError> {
            self.0
                .lock()
                .unwrap()
                .push(format!("external:{catalog}.{database}"));
            match database {
                "missing" => Ok(false),
                "provider_offline" => Err(QueryServiceError::new(
                    QueryServiceErrorKind::Unavailable,
                    "original provider failure",
                )),
                "cancelled" => Err(QueryServiceError::new(
                    QueryServiceErrorKind::Interrupted,
                    "original cancellation",
                )),
                _ => Ok(true),
            }
        }
    }

    let observations = Arc::new(NamespaceCatalog::default());
    let resolver: SessionCatalogService = observations.clone();
    let fixture = Fixture::new(ResultCapacityConfig::V1);
    let capacity =
        QueryResultCapacityBinding::try_new(&fixture.root.owner.scope(), fixture.window.clone())
            .unwrap();
    let stop = ConnectorStopOwner::new();
    for (source, current, expected, calls) in [
        (
            r#"USE "LAKE"."MiXeD""#,
            None,
            Ok((Some("lake"), "mixed")),
            &["ready:lake", "external:lake.mixed"][..],
        ),
        (
            "USE db",
            Some("lake"),
            Ok((None, "db")),
            &["ready:lake", "external:lake.db"][..],
        ),
        (
            "USE default_catalog.db",
            Some("lake"),
            Ok((Some("default_catalog"), "db")),
            &["local:db"][..],
        ),
        (
            "USE db",
            Some("default_catalog"),
            Ok((None, "db")),
            &["local:db"][..],
        ),
        (
            r#"USE "lake.other".db"#,
            None,
            Err((
                QueryServiceErrorKind::Parse,
                Some("sql.admit.use_catalog_not_found"),
            )),
            &["ready:lake.other"][..],
        ),
        (
            "USE missing_cat.db",
            None,
            Err((
                QueryServiceErrorKind::Parse,
                Some("sql.admit.use_catalog_not_found"),
            )),
            &["ready:missing_cat"][..],
        ),
        (
            "USE lake.missing",
            None,
            Err((
                QueryServiceErrorKind::Parse,
                Some("sql.admit.use_schema_not_found"),
            )),
            &["ready:lake", "external:lake.missing"][..],
        ),
        (
            "\n  USE db",
            None,
            Err((
                QueryServiceErrorKind::Parse,
                Some("sql.admit.use_missing_catalog"),
            )),
            &[][..],
        ),
        (
            "USE forbidden.db",
            None,
            Err((QueryServiceErrorKind::PermissionDenied, None)),
            &["ready:forbidden"][..],
        ),
        (
            "USE lake.provider_offline",
            None,
            Err((QueryServiceErrorKind::Unavailable, None)),
            &["ready:lake", "external:lake.provider_offline"][..],
        ),
        (
            "USE lake.cancelled",
            None,
            Err((QueryServiceErrorKind::Interrupted, None)),
            &["ready:lake", "external:lake.cancelled"][..],
        ),
    ] {
        let (
            kind,
            TrinoSessionWork::Use {
                catalog,
                schema,
                span,
            },
        ) = parse_session_action(source)
        else {
            panic!("expected an admitted USE");
        };
        assert_eq!(kind, StatementKind::Use);
        let result = resolve_database_context(
            &resolver,
            current,
            SessionNamespace {
                catalog: catalog.as_ref(),
                schema: &schema,
                source,
                span,
            },
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(30),
                stop.view(),
                1024,
                2048,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
            &capacity,
        )
        .await;
        match expected {
            Ok((catalog, database)) => {
                let context = result.unwrap();
                assert_eq!(context.catalog.as_deref(), catalog, "{source}");
                assert_eq!(context.database, database, "{source}");
            }
            Err((kind, code)) => {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), kind, "{source}");
                assert_eq!(error.user_error().map(|error| error.code().as_str()), code);
                let location = error.user_error().and_then(|error| error.location());
                if code == Some("sql.admit.use_missing_catalog") {
                    let location = location.expect("original USE position");
                    assert_eq!((location.line(), location.column()), (2, 3));
                } else {
                    assert!(location.is_none(), "{source}");
                }
            }
        }
        assert_eq!(
            observations.0.lock().unwrap().drain(..).collect::<Vec<_>>(),
            calls
        );
    }
    drop(capacity);
    let tail = fixture.tail();
    fixture.close(tail).await;
}

struct OriginalSetCpuPanic;
struct PanickingCheckpoint;
impl SqlCancellationObservation for PanickingCheckpoint {
    fn is_cancelled(&self) -> bool {
        // This is the actual synchronous SET body on the installed worker.
        // Its original input unwinds and drops before that worker reports exit.
        std::panic::panic_any(OriginalSetCpuPanic)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn set_original_cpu_worker_panic_health_never_becomes_property_data() {
    let fixture = Fixture::new(ResultCapacityConfig::V1);
    let mut tail = fixture.tail();
    tail.start(fixture.input(
        "SET SESSION novarocks_pipeline_dop = 2 + 0",
        SqlCompileControl::new(None, Arc::new(PanickingCheckpoint)),
    ));
    let health = tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            let _ = tail.poll_closed(cx);
            tail.local_health_failure()
                .map_or(Poll::Pending, Poll::Ready)
        }),
    )
    .await
    .unwrap();
    let original = health
        .cause()
        .source()
        .and_then(|cause| cause.downcast_ref::<novarocks_query::cpu::ExecutorJobFailure>())
        .expect("the same installed worker's original failure");
    assert!(original.original_payload_is::<OriginalSetCpuPanic>());
    assert!(
        tail.prepared.is_none(),
        "worker panic is never a prepared business error or property14"
    );
    assert!(matches!(
        tail.poll_retirement(&mut poll_context()),
        Poll::Ready(Err(_))
    ));
    assert_old_live(&fixture);
    // Unwinding disposed the real SessionPropertyCpuInput. A health verdict
    // remains failed even when these input/result bytes have actually exited.
    assert_eq!(fixture.window.retained_payload_bytes(), 0);
    drop(health);
    drop(tail);
    // The real executor owners must still join and the original Root must
    // reach zero. No Source failure is reclassified as a successful close.
    let Fixture {
        mut executors,
        cpu,
        workload,
        root,
        window,
        ..
    } = fixture;
    assert!(
        cpu.close().await.is_err(),
        "the unhealthy original source must not claim close success"
    );
    drop(cpu);
    executors.shutdown().await;
    assert_eq!(window.retained_payload_bytes(), 0);
    drop(window);
    root.owner.complete();
    root.business.release();
    assert_eq!(workload.snapshot().root_responsibilities, 0);
}
