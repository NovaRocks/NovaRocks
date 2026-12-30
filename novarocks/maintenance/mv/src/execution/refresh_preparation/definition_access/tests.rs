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

//! CREATE, REFRESH and EXPLAIN REFRESH drive the original reader through the
//! real turn custody, whose CPU turn aborts on a wait outside the I/O gate.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use novarocks_access_control::*;
use novarocks_access_control_testkit::{Call, TestPolicy, TestUserGroups};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ViewExecutionMode};
use novarocks_failure_types::{FailureProjection, connector_reason::DDL_NOT_SUPPORTED};
use novarocks_query::cancellation::deadlines::*;
use novarocks_query::{cancellation::QueryCancellationView, cpu::CoordinatorCpuExecutorConfig};
use novarocks_query_admission::*;
use novarocks_sql::analyze_error::AnalyzeErrorKind;

use crate::actions::mv_read_action::tests::source_projection::SourceFixture;
use crate::domain::application::{
    MvApplicationError, MvCreateStatement, MvCreateStorage, MvRefreshRequest, MvRefreshRequestMode,
};
use crate::execution::create_preparation::MvCreatePreparationInput;
use crate::execution::create_preparation::PreparedNamedCreate;
use crate::execution::refresh_explain::MvExplainPreparationInput;
use crate::execution::refresh_handoff::MvRefreshPreparationRequest;
use crate::execution::refresh_preparation::async_original::MvRefreshPreparationOriginal;
use crate::execution::refresh_preparation::async_original::MvRefreshPreparationOutput;
use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo;
use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationServices;
use crate::execution::refresh_preparation::pure_reader::MvRefreshPreparationInput;
use crate::execution::refresh_preparation::turn_custody::MvRefreshTurnCustody;
use novarocks_query::internal_result_cpu::InternalResultCpuOwner;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::wake::StatusIntakeWake;

const QUERY: &str = "SELECT o.amount AS amount FROM ice.sales.orders o";
const VIEW_QUERY: &str = "SELECT v.amount AS amount FROM ice.sales.orders_view v";

#[derive(Default)]
struct Wake(futures::task::AtomicWaker);
impl std::fmt::Debug for Wake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DefinitionAccessWake")
    }
}
impl StatusIntakeWake for Wake {
    fn wake(&self) {
        self.0.wake();
    }
}

async fn watchdog<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("definition access test watchdog")
}

/// Answers on a later poll, like a remote group source.
#[derive(Default)]
struct RemoteGroups(TestUserGroups);
#[async_trait]
impl UserGroups for RemoteGroups {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject> {
        tokio::task::yield_now().await;
        self.0.subject(user).await
    }
}

/// One statement with its real CPU, I/O and stop owners.
struct Statement {
    control: StatementService,
    cpu: InternalResultCpuOwner,
    root: novarocks_query::test_support::AdmittedQuery,
    io: Arc<MetadataIoAdmission>,
    gate: Arc<MvRefreshPreparationIo>,
    turn: MvRefreshTurnCustody,
    wake: Arc<Wake>,
    stop: novarocks_resource_api::stop::StopSource,
    context: ConnectorRequestContext,
}

impl Statement {
    async fn new() -> Self {
        let mut control = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 8,
                ..AdmissionConfig::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();
        let one = NonZeroUsize::new(1).unwrap();
        let cpu = InternalResultCpuOwner::try_new(
            CoordinatorCpuExecutorConfig::new(one, one),
            &mut control,
        )
        .unwrap();
        control.admission.open();
        let root = control.test_query();
        let scope = root.statement.clone();
        let io = MetadataIoAdmission::for_original_source(&root.statement, Vec::new()).unwrap();
        watchdog(std::future::poll_fn(|cx| {
            if io.poll_progress(&root.statement, cx).unwrap() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;
        let window = io.root_capacity().unwrap().try_window_alias().unwrap();
        let stop = novarocks_resource_api::stop::StopSource::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(io.clone());
        let wake = Arc::new(Wake::default());
        let cancellation = QueryCancellationView::governed(scope.cancellation(), None);
        let gate = Arc::new(
            MvRefreshPreparationIo::new(
                MvRefreshPreparationServices {
                    workers: novarocks_query::statement_workers::testkit::statement_workers(1),
                    view_owners: Default::default(),
                    cpu: cpu.runtime(),
                    scope: scope.clone(),
                    window: window.clone(),
                    cancellation: cancellation.clone(),
                    runtime: tokio::runtime::Handle::current(),
                    wake: wake.clone(),
                },
                io.original_result_scope(&context).unwrap(),
            )
            .with_statement_time(Some(
                novarocks_query::service::statement_clock::test_statement_time(),
            )),
        );
        let turn = MvRefreshTurnCustody::new(
            gate.clone(),
            cpu.runtime(),
            scope,
            window,
            cancellation,
            tokio::runtime::Handle::current(),
            wake.clone(),
        );
        Self {
            control,
            cpu,
            root,
            io,
            gate,
            turn,
            wake,
            stop,
            context,
        }
    }

    async fn run(
        &mut self,
        original: Arc<MvRefreshPreparationOriginal>,
    ) -> Result<MvRefreshPreparationOutput, MvApplicationError> {
        assert!(self.turn.install_preparation(original).is_ok());
        watchdog(std::future::poll_fn(|cx| {
            self.wake.0.register(cx.waker());
            self.turn.poll_ready(cx)
        }))
        .await
        .unwrap();
        assert!(self.turn.local_health_failure().is_none());
        let mut result = None;
        assert!(self.turn.preparation_original().take_result_in(&mut result));
        result.unwrap()
    }

    fn create(
        &self,
        source: &Arc<SourceFixture>,
        name: &str,
        sql: &str,
        if_not_exists: bool,
    ) -> Arc<MvRefreshPreparationOriginal> {
        let ports = source.ports();
        let planning: ConnectorControlPlanningPin = ports
            .connector_control()
            .acquire_current(&novarocks_connector_types::CatalogName::parse("ice").unwrap())
            .unwrap();
        let identity = novarocks_catalog_types::naming::TableIdentity::new("ice", "sales", name);
        let statement = MvCreateStatement {
            if_not_exists,
            replace: false,
            comment: None,
            policy: Default::default(),
            select_sql: sql.into(),
            select_query: crate::domain::refresh::definition::read_stored_mv_query(sql, &identity)
                .unwrap(),
            storage: MvCreateStorage {
                target: crate::domain::refresh::target::IcebergMvTarget {
                    catalog: "ice".into(),
                    namespace: "sales".into(),
                    table: name.into(),
                },
                binding: novarocks_connector_types::LocalConnectorBindingKey {
                    catalog_name: planning.binding().descriptor().catalog_name.clone(),
                    incarnation: planning.binding().incarnation(),
                },
                properties: Arc::from([]),
            },
        };
        MvRefreshPreparationOriginal::for_create(
            MvCreatePreparationInput {
                operation: novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                    *uuid::Uuid::now_v7().as_bytes(),
                ),
                ports,
                planning,
                current_catalog: Some("ice".into()),
                current_database: "sales".into(),
                statement,
                context: self.context.clone(),
            },
            self.gate.clone(),
        )
    }

    fn refresh(&self, source: &Arc<SourceFixture>) -> Arc<MvRefreshPreparationOriginal> {
        let statement = refresh_request(source);
        MvRefreshPreparationOriginal::for_refresh(
            Arc::new(MvRefreshPreparationInput {
                query_memory_budget_bytes: 2 * 1024 * 1024 * 1024,
                optimizer_settings: Default::default(),
                source: source.ports(),
                session_properties: None,
                current_catalog: Some("ice".into()),
                current_database: "sales".into(),
                request: MvRefreshPreparationRequest {
                    statement: statement.sql_refresh_statement(),
                    target: novarocks_sql::planning::mv::SqlMvTarget {
                        catalog: Some("ice".into()),
                        database: "sales".into(),
                        name: source.view_name().into(),
                    },
                    attempt: crate::service::MvKeyedProductService::default()
                        .reserve_refresh_attempt(),
                },
                statement,
                connector_context: self.context.clone(),
                repartition_fields: None,
            }),
            self.gate.clone(),
        )
    }

    fn explain(&self, source: &Arc<SourceFixture>) -> Arc<MvRefreshPreparationOriginal> {
        MvRefreshPreparationOriginal::for_explain(
            MvExplainPreparationInput {
                optimizer_settings: Default::default(),
                query_memory_budget_bytes: 2 * 1024 * 1024 * 1024,
                session_properties: None,
                ports: source.ports(),
                current_catalog: Some("ice".into()),
                current_database: "sales".into(),
                statement: refresh_request(source),
                level: novarocks_sql::compiler::ExplainLevel::Normal,
                context: self.context.clone(),
            },
            self.gate.clone(),
        )
    }

    async fn close(mut self) {
        watchdog(std::future::poll_fn(|cx| self.turn.poll_closed(cx)))
            .await
            .unwrap();
        drop(self.turn);
        drop(self.gate);
        drop(self.context);
        watchdog(std::future::poll_fn(|cx| {
            self.io.poll_actual_quiescent_continuing(cx)
        }))
        .await
        .unwrap();
        drop(self.io);
        self.root.statement.settle();

        drop(self.control);
        self.cpu
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}

fn refresh_request(source: &SourceFixture) -> MvRefreshRequest {
    MvRefreshRequest {
        name_parts: vec![source.view_name().into()],
        mode: MvRefreshRequestMode::IncrementalAllowed,
    }
}

fn definer(owner: &str) -> ViewExecutionMode {
    ViewExecutionMode::Definer {
        owner: owner.into(),
    }
}

fn select(table: &str) -> Call {
    Call::Catalog(
        "ice".into(),
        CatalogAction::SelectFromColumns {
            table: TableName::new("sales", table),
            branch: None,
            columns: ["amount".to_owned()].into(),
        },
    )
}

/// The reads that a policy was asked about, without catalog visibility checks.
fn reads(policy: &TestPolicy) -> Vec<(String, Vec<String>, Call)> {
    policy
        .calls()
        .into_iter()
        .filter(|(_, call)| matches!(call, Call::Catalog(..)))
        .map(|(subject, call)| {
            (
                subject.user().to_string(),
                subject.groups().iter().map(|g| g.to_string()).collect(),
                call,
            )
        })
        .collect()
}

fn connector_kind(error: &MvApplicationError) -> Option<ConnectorErrorKind> {
    error
        .original_failure()?
        .downcast_ref::<ConnectorError>()
        .map(ConnectorError::kind)
}

fn is_not_supported(error: &MvApplicationError) -> bool {
    error
        .original_failure()
        .is_some_and(|cause| cause.failure_fact().reason() == DDL_NOT_SUPPORTED)
}

struct Access {
    policy: Arc<TestPolicy>,
    groups: Arc<RemoteGroups>,
}
impl Access {
    fn new() -> Self {
        let groups = RemoteGroups::default();
        for (user, group) in [("mv_owner", "finance"), ("view_owner", "sales")] {
            groups
                .0
                .groups
                .lock()
                .unwrap()
                .insert(user.into(), Ok(vec![group.into()]));
        }
        Self {
            policy: Default::default(),
            groups: Arc::new(groups),
        }
    }
    fn source(&self, sql: Option<&str>, mode: ViewExecutionMode) -> Arc<SourceFixture> {
        SourceFixture::with_access(sql, mode, self.policy.clone(), self.groups.clone())
    }
    fn resolved(&self) -> Vec<String> {
        self.groups.0.calls.lock().unwrap().clone()
    }
    fn deny(&self, user: &'static str) {
        self.policy.decide(move |subject, call| match call {
            Call::Catalog(..) if subject.user().as_ref() == user => Err(AccessError::Denied(
                "Cannot select from table orders".into(),
            )),
            _ => Ok(()),
        });
    }
}

#[tokio::test(flavor = "current_thread")]
async fn refresh_and_explain_check_the_reads_as_the_caller_with_submitted_groups() {
    assert_refresh_as_caller("mv_owner").await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_blank_target_owner_does_not_change_the_caller() {
    assert_refresh_as_caller(" ").await;
}

async fn assert_refresh_as_caller(owner: &str) {
    for explain in [false, true] {
        let access = Access::new();
        let source = access.source(None, definer(owner));
        let mut statement = Statement::new().await;
        let original = if explain {
            statement.explain(&source)
        } else {
            statement.refresh(&source)
        };
        // The access policy suspends even though no owner lookup is needed.
        let (entered, release) = access.policy.suspend(select("orders"));
        let (result, ()) = tokio::join!(statement.run(original), async {
            entered.await.unwrap();
            tokio::task::yield_now().await;
            release.send(Ok(())).unwrap();
        });
        match (explain, result) {
            (true, Ok(MvRefreshPreparationOutput::Explain(_))) => {}
            // This source cannot write, so a refresh stops when it first asks
            // for its target. That happens only after the caller's reads pass.
            (false, Err(error)) if error.message().contains("no distributed write capability") => {}
            (_, Err(error)) => panic!("allowed reads must prepare (explain={explain}): {error:?}"),
            _ => panic!("the reader returned another statement's output"),
        }
        assert!(access.resolved().is_empty());
        let reads = reads(&access.policy);
        assert!(!reads.is_empty());
        for read in reads {
            assert_eq!(
                read,
                (
                    "test-user".into(),
                    vec!["test-group".into()],
                    select("orders")
                )
            );
        }
        statement.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_denied_caller_fails_the_statement_and_keeps_the_definition_valid() {
    for explain in [false, true] {
        let access = Access::new();
        access.deny("test-user");
        let source = access.source(None, definer("mv_owner"));
        let mut statement = Statement::new().await;
        let original = if explain {
            statement.explain(&source)
        } else {
            statement.refresh(&source)
        };
        let Err(error) = statement.run(original).await else {
            panic!("a denied read cannot prepare or report an invalid definition");
        };
        assert_eq!(
            error.analyze_error().unwrap().kind(),
            AnalyzeErrorKind::PermissionDenied
        );
        assert_eq!(
            error.analyze_error().unwrap().message(),
            "Access Denied: Cannot select from table orders"
        );
        assert_eq!(
            error.analyze_error().unwrap().span(),
            Some(novarocks_sql_parser::SYNTHETIC)
        );
        statement.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_missing_target_owner_is_refused_before_any_lookup() {
    for explain in [false, true] {
        let access = Access::new();
        let source = access.source(None, ViewExecutionMode::Invoker);
        let mut statement = Statement::new().await;
        let original = if explain {
            statement.explain(&source)
        } else {
            statement.refresh(&source)
        };
        let Err(error) = statement.run(original).await else {
            panic!("refresh requires the target owner attribute");
        };
        assert!(is_not_supported(&error), "{error:?}");
        assert!(error.message().contains("does not have an owner"));
        assert!(error.message().contains("SET AUTHORIZATION"));
        assert!(access.resolved().is_empty());
        assert!(reads(&access.policy).is_empty());
        statement.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_unavailable_group_source_is_not_a_stale_definition() {
    for explain in [false, true] {
        let access = Access::new();
        access.groups.0.groups.lock().unwrap().insert(
            "view_owner".into(),
            Err(AccessError::SourceUnavailable(
                "group source is down".into(),
            )),
        );
        let source = access.source(Some(VIEW_QUERY), definer("mv_owner"));
        let mut statement = Statement::new().await;
        let original = if explain {
            statement.explain(&source)
        } else {
            statement.refresh(&source)
        };
        let Err(error) = statement.run(original).await else {
            panic!("the owner's groups are unknown");
        };
        assert_eq!(
            connector_kind(&error),
            Some(ConnectorErrorKind::Unavailable)
        );
        assert!(error.message().contains("group source is down"));
        assert!(reads(&access.policy).is_empty());
        statement.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_ends_a_pending_owner_lookup() {
    let access = Access::new();
    let (started, entered) = tokio::sync::oneshot::channel();
    *access.groups.0.pending.lock().unwrap() = Some(started);
    let source = access.source(Some(VIEW_QUERY), definer("mv_owner"));
    let mut statement = Statement::new().await;
    let original = statement.refresh(&source);
    let stop = statement.stop.clone();
    let (result, ()) = tokio::join!(statement.run(original), async {
        entered.await.unwrap();
        stop.request_stop();
    });
    let Err(error) = result else {
        panic!("a cancelled lookup has no owner");
    };
    assert!(
        error.compile_control_error().is_some()
            || connector_kind(&error) == Some(ConnectorErrorKind::Cancelled),
        "{error:?}"
    );
    assert!(reads(&access.policy).is_empty());
    statement.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn create_checks_the_caller_and_records_it_as_the_owner() {
    let access = Access::new();
    let source = access.source(None, definer("mv_owner"));
    let mut statement = Statement::new().await;
    let original = statement.create(&source, "created_mv", VIEW_QUERY, false);
    let (entered, release) = access.policy.suspend(select("orders_view"));
    let (result, ()) = tokio::join!(statement.run(original), async {
        entered.await.unwrap();
        tokio::task::yield_now().await;
        release.send(Ok(())).unwrap();
    });
    let public = match result {
        Ok(MvRefreshPreparationOutput::Create(PreparedNamedCreate::Apply { public, .. })) => public,
        Err(error) => panic!("allowed CREATE must prepare: {error:?}"),
        Ok(_) => panic!("CREATE returned another output"),
    };
    let ports = source.ports();
    let planning = ports
        .connector_control()
        .acquire_current(&novarocks_connector_types::CatalogName::parse("ice").unwrap())
        .unwrap();
    let request = public.request(
        &planning,
        novarocks_connector_types::ConnectorMutationOperationId::from_bytes([1; 16]),
        statement.context.clone(),
    );
    use novarocks_connector_api::connector::{
        ConnectorCatalogMutationOperation, ConnectorMaterializedViewMutation,
    };
    let ConnectorCatalogMutationOperation::MaterializedView(
        ConnectorMaterializedViewMutation::Create { owner, .. },
    ) = &request.operation
    else {
        panic!("CREATE publishes one new materialized view");
    };
    assert_eq!(owner.as_ref(), "test-user");
    // The nested view keeps its own definer, whose groups come from the source.
    assert_eq!(access.resolved(), ["view_owner"]);
    let reads = reads(&access.policy);
    assert_eq!(reads.len(), 2, "{reads:?}");
    assert!(reads.contains(&(
        "test-user".into(),
        vec!["test-group".into()],
        select("orders_view")
    )));
    assert!(reads.contains(&(
        "view_owner".into(),
        vec!["sales".into()],
        Call::Catalog(
            "ice".into(),
            CatalogAction::CreateViewWithSelectFromColumns {
                table: TableName::new("sales", "orders"),
                branch: None,
                columns: ["amount".to_owned()].into(),
            }
        )
    )));
    drop(request);
    drop(public);
    drop(planning);
    drop(ports);
    statement.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_denied_create_stops_before_the_public_definition() {
    let access = Access::new();
    access.deny("test-user");
    let source = access.source(None, definer("mv_owner"));
    let mut statement = Statement::new().await;
    let original = statement.create(&source, "created_mv", QUERY, false);
    let Err(error) = statement.run(original).await else {
        panic!("the caller cannot read the base table");
    };
    let denial = error.analyze_error().unwrap();
    assert_eq!(denial.kind(), AnalyzeErrorKind::PermissionDenied);
    assert_eq!(
        denial.message(),
        "Access Denied: Cannot select from table orders"
    );
    assert_eq!(source.definition_previews(), 0);
    statement.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn if_not_exists_on_an_existing_view_does_not_analyze_the_query() {
    let access = Access::new();
    access.deny("test-user");
    let source = access.source(None, definer("mv_owner"));
    let mut statement = Statement::new().await;
    let original = statement.create(&source, source.view_name(), QUERY, true);
    assert!(matches!(
        statement.run(original).await,
        Ok(MvRefreshPreparationOutput::Create(
            PreparedNamedCreate::AlreadyExists
        ))
    ));
    assert!(reads(&access.policy).is_empty());
    statement.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn refresh_resolves_the_definer_of_a_referenced_view_through_the_gate() {
    let access = Access::new();
    let source = access.source(Some(VIEW_QUERY), definer("mv_owner"));
    let mut statement = Statement::new().await;
    let original = statement.refresh(&source);
    // This stored binding predates the view reference, so the refresh itself
    // is refused later. The owner lookup of the nested view still suspends.
    assert!(statement.run(original).await.is_err());
    assert_eq!(access.resolved(), ["view_owner"]);
    statement.close().await;
}

/// Delay both calls to ensure that policy access follows the same I/O gate
/// as view owners. The environment user cannot read the predicate column.
struct FilterPolicy(&'static str);

#[async_trait]
impl ConnectorAccessControl for FilterPolicy {
    async fn get_row_filters(
        &self,
        subject: &AccessSubject,
        _: &str,
        table: &TableName,
    ) -> AccessResult<Vec<PolicyExpression>> {
        tokio::task::yield_now().await;
        if table.table != "orders" || subject.user().as_ref() != "test-user" {
            return Ok(vec![]);
        }
        Ok(vec![PolicyExpression {
            sql: self.0.into(),
            environment_user: Some("policy_reader".into()),
        }])
    }
    async fn check_catalog(
        &self,
        subject: &AccessSubject,
        _: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        if subject.user().as_ref() == "policy_reader"
            && matches!(action, CatalogAction::SelectFromColumns { .. })
        {
            return Err(AccessError::Denied("Cannot read policy input".into()));
        }
        Ok(())
    }
    async fn filter_schemas(
        &self,
        _: &AccessSubject,
        _: &str,
        names: Names,
    ) -> AccessResult<Names> {
        Ok(names)
    }
    async fn filter_tables(
        &self,
        _: &AccessSubject,
        _: &str,
        names: Tables,
    ) -> AccessResult<Tables> {
        Ok(names)
    }
    async fn filter_columns(
        &self,
        _: &AccessSubject,
        _: &str,
        names: Columns,
    ) -> AccessResult<Columns> {
        Ok(names)
    }
}
#[async_trait]
impl SystemAccessControl for FilterPolicy {
    async fn check_system(&self, _: &AccessSubject, _: &SystemAction) -> AccessResult {
        Ok(())
    }
    async fn filter_catalogs(&self, _: &AccessSubject, names: Names) -> AccessResult<Names> {
        Ok(names)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        names: Names,
    ) -> AccessResult<Names> {
        Ok(names)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn refresh_and_explain_check_policy_inputs_before_freshness_and_keep_policy_errors() {
    for (filter, expected) in [
        ("amount IS NOT NULL", AnalyzeErrorKind::PermissionDenied),
        (
            "missing_column IS NOT NULL",
            AnalyzeErrorKind::UnknownColumn,
        ),
    ] {
        for explain in [false, true] {
            let groups = Arc::new(RemoteGroups::default());
            let source = SourceFixture::with_access(
                None,
                definer("mv_owner"),
                Arc::new(FilterPolicy(filter)),
                groups.clone(),
            );
            let mut statement = Statement::new().await;
            let original = if explain {
                statement.explain(&source)
            } else {
                statement.refresh(&source)
            };
            let Err(error) = statement.run(original).await else {
                panic!("policy must fail before freshness")
            };
            assert_eq!(error.analyze_error().unwrap().kind(), expected);
            assert_eq!(*groups.0.calls.lock().unwrap(), ["policy_reader"]);
            statement.close().await;
        }
    }
}

#[test]
fn matched_masks_protect_only_the_enclosing_definition_paths() {
    use novarocks_sql::compiler::{SqlMvAccessOccurrence, SqlMvReadPurpose};
    let site = |parent_view| SqlMvAccessOccurrence {
        catalog_subject: Default::default(),
        definition_subject: Default::default(),
        parent_view,
        definition_view: None,
        purpose: SqlMvReadPurpose::Definition,
        source: None,
        matched_masks: Names::new(),
        row_filter: false,
        column_mask: false,
    };
    // The two branches visit the same inner view under different subjects.
    let mut paths = [
        site(None),
        site(Some(0)),
        site(Some(1)),
        site(None),
        site(Some(3)),
        site(Some(4)),
    ];
    paths[2].matched_masks.insert("cost".into());
    assert_eq!(super::policy_protected_views(&paths), [0, 1].into());
    paths[2].matched_masks.clear();
    assert!(super::policy_protected_views(&paths).is_empty());
    // A policy on the inner view output protects the outer view only.
    paths[4].column_mask = true;
    assert_eq!(super::policy_protected_views(&paths), [3].into());
    paths[2].row_filter = true;
    assert_eq!(super::policy_protected_views(&paths), [0, 1, 3].into());
}
