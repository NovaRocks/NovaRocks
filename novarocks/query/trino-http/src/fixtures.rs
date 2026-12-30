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

//! Component tests retain the real Query Application statement and workload window.
use crate::{
    entry::{Phase, QueryEntry, QueryResultsResponse},
    registry::TrinoQueryRegistry,
    request::ParsedStatementRequest,
};
use axum::http::{HeaderMap, HeaderValue};
use novarocks_execution_types::SafeDetail;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_query::cancellation::deadlines::{StatementContext, StatementService};
use novarocks_query::{
    api::{StatementExternalEffectDisposition, build_string_query_result},
    cancellation::{QueryCancellationReason, QueryCancellationView},
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    protocol_delivery::{
        GovernedCompletionStatementResult, GovernedErrorStatementResult,
        GovernedImmediateStatementResult, QuerySessionOutput,
    },
    query_control::{
        ClientQueryColumns, ClientQueryHistoryConfig, ClientQueryObservation, ClientQueryTime,
        QueryApplicationControl,
    },
    session::{
        QuerySession, QuerySessionFactory, QuerySessionStatement, SessionProtocolTerminal,
        StatementSessionRequest,
    },
    session_control::{QueryControlService, QuerySessionLease, SessionIdentity, SessionToken},
    session_effects::{AuthorizationChange, SessionEffects},
    session_error::{QueryServiceError, QueryServiceErrorKind},
    session_value::StatementSessionError,
    sql::session::{
        SessionSqlState,
        registry::{
            CatalogPropertyIdentity, CatalogPropertyMetadata,
            EmptyCatalogPropertyDeclarationFactory, SessionCatalogPropertyAdmission,
            SessionCatalogPropertyPort, SessionPropertyRegistry,
        },
    },
    statement_kind::StatementKind,
};
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::{QueryResults, ResultWindowClass};
use serde_json::Value;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone)]
pub(crate) struct Captured {
    pub(crate) scope: StatementContext,
    pub(crate) cancellation: QueryCancellationView,
    pub(crate) session: SessionToken,
    pub(crate) statement: novarocks_query::session_control::StatementToken,
    pub(crate) input_catalog: Option<String>,
    pub(crate) input_schema: String,
    pub(crate) session_authorization: bool,
    pub(crate) selected_error: Option<QueryServiceError>,
}
#[derive(Clone, Copy)]
pub(crate) enum OutputMode {
    Rows,
    LogicalExplain(fn() -> String),
    Backpressure,
    Streaming,
    OptimizeRows,
    InternalRows,
    CallRows,
    CallEmpty,
    Completion,
    DropCatalog,
    Counted(u64),
    NoCount,
    InvalidHeaders,
    Failure(QueryFailureReason),
    LocalMemoryLimit(novarocks_execution_types::TaskIdentity, bool),
    FailureWithEffect(QueryFailureReason, StatementExternalEffectDisposition),
}

// An explicit test catalog admission owns its immutable instance declaration.
// There is no Connector materialization or production empty/default fallback.
pub(crate) struct FixtureCatalogs {
    pub(crate) ready: Arc<CatalogPropertyMetadata>,
    pub(crate) unavailable: QueryServiceError,
    pub(crate) requested: Mutex<Vec<String>>,
}
impl FixtureCatalogs {
    fn new(registry: &SessionPropertyRegistry) -> Self {
        use novarocks_connector_types::{
            CatalogName, ConnectorName, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
        };
        let catalog_name = CatalogName::parse("input_lake").unwrap();
        let identity = CatalogPropertyIdentity {
            source_entry_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId::from_bytes(
                [1; 16],
            ),
            binding_key: LocalConnectorBindingKey {
                catalog_name: catalog_name.clone(),
                incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
            },
            catalog_name,
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            generation: 7,
        };
        let ready = registry
            .bind_catalog(
                "input_lake",
                identity,
                &[("iceberg.catalog.type".into(), "rest".into())],
            )
            .unwrap();
        Self {
            ready: Arc::new(ready),
            unavailable: QueryServiceError::new(
                QueryServiceErrorKind::Unavailable,
                "Original test catalog admission unavailable",
            ),
            requested: Mutex::new(Vec::new()),
        }
    }
}
impl SessionCatalogPropertyPort for FixtureCatalogs {
    fn session_property_catalog(
        &self,
        catalog: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
        self.requested.lock().unwrap().push(catalog.to_owned());
        Ok(match catalog {
            "input_lake" => SessionCatalogPropertyAdmission::Ready(Arc::clone(&self.ready)),
            "unavailable_lake" => {
                SessionCatalogPropertyAdmission::Unavailable(self.unavailable.clone())
            }
            "trc_nocatalog" => SessionCatalogPropertyAdmission::Absent,
            _ => panic!("unexpected catalog request outside the explicit test fixture"),
        })
    }
}

pub(crate) struct FixtureState {
    property_registry: SessionPropertyRegistry,
    pub(crate) catalogs: FixtureCatalogs,
    pub(crate) host: StatementService,
    pub(crate) capacity: QueryResults,
    pub(crate) control: QueryControlService,
    pub(crate) captured: Mutex<Vec<Captured>>,
    pub(crate) authorization_change: Mutex<Option<AuthorizationChange>>,
    pub(crate) before_install: Mutex<Option<novarocks_query::api::QueryExecutionError>>,
    pub(crate) stream: Mutex<
        Option<tokio::sync::oneshot::Sender<novarocks_query::test_support::GovernedStreamProducer>>,
    >,
    pub(crate) observation_window:
        Mutex<Option<tokio::sync::oneshot::Sender<novarocks_query_results::ResultWindowAlias>>>,
    pub(crate) opened: AtomicUsize,
    pub(crate) completed: AtomicUsize,
    pub(crate) terminal_drops: AtomicUsize,
    execution_started: Notify,
    /// The statement is admitted and has not started its work.
    pub(crate) preparing: AtomicBool,
    pub(crate) release: Notify,
    pub(crate) held: AtomicBool,
    mode: OutputMode,
    hold_after_cancel: bool,
    deadline_ms: Option<u64>,
}
pub(crate) struct Fixture {
    pub(crate) state: Arc<FixtureState>,
    pub(crate) registry: Arc<TrinoQueryRegistry>,
    pub(crate) idle_timeout: Duration,
}
impl Fixture {
    pub(crate) fn service_inputs() -> (Self, Arc<dyn QuerySessionFactory>, QueryControlService) {
        let fixture = Self::new(true, false, Duration::from_secs(60));
        let factory = Arc::new(Factory(fixture.state.clone()));
        let control = fixture.state.control.clone();
        (fixture, factory, control)
    }

    pub(crate) fn new(held: bool, completion: bool, timeout: Duration) -> Self {
        Self::configured(
            held,
            false,
            if completion {
                OutputMode::Completion
            } else {
                OutputMode::Rows
            },
            timeout,
            None,
        )
    }
    pub(crate) fn configured(
        held: bool,
        hold_after_cancel: bool,
        mode: OutputMode,
        timeout: Duration,
        deadline_ms: Option<u64>,
    ) -> Self {
        Self::configured_with_history(
            held,
            hold_after_cancel,
            mode,
            timeout,
            deadline_ms,
            ClientQueryHistoryConfig::default(),
            2, // The target and the SQL cancellation requester both need permits.
        )
    }

    pub(crate) fn configured_with_history(
        held: bool,
        hold_after_cancel: bool,
        mode: OutputMode,
        timeout: Duration,
        deadline_ms: Option<u64>,
        history: ClientQueryHistoryConfig,
        query_concurrency_limit: usize,
    ) -> Self {
        let host = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit,
                ..AdmissionConfig::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();
        let capacity = host.results.clone();
        host.admission.open();
        let control = QueryControlService::new(Arc::new(
            QueryApplicationControl::with_client_query_history(
                novarocks_cluster_types::testkit::coordinator_process_id(),
                history,
            ),
        ));
        let property_registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
            EmptyCatalogPropertyDeclarationFactory::new(
                novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            ),
        )])
        .unwrap();
        let catalogs = FixtureCatalogs::new(&property_registry);
        let state = Arc::new(FixtureState {
            property_registry,
            catalogs,
            host,
            capacity,
            control: control.clone(),
            captured: Mutex::new(Vec::new()),
            authorization_change: Mutex::new(None),
            before_install: Mutex::new(None),
            stream: Mutex::new(None),
            observation_window: Mutex::new(None),
            opened: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            terminal_drops: AtomicUsize::new(0),
            execution_started: Notify::new(),
            preparing: AtomicBool::new(false),
            release: Notify::new(),
            held: AtomicBool::new(held),
            mode,
            hold_after_cancel,
            deadline_ms,
        });
        let sessions: Arc<dyn QuerySessionFactory> = Arc::new(Factory(Arc::clone(&state)));
        let registry = TrinoQueryRegistry::new(
            tokio::runtime::Handle::current(),
            sessions,
            control,
            timeout,
            crate::QueryInfoPage::Details,
        );
        Self {
            state,
            registry,
            idle_timeout: timeout,
        }
    }
    pub(crate) fn standard() -> Self {
        Self::new(false, false, Duration::from_secs(60))
    }
    pub(crate) fn register(&self) -> (Arc<QueryEntry>, Value) {
        self.register_with_properties(None)
    }
    pub(crate) fn register_with_properties(
        &self,
        properties: Option<&str>,
    ) -> (Arc<QueryEntry>, Value) {
        self.register_sql("SELECT fixture".into(), properties)
    }

    pub(crate) fn register_sql(
        &self,
        sql: String,
        properties: Option<&str>,
    ) -> (Arc<QueryEntry>, Value) {
        self.register_at("http://localhost:8080", sql, properties)
    }
    pub(crate) fn register_at(
        &self,
        base: &str,
        sql: String,
        properties: Option<&str>,
    ) -> (Arc<QueryEntry>, Value) {
        let mut headers = HeaderMap::new();
        headers.insert("x-trino-user", HeaderValue::from_static("root"));
        headers.insert("x-trino-catalog", HeaderValue::from_static("input_lake"));
        headers.insert("x-trino-schema", HeaderValue::from_static("input_schema"));
        if let Some(properties) = properties {
            headers.insert(
                "x-trino-session",
                HeaderValue::from_str(properties).unwrap(),
            );
        }
        let request = ParsedStatementRequest::parse(&headers, sql, "root").unwrap();
        let first = self.registry.register(request, base.into());
        let json = json(&first);
        let (id, slug, _) = locator(json["nextUri"].as_str().unwrap());
        let entry = self.registry.lookup(&id, &slug, 0).unwrap();
        (entry, json)
    }
    pub(crate) fn observe(&self, query: &str, query_text: bool) -> Option<ClientQueryObservation> {
        futures::FutureExt::now_or_never(self.state.control.visible_client_queries(
            &access("root"),
            Some(&std::collections::BTreeSet::from([query.to_owned()])),
            None,
            1,
            ClientQueryColumns {
                query: query_text,
                ..Default::default()
            },
            ClientQueryTime::now(),
        ))
        .unwrap()
        .unwrap()
        .0
        .pop()
    }
    pub(crate) fn management_requester(
        &self,
    ) -> (
        QuerySessionLease,
        novarocks_query::session_control::GovernedQueryStatementOwner,
    ) {
        let lease = self
            .state
            .control
            .register_session(SessionIdentity::client_statement(
                self.state.control.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let owner = futures::FutureExt::now_or_never(
            self.state.control.begin_queued_governed_query_statement(
                lease.token(),
                &self.state.host,
                None,
                None,
                None,
            ),
        )
        .expect("available statement slot")
        .unwrap();
        (lease, owner)
    }
    pub(crate) fn captured(&self) -> Captured {
        self.state.captured.lock().unwrap().last().unwrap().clone()
    }
    pub(crate) async fn started(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = self.state.execution_started.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !self.state.captured.lock().unwrap().is_empty() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("original statement must start");
    }
    pub(crate) async fn outcome(&self, entry: &Arc<QueryEntry>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = entry.progress.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if matches!(
                    entry.state.lock().await.phase,
                    Phase::Finishing { .. } | Phase::Settled { .. }
                ) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("driver must publish original outcome");
    }
    pub(crate) fn assert_decided(&self) {
        let snapshot = self.state.host.admission.snapshot();
        assert_eq!(snapshot.admitted_queries, 0);
        assert_eq!(self.state.completed.load(Ordering::Acquire), 1);
        assert_eq!(self.state.terminal_drops.load(Ordering::Acquire), 1);
        assert_eq!(self.protocol_metrics(), (0, 1));
    }
    pub(crate) fn assert_live_original(&self) {
        self.assert_retained_original();
        assert!(self.captured().scope.check().is_ok());
    }
    pub(crate) fn assert_retained_original(&self) {
        let snapshot = self.state.host.admission.snapshot();
        let internal = matches!(
            self.state.mode,
            OutputMode::InternalRows | OutputMode::Counted(_) | OutputMode::NoCount
        );
        assert_eq!(snapshot.admitted_queries, 1);
        assert_eq!(
            self.state.capacity.snapshot().held_positions,
            if internal { [0; 4] } else { [0, 1, 0, 0] }
        );
        assert_eq!(self.state.completed.load(Ordering::Acquire), 0);
        assert_eq!(self.state.terminal_drops.load(Ordering::Acquire), 0);
    }
    pub(crate) async fn wait_for_terminal_drop(&self) {
        while self.state.terminal_drops.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    }
    pub(crate) async fn assert_released(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            self.wait_for_terminal_drop().await;
            while self.state.capacity.snapshot().held_positions != [0; 4] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("original owner and window must actually exit");
        let snapshot = self.state.host.admission.snapshot();
        assert_eq!(snapshot.admitted_queries, 0);
        assert_eq!(self.state.completed.load(Ordering::Acquire), 1);
        assert_eq!(self.state.terminal_drops.load(Ordering::Acquire), 1);
        assert!(!self.captured().scope.place().is_granted());
    }
    pub(crate) fn release_execute(&self) {
        self.state.held.store(false, Ordering::Release);
        self.state.release.notify_waiters();
    }
    pub(crate) fn settlement_count(&self, outcome: &str) -> u64 {
        let registry = prometheus::Registry::new();
        self.registry.observation.register(&registry).unwrap();
        registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "novarocks_trino_query_settlements_total")
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "outcome" && label.get_value() == outcome)
            })
            .map(|metric| metric.get_counter().get_value() as u64)
            .sum()
    }
    pub(crate) fn protocol_metrics(&self) -> (i64, u64) {
        let registry = prometheus::Registry::new();
        self.registry.observation.register(&registry).unwrap();
        let mut active = 0;
        let mut settled = 0;
        for family in registry.gather() {
            for metric in family.get_metric() {
                match family.get_name() {
                    "novarocks_trino_queries_active" => {
                        active += metric.get_gauge().get_value() as i64
                    }
                    "novarocks_trino_query_settlements_total" => {
                        settled += metric.get_counter().get_value() as u64
                    }
                    _ => {}
                }
            }
        }
        (active, settled)
    }
}
pub(crate) struct Factory(pub(crate) Arc<FixtureState>);
impl QuerySessionFactory for Factory {
    fn check_client_registration(&self) -> Result<(), QueryServiceError> {
        Ok(())
    }

    fn open_statement_session(
        &self,
        request: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        let admission = request.admission();
        let access = request.access();
        let execution_authorization = request.execution_authorization();
        let session_authorization = request.supports_session_authorization();
        let (id, principal, value, claim) = request.into_parts_with_client_query_claim();
        let input = SessionSqlState::from_session_value(
            value,
            &self.0.property_registry,
            &self.0.catalogs,
        )?;
        let identity = SessionIdentity::client_statement(id, principal);
        let lease = match claim {
            Some(claim) => self.0.control.register_claimed_session(identity, claim),
            None => self.0.control.register_session(identity),
        }
        .map_err(|error| {
            QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                format!("register original statement session: {error:?}"),
            )
        })?;
        let token = lease.token();
        self.0.opened.fetch_add(1, Ordering::AcqRel);
        Ok(Arc::new(Session {
            session_authorization,
            access,
            execution_authorization,
            state: Arc::clone(&self.0),
            lease: Mutex::new(Some(lease)),
            token,
            input,
            admission,
        }))
    }
    fn cancel_all(&self, reason: QueryCancellationReason) {
        self.0.control.cancel_all(reason);
    }
}
struct Session {
    session_authorization: bool,
    access: novarocks_access_control::StatementAccess,
    execution_authorization: novarocks_query::session::StatementExecutionAuthorization,
    state: Arc<FixtureState>,
    lease: Mutex<Option<QuerySessionLease>>,
    token: SessionToken,
    input: SessionSqlState,
    admission: novarocks_query::session::StatementAdmissionPublisher,
}
#[async_trait::async_trait]
impl QuerySession for Session {
    async fn execute_statement(
        &self,
        sql: &str,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        use novarocks_query::session::{StatementAdmission, StatementOutputShape};
        self.execution_authorization
            .check(&self.access, self.input.property_inputs())
            .await?;
        let (kind, shape) = match self.state.mode {
            OutputMode::Completion if sql == "PREPARE p FROM SELECT 17" => {
                (StatementKind::Prepare, StatementOutputShape::Empty)
            }
            OutputMode::Completion if sql == "DEALLOCATE PREPARE p" => (
                StatementKind::DeallocatePrepare,
                StatementOutputShape::Empty,
            ),
            OutputMode::Completion | OutputMode::InvalidHeaders => {
                (StatementKind::Use, StatementOutputShape::Empty)
            }
            OutputMode::DropCatalog => (StatementKind::DropCatalog, StatementOutputShape::Empty),
            OutputMode::Counted(_)
            | OutputMode::NoCount
            | OutputMode::Failure(_)
            | OutputMode::LocalMemoryLimit(..)
            | OutputMode::FailureWithEffect(_, _) => {
                (StatementKind::Insert, StatementOutputShape::Rows)
            }
            OutputMode::OptimizeRows => (StatementKind::Optimize, StatementOutputShape::ResultSet),
            OutputMode::LogicalExplain(_) => {
                (StatementKind::Explain, StatementOutputShape::ResultSet)
            }
            OutputMode::Rows
            | OutputMode::Streaming
            | OutputMode::Backpressure
            | OutputMode::InternalRows => (StatementKind::Query, StatementOutputShape::ResultSet),
            OutputMode::CallRows | OutputMode::CallEmpty => {
                (StatementKind::Call, StatementOutputShape::UndeterminedCall)
            }
        };
        self.admission.publish(StatementAdmission { kind, shape });
        let deadline = self
            .state
            .deadline_ms
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        let class = if matches!(self.state.mode, OutputMode::Streaming) {
            ResultWindowClass::Client
        } else if matches!(
            self.state.mode,
            OutputMode::InternalRows | OutputMode::Counted(_) | OutputMode::NoCount
        ) {
            ResultWindowClass::Internal
        } else {
            ResultWindowClass::Local
        };
        let statement = self
            .state
            .control
            .begin_queued_governed_query_statement_with_result(
                self.token,
                &self.state.host,
                deadline,
                self.state.deadline_ms,
                None,
                class,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        // This session stands for a command that does its work right away.
        if !self.state.preparing.load(Ordering::Acquire) {
            statement.observe_execution();
        }
        let cancellation = QueryCancellationView::governed(
            statement.cancellation().clone(),
            self.state.deadline_ms,
        );
        if let Some(capture) = self.state.observation_window.lock().unwrap().take() {
            let window = statement
                .result_window_alias()
                .expect("observed fixture owns its result window");
            assert!(capture.send(window).is_ok());
        }
        // The executor selects this typed domain failure before a late protocol
        // command. A held return models the original action still exiting.
        let selected_error = match self.state.mode {
            OutputMode::Failure(reason) => Some(originating_error(reason)),
            OutputMode::LocalMemoryLimit(task, raised) => {
                Some(local_memory_limit_error(task, raised))
            }
            OutputMode::FailureWithEffect(reason, effect) => {
                Some(originating_error(reason).attach_external_effect_disposition(effect))
            }
            OutputMode::Rows
            | OutputMode::LogicalExplain(_)
            | OutputMode::Backpressure
            | OutputMode::Streaming
            | OutputMode::OptimizeRows
            | OutputMode::InternalRows
            | OutputMode::CallRows
            | OutputMode::CallEmpty
            | OutputMode::Completion
            | OutputMode::DropCatalog
            | OutputMode::Counted(_)
            | OutputMode::NoCount
            | OutputMode::InvalidHeaders => None,
        };
        self.state.captured.lock().unwrap().push(Captured {
            scope: statement.scope().clone(),
            cancellation: cancellation.clone(),
            session: self.token,
            statement: statement.token(),
            input_catalog: self.input.current_catalog().map(str::to_owned),
            input_schema: self.input.current_database().to_owned(),
            session_authorization: self.session_authorization,
            selected_error: selected_error.clone(),
        });
        self.state.execution_started.notify_waiters();
        while self.state.held.load(Ordering::Acquire)
            && (self.state.hold_after_cancel || cancellation.reason().is_none())
        {
            let release = self.state.release.notified();
            if !self.state.held.load(Ordering::Acquire) {
                break;
            }
            if self.state.hold_after_cancel {
                release.await;
            } else {
                tokio::select! { _ = release => {}, _ = cancellation.cancelled() => {} }
            }
        }
        let (output, kind) = if matches!(self.state.mode, OutputMode::Streaming) {
            use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
            let (producer, result) = novarocks_query::test_support::GovernedStreamProducer::open(
                statement,
                QueryExecutionId::new(QueryId::new(17, 31), AttemptId::new(1).unwrap()).unwrap(),
                *self.input.presentation().unwrap(),
            )
            .await;
            let early = self.state.before_install.lock().unwrap().take();
            if let Some(error) = early {
                producer.fail(error).await;
            }
            let sender = self.state.stream.lock().unwrap().take().unwrap();
            assert!(sender.send(producer).is_ok());
            (
                QuerySessionOutput::StreamingQuery(Box::new(result)),
                StatementKind::Query,
            )
        } else if let Some(error) = selected_error {
            (
                QuerySessionOutput::GovernedError(GovernedErrorStatementResult::new(
                    error, statement,
                )),
                StatementKind::Insert,
            )
        } else if matches!(
            self.state.mode,
            OutputMode::Counted(_) | OutputMode::NoCount | OutputMode::DropCatalog
        ) && cancellation.reason().is_none()
        {
            use novarocks_query::session_control::{
                StatementActionReady, StatementActionValue, StatementCommandCompletion,
            };
            let completion = match self.state.mode {
                OutputMode::Counted(n) => StatementCommandCompletion::new(n),
                OutputMode::NoCount => StatementCommandCompletion::no_count(),
                OutputMode::DropCatalog => StatementCommandCompletion::empty(),
                _ => unreachable!(),
            };
            let mut ready = Some(StatementActionReady::new(
                Ok(StatementActionValue::Ok(completion)),
                statement,
            ));
            ready.as_mut().unwrap().prepare_completion(
                shape,
                *self
                    .input
                    .presentation()
                    .expect("original Trino statement input"),
            );
            let mut output = None;
            StatementActionReady::transfer_protocol_in(&mut ready, &mut output).unwrap();
            (output.unwrap(), kind)
        } else if matches!(
            self.state.mode,
            OutputMode::Completion | OutputMode::InvalidHeaders | OutputMode::CallEmpty
        ) || cancellation.reason().is_some()
        {
            let mut effects = match (kind, self.state.mode) {
                (StatementKind::Prepare, _) => {
                    SessionEffects::prepare("p".into(), Arc::from("SELECT 17"))
                }
                (StatementKind::DeallocatePrepare, _) => {
                    SessionEffects::deallocate_prepare("p".into())
                }
                (_, OutputMode::Completion | OutputMode::InvalidHeaders) => {
                    SessionEffects::set_catalog_schema(
                        Some("resolved_lake".into()),
                        if matches!(self.state.mode, OutputMode::InvalidHeaders) {
                            "invalid\nschema".into()
                        } else {
                            "resolved_schema".into()
                        },
                    )
                }
                _ => SessionEffects::default(),
            };
            if let Some(change) = self.state.authorization_change.lock().unwrap().take() {
                effects.append(SessionEffects::authorization(change));
            }
            (
                QuerySessionOutput::GovernedCompletion(
                    GovernedCompletionStatementResult::with_session_effects(statement, effects),
                ),
                kind,
            )
        } else if let OutputMode::LogicalExplain(document) = self.state.mode {
            let result = novarocks_query::api::LocalResultProducer::try_new_with_error(
                statement.scope(),
                statement.result_window_alias().unwrap(),
                *self.input.presentation().unwrap(),
            )
            .unwrap()
            .plan_cell(document())
            .unwrap()
            .with_logical_deprecation();
            let result =
                GovernedImmediateStatementResult::from_owned_local(result, statement, None)
                    .unwrap_or_else(|(error, _)| panic!("{error}"));
            (QuerySessionOutput::GovernedQuery(result), kind)
        } else {
            let first = if matches!(self.state.mode, OutputMode::Backpressure) {
                "x".repeat(crate::paging::PAGE_TARGET)
            } else {
                "row-one".into()
            };
            let result = build_string_query_result("value", vec![first, "row-two".into()]).unwrap();
            let result = GovernedImmediateStatementResult::try_new(
                result,
                statement,
                *self
                    .input
                    .presentation()
                    .expect("original Trino statement input"),
            )
            .unwrap_or_else(|(error, _)| panic!("{error}"));
            (
                QuerySessionOutput::GovernedQuery(result),
                if matches!(self.state.mode, OutputMode::CallRows) {
                    StatementKind::Call
                } else if matches!(self.state.mode, OutputMode::OptimizeRows) {
                    StatementKind::Optimize
                } else {
                    StatementKind::Query
                },
            )
        };
        Ok(QuerySessionStatement::new(
            output,
            Box::new(Terminal(Arc::clone(&self.state))),
            kind,
        ))
    }
    fn cancel_current(&self, reason: QueryCancellationReason) {
        self.execution_authorization.stop();
        self.state
            .control
            .cancel_session_statement(self.token, reason);
    }
    fn close(&self) {
        self.lease.lock().unwrap().take();
    }
}
pub(crate) fn originating_error(reason: QueryFailureReason) -> QueryServiceError {
    let error = QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating("original selected write outcome"),
        ExecutionFailureSite::Coordinator,
    ));
    if reason == QueryFailureReason::CommitUnknown {
        error.attach_external_effect_disposition(StatementExternalEffectDisposition::CommitUnknown)
    } else {
        error
    }
}

struct Terminal(Arc<FixtureState>);
impl SessionProtocolTerminal for Terminal {
    fn complete(self: Box<Self>) {
        self.0.completed.fetch_add(1, Ordering::AcqRel);
    }
}
impl Drop for Terminal {
    fn drop(&mut self) {
        self.0.terminal_drops.fetch_add(1, Ordering::AcqRel);
    }
}
pub(crate) fn bytes(page: &QueryResultsResponse) -> Vec<u8> {
    page.chunks
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect()
}
pub(crate) fn json(page: &QueryResultsResponse) -> Value {
    serde_json::from_slice(&bytes(page)).unwrap()
}
fn locator(uri: &str) -> (String, String, u64) {
    let mut components = uri.rsplit('/');
    let token = components.next().unwrap().parse().unwrap();
    let slug = components.next().unwrap().to_owned();
    let id = components.next().unwrap().to_owned();
    (id, slug, token)
}
pub(crate) fn next(page: &QueryResultsResponse) -> u64 {
    locator(json(page)["nextUri"].as_str().unwrap()).2
}
pub(crate) async fn get(
    registry: &Arc<TrinoQueryRegistry>,
    entry: &Arc<QueryEntry>,
    token: u64,
) -> Arc<QueryResultsResponse> {
    let page = tokio::time::timeout(Duration::from_secs(5), registry.get(entry, token))
        .await
        .expect("bounded registry request")
        .unwrap();
    let settled = matches!(entry.state.lock().await.phase, Phase::Settled { .. });
    if settled {
        let production = entry.production.lock().unwrap();
        assert!(entry.request.lock().unwrap().is_none());
        assert!(production.pipeline.is_none());
        assert!(production.columns.is_none());
        assert!(production.outcome.is_none());
        assert!(!production.retained);
    }
    page
}

pub(crate) fn local_memory_limit_error(
    task: novarocks_execution_types::TaskIdentity,
    raised: bool,
) -> QueryServiceError {
    use novarocks_execution_types::{
        TaskFailurePhase,
        failure::{
            FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
            memory_reason,
        },
        local_memory::{LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers},
    };
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};

    let failure = FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Query),
        dimension: ResourceDimension::Bytes,
        requested: Some(if raised { 1152 } else { 512 }),
        required_growth: raised.then_some(896),
        limit: Some(1_024),
        live: None,
        committed: (!raised).then_some(1_536),
    });
    let consumers = LocalMemoryConsumers::encode_with_allocated(
        &[
            LocalMemoryConsumerBytes {
                consumer: LocalMemoryConsumer::Stage(task.stage_id()),
                bytes: 1_280,
            },
            LocalMemoryConsumerBytes {
                consumer: LocalMemoryConsumer::Named("RuntimeFilter"),
                bytes: 256,
            },
        ],
        if raised { -264 } else { 1536 },
    )
    .unwrap();
    QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
        failure,
        consumers,
        ExecutionFailureSite::Task {
            identity: task,
            phase: TaskFailurePhase::Execution,
        },
    ))
}

pub(crate) fn access(user: &str) -> novarocks_access_control::StatementAccess {
    novarocks_access_control::StatementAccess {
        subject: novarocks_access_control::AccessSubject::new(user, vec![]).unwrap(),
        policy: Arc::new(novarocks_access_control_testkit::TestPolicy::default()),
    }
}

pub(crate) async fn kill(
    control: &QueryControlService,
    requester: SessionToken,
    id: &str,
    message: Option<&str>,
) -> Result<
    Arc<novarocks_query::query_control::ManagementCancellationReceipt>,
    novarocks_query::query_control::KillClientQueryError,
> {
    use novarocks_query::query_control::{KillClientQueryError, ManagementCancellationRequest};
    let checked = control
        .authorize_query_cancellation(
            &access("root"),
            id,
            ManagementCancellationRequest::SqlKill {
                requester,
                message: message.map(Box::from),
            },
            ClientQueryTime::now(),
        )
        .await?;
    control
        .cancel_authorized_query(checked, ClientQueryTime::now())?
        .ok_or(KillClientQueryError::NotRunning)
}
