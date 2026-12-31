// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Real REST catalog, planning CPU, and governed metadata CPU/I/O composition.

use super::*;
use crate::table_property_computation::{
    TrinoTablePropertyCpuInput, TrinoTablePropertyOutput, TrinoTablePropertySyntax,
};
use crate::{ConnectorControlHost, test_support};
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogProperties, CatalogProperty, CatalogVersion,
    ConnectorColumnDefinition, ConnectorDataType, ConnectorError, ConnectorMutationOperationId,
    ConnectorName, ConnectorNamespaceIdentity, ConnectorTableIdentity, CreatePolicy,
    DdlPropertyValue, LocalConnectorBindingKey,
};
use novarocks_iceberg::{
    access_binding::IcebergReadBinding,
    connector_factory::IcebergConnectorFactory,
    iceberg::spec::{FormatVersion, Literal, PrimitiveType, TableMetadata, Transform, Type},
    novarocks_fs,
    resources::IcebergMetadataResources,
    testkit::rest_catalog::RestTestCatalog,
};
use novarocks_query::blocking_io::tests::{OriginalExecutorsFixture, original_executors};
use novarocks_query::cancellation::deadlines::{StatementContext, StatementService};
use novarocks_query::preparation::property_cpu_context::PropertyCpuContext;
use novarocks_query::{
    api::CommandContext,
    cancellation::QueryCancellationView,
    identity::StatementIdentity,
    query_control::QueryApplicationControl,
    session_control::{
        GovernedQueryStatementOwner, GovernedStatementFinishOutcome, QueryControlService,
        QuerySessionLease, SessionIdentity,
    },
    session_error::QueryServiceErrorKind,
};
use novarocks_query::{
    internal_consumer::domain_cpu::root_control, internal_result_cpu::InternalResultCpuOwner,
    planning_cpu::CoordinatorPlanningCpuSource,
};
use novarocks_query_admission::CancellationReason;
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use novarocks_sql::compiler::{SqlCancellationObservation, SqlCompileControl};
use std::{
    sync::{Mutex, RwLock, Weak},
    task::Waker,
    thread::ThreadId,
    time::{Duration, Instant},
};

mod like_read_tests;
#[path = "tests.rs"]
mod properties;

const DDL: &str = "CREATE TABLE ice.atomic.events (id BIGINT DEFAULT 7 NOT NULL, event_day DATE, amount DECIMAL(10,2) DEFAULT '12.30') COMMENT 'owned source' WITH (format_version = 3, partitioning = ARRAY['month(event_day)'])";

struct CpuWitness {
    cancellation: QueryCancellationView,
    first_thread: Mutex<Option<ThreadId>>,
}
impl SqlCancellationObservation for CpuWitness {
    fn is_cancelled(&self) -> bool {
        self.first_thread
            .lock()
            .unwrap()
            .get_or_insert_with(|| std::thread::current().id());
        self.cancellation.is_cancelled()
    }
}

struct OriginalAlterProtection;

#[async_trait::async_trait]
impl crate::protection::TableProtection for OriginalAlterProtection {
    fn check_alter(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ResolvedTableTarget,
        _: ConnectorRequestContext,
    ) -> Result<(), crate::protection::StorageGuardError> {
        unreachable!("SET must use the original governed planning pin")
    }
    fn check_drop(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ResolvedTableTarget,
        _: ConnectorRequestContext,
    ) -> Result<(), crate::protection::StorageGuardError> {
        unreachable!("SET cannot drop a table")
    }
    async fn check_governed_alter(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<(), QueryServiceError> {
        use novarocks_mv::domain::iceberg_guard::{
            IcebergMvUserMutation, guarded_iceberg_table_object_with_cpu,
        };
        guarded_iceberg_table_object_with_cpu(
            pin,
            target,
            IcebergMvUserMutation::AlterTable,
            context,
            cpu,
        )
        .await
        .map(|_| ())
    }
}

struct Fixture {
    catalog: RestTestCatalog,
    host: ConnectorControlHost,
    key: LocalConnectorBindingKey,
    binding_weak: Weak<ConnectorControlBinding>,
    metadata_weak: Weak<dyn ConnectorMetadata>,
    control: StatementService,
    creator: InternalResultCpuOwner,
    physical: OriginalExecutorsFixture,
    planning: Option<Arc<CoordinatorPlanningCpuSource>>,
    owner: GovernedQueryStatementOwner,
    session: QuerySessionLease,
    scope: StatementContext,
    window: Option<ResultWindowAlias>,
    query_cancellation: QueryCancellationView,
    command: Option<CommandContext>,
    retired: bool,
}
impl Fixture {
    fn new() -> Self {
        Self::new_with_connector_setup(|_, _| {})
    }

    fn new_with_connector_setup(
        seed_source: impl FnOnce(&ConnectorCatalogMutationSession, &CatalogName),
    ) -> Self {
        Self::new_with_control_role(false, seed_source)
    }

    fn new_with_control_role(
        use_role_binding: bool,
        seed_source: impl FnOnce(&ConnectorCatalogMutationSession, &CatalogName),
    ) -> Self {
        let runtime = tokio::runtime::Handle::current();
        let catalog = RestTestCatalog::start();
        let resources = IcebergMetadataResources::new(
            IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            ),
            runtime.clone(),
        );
        let connector_name = ConnectorName::parse("iceberg").unwrap();
        let selected_catalog_name = CatalogName::parse("ice").unwrap();
        let properties = catalog.catalog_properties().to_vec();
        let catalog_properties = CatalogProperties::new(
            CatalogHandle::new(
                selected_catalog_name.clone(),
                CatalogVersion::from_bytes([0x39; 32]),
            ),
            connector_name.clone(),
            1,
            properties
                .iter()
                .map(|(name, value)| CatalogProperty::new(name, value).unwrap())
                .collect(),
            Vec::new(),
        )
        .unwrap();
        let host = ConnectorControlHost::new();
        if use_role_binding {
            let factory = novarocks_iceberg::IcebergControlRoleBindingFactory::new(
                resources,
                std::num::NonZeroUsize::new(1).unwrap(),
            );
            let catalog = factory.open_catalog(CatalogScopeIdentity::new(
                connector_name,
                selected_catalog_name.clone(),
                uuid::Uuid::now_v7(),
            ));
            let normalized = factory.normalize_and_validate(catalog_properties).unwrap();
            let binding = tokio::task::block_in_place(|| {
                runtime.block_on(catalog.materialize(
                    normalized,
                    MaterializationContext::new(Instant::now() + Duration::from_secs(10)),
                ))
            })
            .unwrap();
            test_support::register_role_binding(&host, binding).unwrap();
        } else {
            let factory = IcebergConnectorFactory::new(resources);
            let request = ConnectorControlFactoryRequest::try_new(
                connector_name,
                selected_catalog_name.clone(),
                properties,
            )
            .unwrap()
            .with_catalog_properties(catalog_properties.clone())
            .unwrap();
            let binding = factory.create_control(request).unwrap().into_binding();
            test_support::register_binding(
                &host,
                binding.with_catalog_properties(catalog_properties).unwrap(),
            )
            .unwrap();
        }
        // Real Connector setup precedes this statement's Root admission. It is
        // not counted as the Table Action's execution or resource evidence.
        {
            let setup = host
                .acquire_current(&selected_catalog_name)
                .unwrap()
                .derive_mutation_lease()
                .unwrap();
            let outcome = setup
                .execute_operation(
                    novarocks_connector_types::testkit::connector_mutation_operation_id(),
                    ConnectorCatalogMutationOperation::CreateNamespace {
                        properties: Vec::new(),
                        namespace: ConnectorNamespaceIdentity {
                            catalog_name: selected_catalog_name.clone(),
                            namespace: Arc::from("atomic"),
                        },
                        policy: CreatePolicy::FailIfExists,
                    },
                    crate::test_support::test_request_context(),
                )
                .unwrap();
            assert!(matches!(
                outcome,
                ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::Applied,
                    finalization: ExternalMutationFinalization::Complete,
                    cleanup: ExternalMutationFinalization::Complete,
                    ..
                }
            ));
            seed_source(&setup, &selected_catalog_name);
        }
        let planning_pin = host.acquire_current(&selected_catalog_name).unwrap();
        if use_role_binding {
            let _documents = planning_pin.derive_document_storage_lease().unwrap();
        }
        let key = LocalConnectorBindingKey {
            catalog_name: selected_catalog_name,
            incarnation: planning_pin.binding().incarnation(),
        };
        let binding_weak = Arc::downgrade(planning_pin.binding());
        let metadata_weak = Arc::downgrade(planning_pin.binding().metadata());
        drop(planning_pin);
        let mut creator = InternalResultCpuOwner::try_new_for_test().unwrap();
        let control = root_control(&mut creator);
        let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let identity = StatementIdentity::declared("fixture-user").unwrap();
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                identity.clone(),
            ))
            .unwrap();
        let mut owner = tokio::task::block_in_place(|| {
            runtime.block_on(service.begin_queued_governed_query_statement_with_result(
                session.token(),
                &control.clone(),
                None,
                None,
                None,
                ResultWindowClass::Local,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            ))
        })
        .unwrap();
        let scope = owner.scope().clone();
        let source = creator.runtime().connector_creator_source(&scope).unwrap();
        assert!(
            owner
                .execution_owner_slot()
                .as_ref()
                .unwrap()
                .same_statement(&source)
        );
        drop(source);
        let query_cancellation = owner.query_cancellation();
        let connector_context = novarocks_query::preparation::request::statement_request_context(
            query_cancellation.clone(),
            novarocks_connector_types::OperationIdentity::Statement(identity.effective.clone()),
        )
        .unwrap();
        let window = owner.result_window_alias().unwrap();
        let command = CommandContext::new(
            scope.clone(),
            connector_context,
            owner.token(),
            identity.principal.clone(),
        )
        .with_result_window(window.clone())
        .unwrap();
        let (physical, supervisor) = original_executors(runtime);
        supervisor
            .install_connector_creator_cpu(creator.runtime())
            .unwrap();
        let planning = CoordinatorPlanningCpuSource::new(physical.dispatcher());
        Self {
            catalog,
            host,
            key,
            binding_weak,
            metadata_weak,
            control,
            creator,
            physical,
            planning: Some(planning),
            owner,
            session,
            scope,
            window: Some(window),
            query_cancellation,
            command: Some(command),
            retired: false,
        }
    }
    async fn action(&mut self) -> (Action, ConnectorMutationOperationId) {
        self.action_for(DDL, None, None).await
    }

    async fn action_for(
        &mut self,
        ddl: &str,
        like_columns: Option<Vec<novarocks_sql::semantic::TableColumnDef>>,
        continued_io: Option<Arc<MetadataIoAdmission>>,
    ) -> (Action, ConnectorMutationOperationId) {
        let planning_pin = self.host.acquire_current(&self.key.catalog_name).unwrap();
        assert_eq!(planning_pin.binding().incarnation(), self.key.incarnation);
        let binding = CatalogTablePropertyBinding::try_new(
            ConnectorTableIdentity {
                catalog_name: self.key.catalog_name.clone(),
                namespace: Arc::from("atomic"),
                table: Arc::from("events"),
            },
            planning_pin,
        )
        .unwrap();
        let witness = Arc::new(CpuWitness {
            cancellation: self.query_cancellation.clone(),
            first_thread: Mutex::new(None),
        });
        use novarocks_collection_functions::CollectionFunctions as Collection;
        let (interpreter, functions) =
            novarocks_query::preparation::required_constant_eval::test_constant_functions(&[
                &Collection,
            ]);
        let context = PropertyCpuContext {
            current_database: "atomic".into(),
            sql_semantics: Default::default(),
            interpreter: Arc::new(interpreter),
            control: SqlCompileControl::new(None, witness.clone()),
            scope: self.scope.clone(),
            window: self.window.as_ref().unwrap().clone(),
            catalog: Arc::new(RwLock::new(Default::default())),
            functions,
            policy: novarocks_query::preparation::test_constant_policy(),
        };
        let source = self.planning.as_ref().unwrap().clone();
        let command = self.command.as_ref().unwrap().clone();
        let novarocks_sql_parser::ast::TrinoStatement::CreateTable(statement) =
            novarocks_sql_parser::parser::parse_statement(ddl).unwrap()
        else {
            panic!("real CREATE TABLE input");
        };
        let input = TrinoTablePropertyCpuInput {
            replacement: None,
            source: Arc::from(ddl),
            syntax: TrinoTablePropertySyntax::Create(statement),
            binding,
            command,
            context,
        };
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            source.evaluate(move || input.run()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        let prepared = match (output, like_columns) {
            (TrinoTablePropertyOutput::Mutation(prepared), None) => prepared,
            (TrinoTablePropertyOutput::Like(table), Some(columns)) => tokio::time::timeout(
                Duration::from_secs(10),
                source.evaluate(move || {
                    let output = table.append(columns, Vec::new())?;
                    let TrinoTablePropertyOutput::Mutation(prepared) = output else {
                        panic!("Test requires exactly one source");
                    };
                    Ok::<_, novarocks_query::session_error::QueryServiceError>(prepared)
                }),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
            _ => panic!("CREATE TABLE preparation must match its LIKE input"),
        };
        assert!(
            self.planning
                .as_ref()
                .unwrap()
                .local_health_failure()
                .is_none()
        );
        assert_ne!(
            witness
                .first_thread
                .lock()
                .unwrap()
                .expect("real property control observed"),
            std::thread::current().id()
        );
        // Observe the actual original planning Source close before handing its
        // CPU-produced sealed input to the Action. No try_new call occurs here.
        tokio::time::timeout(Duration::from_secs(10), source.close())
            .await
            .unwrap()
            .unwrap();
        assert!(source.local_health_failure().is_none());
        let operation_id = prepared.original_request.operation_id;
        assert_eq!(prepared.execute_request.operation_id, operation_id);
        assert_eq!(prepared.original_request.target, self.key);
        let action = prepare_owned(
            prepared,
            continued_io,
            self.command.as_ref().unwrap().clone(),
            self.creator.runtime(),
            self.query_cancellation.clone(),
            tokio::runtime::Handle::current(),
            None,
        )
        .unwrap();
        (action, operation_id)
    }
    async fn set_properties_action(&mut self) -> (Action, ConnectorMutationOperationId) {
        let sql = "ALTER TABLE ice.atomic.events SET PROPERTIES gc_enabled = false";
        let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
        use novarocks_query::sql::trino_admission::{
            TrinoStatementAction, TrinoStatementPreparation,
        };
        let admitted =
            novarocks_query::sql::trino_admission::admit_trino_statement(sql, parsed).unwrap();
        let TrinoStatementAction::Prepare(TrinoStatementPreparation::SetTableProperties {
            name,
            properties,
            ..
        }) = admitted
        else {
            panic!("typed SET PROPERTIES admission");
        };
        let parts = novarocks_query::sql::lower_object_name(&name).parts;
        assert_eq!(parts, ["ice", "atomic", "events"]);
        let table = ConnectorTableIdentity {
            catalog_name: self.key.catalog_name.clone(),
            namespace: Arc::from(parts[1].as_str()),
            table: Arc::from(parts[2].as_str()),
        };
        let pin = self.host.acquire_current(&self.key.catalog_name).unwrap();
        assert_eq!(pin.binding().incarnation(), self.key.incarnation);
        let command = self.command.as_ref().unwrap().clone();
        let (interpreter, functions) =
            novarocks_query::preparation::required_constant_eval::test_constant_functions(&[
                &novarocks_functions::testkit::TextIdentity,
            ]);
        let input = TrinoTablePropertyCpuInput {
            replacement: None,
            source: Arc::from(sql),
            syntax: TrinoTablePropertySyntax::Set(properties),
            binding: CatalogTablePropertyBinding::try_new(table, pin).unwrap(),
            command: command.clone(),
            context: PropertyCpuContext {
                current_database: "atomic".into(),
                sql_semantics: Default::default(),
                interpreter: Arc::new(interpreter),
                control: SqlCompileControl::unbounded(),
                scope: self.scope.clone(),
                window: self.window.as_ref().unwrap().clone(),
                catalog: Arc::new(RwLock::new(Default::default())),
                functions,
                policy: novarocks_query::preparation::test_constant_policy(),
            },
        };
        let source = self.planning.as_ref().unwrap();
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            source.evaluate(move || input.run()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        let TrinoTablePropertyOutput::Mutation(prepared) = output else {
            panic!("typed SET property command");
        };
        source.close().await.unwrap();
        let operation_id = prepared.original_request.operation_id;
        assert_eq!(prepared.original_request.target, self.key);
        let guard = AlterTableMvGuard::new(Arc::new(OriginalAlterProtection));
        let action = prepare_owned(
            prepared,
            None,
            command,
            self.creator.runtime(),
            self.query_cancellation.clone(),
            tokio::runtime::Handle::current(),
            Some(guard),
        )
        .unwrap();
        (action, operation_id)
    }
    fn poll(
        &mut self,
        action: &mut Action,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let mut context = self.owner.action_context(self.window.as_ref());
        action.poll_action(&mut context, cx)
    }
    // Setup and first progress now run in the same poll. Stop between the
    // original calls so cancellation still covers each side of installation.
    fn setup_before_connector(&mut self, action: &mut Action, install: bool) {
        let mut context = self.owner.action_context(self.window.as_ref());
        let source = action.source.as_mut().unwrap();
        source.setup(&mut context);
        assert!(source.before_call_failure.is_none());
        let io = source.io.as_ref().unwrap();
        assert!(matches!(io.root_capacity(), Err(StatementError::NotReady)));
        if install {
            source.progress_io(&mut context, &mut Context::from_waker(Waker::noop()));
            assert!(source.io.as_ref().unwrap().root_capacity().is_ok());
        }
        assert_eq!(source.bootstrap_ready, install);
        assert!(!source.execute.started);
        assert!(
            !source
                .execute
                .receiving
                .observation()
                .connector_call_started()
        );
    }
    async fn finish_action(
        &mut self,
        action: &mut Action,
    ) -> Result<StatementActionValue, QueryServiceError> {
        tokio::time::timeout(
            Duration::from_secs(10),
            std::future::poll_fn(|cx| {
                let result = self.poll(action, cx);
                if result.is_pending() {
                    cx.waker().wake_by_ref();
                }
                result
            }),
        )
        .await
        .expect("same Action/Connector/CPU/IO must actually finish")
    }
    fn retire_current(&mut self) {
        assert!(!self.retired);
        test_support::retire_current(&self.host, &self.key.catalog_name).unwrap();
        self.retired = true;
        assert!(self.host.acquire_current(&self.key.catalog_name).is_err());
    }
    fn assert_original_generation_retained(&self) {
        assert!(self.binding_weak.upgrade().is_some());
        assert!(self.metadata_weak.upgrade().is_some());
    }
    async fn close(mut self, mut action: Action, cancelled: bool) {
        assert!(action.delivered);
        assert!(action.local_health_failure().is_none());
        if !cancelled {
            assert_eq!(
                self.owner.decision().facts().disposition,
                Some(Effect::KnownCommitted),
                "the original SQL decision must see the Connector's commit",
            );
        }
        assert_actual_closed(&action);
        if !self.retired {
            self.retire_current();
        }
        self.assert_original_generation_retained();
        let mut residual = None;
        action.handoff_residual_in(&mut residual).unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            std::future::poll_fn(|cx| residual.as_mut().unwrap().poll_retirement(cx)),
        )
        .await
        .unwrap()
        .unwrap();
        drop(residual);
        drop(action);
        self.close_retired_resources(cancelled).await;
    }

    async fn close_retired_resources(mut self, cancelled: bool) {
        assert!(self.binding_weak.upgrade().is_none());
        assert!(self.metadata_weak.upgrade().is_none());
        self.planning.as_ref().unwrap().close().await.unwrap();
        drop(self.planning.take());
        self.creator
            .shutdown_until(Instant::now() + Duration::from_secs(10))
            .await
            .unwrap();
        self.physical.shutdown().await;
        assert_eq!(self.window.as_ref().unwrap().retained_payload_bytes(), 0);
        drop(self.command.take());
        drop(self.window.take());
        let expected = if cancelled {
            GovernedStatementFinishOutcome::Cancelled(CancellationReason::DeadlineExceeded)
        } else {
            GovernedStatementFinishOutcome::Completed
        };
        assert_eq!(self.owner.finish(), expected);
        self.session.release();
        drop(self.query_cancellation);
        self.control.admission.close();
        self.control.wait_until_idle().await;
    }
}

fn assert_actual_closed(action: &Action) {
    let source = action.source.as_ref().unwrap();
    assert!(source.closed);
    assert!(source.execute.closed());
    assert!(source.reconcile.closed());
    assert!(source.health().is_none());
    let mut cx = Context::from_waker(Waker::noop());
    if let Some(cpu) = source.metadata_cpu.as_ref() {
        assert!(matches!(cpu.poll_closed(&mut cx), Poll::Ready(Ok(()))));
    } else {
        assert!(!source.execute.started);
    }
    let io = source.io.as_ref().unwrap();
    if matches!(io.root_capacity(), Err(StatementError::Released)) {
        // The same admission already recorded its withdrawal. Reobserving
        // this receipt cannot install or close an I/O source.
        assert!(!source.execute.started);
        assert!(io.withdraw_unstarted_in().unwrap().is_some());
    } else {
        assert!(matches!(
            io.poll_actual_quiescent_continuing(&mut cx),
            Poll::Ready(Ok(_))
        ));
    }
}
fn applied_receipt(
    action: &Action,
    operation_id: ConnectorMutationOperationId,
    operation_kind: &str,
) -> ConnectorCatalogMutationReceipt {
    let source = action.source.as_ref().unwrap();
    let observed = source.execute.receiving.observation();
    assert!(observed.connector_call_exited());
    assert!(!source.execute.receiving.foreign_exit_unproven());
    let Some(Ok(Outcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        cleanup: ExternalMutationFinalization::Complete,
    })) = observed.validated_outcome()
    else {
        panic!("real REST mutation must supply an Applied committed outcome");
    };
    assert_eq!(receipt.operation_id(), operation_id);
    assert_eq!(receipt.operation_kind(), operation_kind);
    assert_eq!(Some(receipt), observed.applied_receipt());
    assert!(observed.original_owner().is_some());
    receipt.clone()
}

fn assert_published_metadata_file(location: &str, metadata: &TableMetadata) {
    let file = url::Url::parse(location).unwrap().to_file_path().unwrap();
    let persisted: TableMetadata = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    assert_eq!(persisted, *metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_rest_create_keeps_same_source_after_borrowed_wait_drop_and_releases_owners() {
    let mut fixture = Fixture::new();
    let (mut action, operation_id) = fixture.action().await;
    // Drive existing facts only before each poll, so a new Connector/CPU/IO
    // request cannot be mistaken for an already-observed completion.
    tokio::time::timeout(
        Duration::from_secs(10),
        std::future::poll_fn(|cx| {
            let result = fixture.poll(&mut action, cx);
            assert!(
                result.is_pending(),
                "the test must observe a real pending Connector cut"
            );
            let source = action.source.as_ref().unwrap();
            if source.execute.started && !source.execute.closed() {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    {
        let mut borrowed = Box::pin(std::future::poll_fn(|cx| fixture.poll(&mut action, cx)));
        assert!(
            borrowed
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert!(action.source.as_ref().unwrap().execute.started);
    assert!(!action.source.as_ref().unwrap().execute.closed());
    assert!(
        !action
            .source
            .as_ref()
            .unwrap()
            .execute
            .receiving
            .observation()
            .connector_call_exited()
    );
    fixture.retire_current();
    fixture.assert_original_generation_retained();
    let result = fixture.finish_action(&mut action).await.unwrap();
    assert!(matches!(
        result,
        StatementActionValue::Ok(StatementCommandCompletion::Empty)
    ));
    assert_eq!(
        action.external_effect_disposition(),
        Some(Effect::KnownCommitted)
    );
    assert_actual_closed(&action);
    applied_receipt(&action, operation_id, "create-table");
    let (location, metadata) = fixture.catalog.load_table("atomic", "events").await;
    assert_published_metadata_file(&location, &metadata);
    let published = fixture
        .catalog
        .requests_to("POST", "/v1/namespaces/atomic/tables");
    assert_eq!(published.len(), 1);
    let published: serde_json::Value = serde_json::from_slice(&published[0].body).unwrap();
    assert_eq!(published["name"], "events");
    assert_eq!(metadata.format_version(), FormatVersion::V3);
    assert_eq!(
        metadata.properties().get("comment").map(String::as_str),
        Some("owned source")
    );
    let schema = metadata.current_schema();
    assert_eq!(
        schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "event_day", "amount"]
    );
    let id = schema.field_by_name("id").unwrap();
    assert_eq!(
        id.field_type.as_ref(),
        &Type::Primitive(PrimitiveType::Long)
    );
    assert!(id.required);
    assert_eq!(id.write_default, Some(Literal::long(7)));
    let date = schema.field_by_name("event_day").unwrap();
    assert_eq!(
        date.field_type.as_ref(),
        &Type::Primitive(PrimitiveType::Date)
    );
    assert!(!date.required);
    let amount = schema.field_by_name("amount").unwrap();
    assert_eq!(
        amount.field_type.as_ref(),
        &Type::Primitive(PrimitiveType::Decimal {
            precision: 10,
            scale: 2
        })
    );
    assert_eq!(amount.write_default, Some(Literal::decimal(1230)));
    let partition = metadata.default_partition_spec().fields();
    assert_eq!(partition.len(), 1);
    assert_eq!(partition[0].source_id, date.id);
    assert_eq!(partition[0].transform, Transform::Month);
    fixture.close(action, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_set_properties_uses_the_original_retained_generation_and_metadata_cpu() {
    let mut fixture = Fixture::new_with_control_role(true, |setup, selected_catalog_name| {
        let outcome = setup
            .execute_operation(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                ConnectorCatalogMutationOperation::CreateTable {
                    replacement: None,
                    table: ConnectorTableIdentity {
                        catalog_name: selected_catalog_name.clone(),
                        namespace: Arc::from("atomic"),
                        table: Arc::from("events"),
                    },
                    columns: vec![ConnectorColumnDefinition {
                        comment: None,
                        name: Arc::from("id"),
                        data_type: ConnectorDataType::BigInt,
                        nullable: false,
                        default: None,
                    }],
                    comment: None,
                    properties: vec![
                        ("format".into(), DdlPropertyValue::Varchar("PARQUET".into())),
                        ("format_version".into(), DdlPropertyValue::Integer(2)),
                        (
                            "partitioning".into(),
                            DdlPropertyValue::ArrayVarchar(Vec::new()),
                        ),
                    ],
                    policy: CreatePolicy::FailIfExists,
                },
                crate::test_support::test_request_context(),
            )
            .unwrap();
        assert!(matches!(
            outcome,
            Outcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            }
        ));
    });
    let (previous, original_metadata) = fixture.catalog.load_table("atomic", "events").await;
    let initial_commits = fixture
        .catalog
        .requests_to("POST", "/v1/namespaces/atomic/tables/events")
        .len();
    let (mut action, operation_id) = fixture.set_properties_action().await;
    fixture.retire_current();
    assert!(matches!(
        fixture
            .finish_action(&mut action)
            .await
            .unwrap_or_else(|e| {
                let cause = e
                    .failure_cause()
                    .and_then(|c| c.downcast_ref::<ConnectorError>());
                panic!("guarded SET failed: {e:?}; original connector cause: {cause:?}");
            }),
        StatementActionValue::Ok(StatementCommandCompletion::Empty),
    ));
    applied_receipt(&action, operation_id, "set-table-properties");
    let (location, m) = fixture.catalog.load_table("atomic", "events").await;
    assert_ne!(location, previous);
    assert_eq!(m.uuid(), original_metadata.uuid());
    assert_eq!(m.metadata_log().last().unwrap().metadata_file, previous);
    assert_published_metadata_file(&location, &m);
    assert_eq!(
        fixture
            .catalog
            .requests_to("POST", "/v1/namespaces/atomic/tables/events")
            .len(),
        initial_commits + 1
    );
    assert_eq!(
        m.properties().get("gc.enabled").map(String::as_str),
        Some("false")
    );
    assert_eq!(
        action.external_effect_disposition(),
        Some(Effect::KnownCommitted)
    );
    assert!(action.source.as_ref().unwrap().execute.guarded);
    fixture.close(action, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_uninstalled_bootstrap_withdraws_without_connector_entry() {
    let mut fixture = Fixture::new();
    let (mut action, _) = fixture.action().await;
    fixture.setup_before_connector(&mut action, false);
    fixture
        .owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancel(CancellationReason::DeadlineExceeded);
    let error = fixture
        .finish_action(&mut action)
        .await
        .err()
        .expect("original cancellation");
    assert_eq!(error.kind(), QueryServiceErrorKind::Timeout);
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "query.execution.deadline_exceeded"
    );
    let source = action.source.as_ref().unwrap();
    assert!(!source.execute.started);
    assert!(
        !source
            .execute
            .receiving
            .observation()
            .connector_call_started()
    );
    assert!(matches!(
        source.io.as_ref().unwrap().root_capacity(),
        Err(StatementError::Released)
    ));
    assert_actual_closed(&action);
    assert!(!fixture.catalog.path().join("atomic/events").exists());
    assert!(
        fixture
            .catalog
            .requests_to("POST", "/v1/namespaces/atomic/tables")
            .is_empty()
    );
    fixture.close(action, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_installed_bootstrap_requires_actual_quiescence_after_cancel() {
    let mut fixture = Fixture::new();
    let (mut action, _) = fixture.action().await;
    fixture.setup_before_connector(&mut action, true);
    assert!(
        action
            .source
            .as_ref()
            .unwrap()
            .io
            .as_ref()
            .unwrap()
            .withdraw_unstarted_in()
            .unwrap()
            .is_none()
    );
    fixture
        .owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancel(CancellationReason::DeadlineExceeded);
    let error = fixture
        .finish_action(&mut action)
        .await
        .err()
        .expect("original cancellation");
    assert_eq!(error.kind(), QueryServiceErrorKind::Timeout);
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "query.execution.deadline_exceeded"
    );
    assert_actual_closed(&action);
    assert!(!action.source.as_ref().unwrap().execute.started);
    assert!(!fixture.catalog.path().join("atomic/events").exists());
    assert!(
        fixture
            .catalog
            .requests_to("POST", "/v1/namespaces/atomic/tables")
            .is_empty()
    );
    fixture.close(action, true).await;
}
