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

//! Exercise the private statement lifecycle and its retained generation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::datatypes::Schema;
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDataMutation, ConnectorDataMutationPlanningRequest, ConnectorListTablesRequest,
    ConnectorMetadata, ConnectorMutationFailureKind, ConnectorNamespaceRequest,
    ConnectorTableMetadata,
};
use novarocks_connector_types::ConnectorDataMutationPlanSummary;
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorControlRuntimeId, ConnectorName, ConnectorTablePlanningFacts,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};

use super::*;

fn empty_table_metadata(
    header: novarocks_connector_api::connector::ConnectorTableMetadataHeader,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    ConnectorTableMetadata,
    novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
> {
    // This fixture explicitly declares a zero-column table.
    let schema = creation.arc(Schema::empty())?;
    let storage = creation.storage();
    let execution = {
        let (request, work) = creation.observers();
        novarocks_connector_types::ConnectorReadExecutionSchema::try_new_observed(
            schema.clone(),
            Vec::new().into_boxed_slice(),
            storage,
            |layout| {
                request(layout)
                    .map_err(novarocks_connector_types::PureConnectorCompileError::Control)
            },
            |units| {
                work(units).map_err(novarocks_connector_types::PureConnectorCompileError::Control)
            },
        )?
    };
    ConnectorTableMetadata::try_new_typed(header, schema, execution, creation)
}

#[derive(Clone, Copy)]
enum Mode {
    Committed,
    MetadataFailure,
    PlanningFailure,
    Uncommitted,
    UnknownThenCommitted,
    UnknownThenNegative,
    UnknownThenReadError,
    UnknownStaysUnknown,
    ExecuteContractFailure,
    ForeignReceipt,
}

struct PlanningObservation;

struct FakeConnector {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
    control_runtime_id: ConnectorControlRuntimeId,
    mode: Mode,
    metadata_calls: AtomicUsize,
    plan_calls: AtomicUsize,
    execute_calls: AtomicUsize,
    reconcile_calls: AtomicUsize,
    frozen: Mutex<std::sync::Weak<String>>,
    observed_reconcile_context: Mutex<Option<ConnectorRequestContext>>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl FakeConnector {
    fn new(mode: Mode) -> Arc<Self> {
        Self::generation(mode, 7)
    }
    fn generation(mode: Mode, generation: u8) -> Arc<Self> {
        let catalog_name = CatalogName::parse("catalog.analytics").expect("instance");
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("fake-data").expect("connector"),
            catalog_name: catalog_name.clone(),
        };
        Arc::new(Self {
            descriptor,
            key: LocalConnectorBindingKey {
                catalog_name,
                incarnation: LocalConnectorBindingEpoch::from_bytes([generation; 16]),
            },
            control_runtime_id: ConnectorControlRuntimeId::from_bytes([generation + 1; 16]),
            mode,
            frozen: Mutex::default(),
            metadata_calls: AtomicUsize::new(0),
            plan_calls: AtomicUsize::new(0),
            execute_calls: AtomicUsize::new(0),
            reconcile_calls: AtomicUsize::new(0),
            observed_reconcile_context: Mutex::new(None),
            events: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn receipt(&self, plan: &ConnectorDataMutationPlanFacts) -> ConnectorDataMutationReceipt {
        ConnectorDataMutationReceipt::try_new(
            self.descriptor.clone(),
            self.key.incarnation,
            plan.operation_id(),
            plan.operation_kind(),
            plan.request_digest(),
            if matches!(self.mode, Mode::ForeignReceipt) {
                [0; 32]
            } else {
                plan.plan_digest()
            },
            plan.state_digest(),
            plan.summary(),
        )
        .expect("receipt")
    }

    fn evidence(&self, plan: &ConnectorDataMutationPlanFacts) -> ExternalMutationEvidence {
        ExternalMutationEvidence::try_new(
            1,
            self.descriptor.clone(),
            self.key.incarnation,
            plan.operation_id(),
            plan.operation_kind(),
            Bytes::from_static(b"evidence"),
        )
        .expect("evidence")
        .with_process_local_payload(
            novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
                self.key.clone(),
                Arc::new(String::from("original connector owner")),
            ),
        )
        .expect("exact local owner")
    }
}

impl ConnectorMetadata for FakeConnector {
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn namespace_exists(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> Result<bool, ConnectorError> {
        unreachable!()
    }

    fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        unreachable!()
    }

    fn list_tables(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        unreachable!()
    }

    fn load_table(
        &self,
        request: ConnectorTableRequest,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.mode, Mode::MetadataFailure) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "table metadata is unavailable",
            )
            .into());
        }
        empty_table_metadata(
            novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                identity: request.table,
                planning_facts: ConnectorTablePlanningFacts::empty(),
                definition_facts: novarocks_connector_types::ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: novarocks_connector_types::ConnectorTableHandle::try_new(
                    self.descriptor.catalog_name.clone(),
                    Bytes::from_static(b"table"),
                )?,
            },
            creation,
        )
    }
}

impl ConnectorDataMutation for FakeConnector {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_mutation(
        &self,
        request: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        self.plan_calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.mode, Mode::PlanningFailure) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "planning rejected the source",
            ));
        }
        let frozen = Arc::new(String::from("private plan"));
        *self.frozen.lock().unwrap() = Arc::downgrade(&frozen);
        request.freeze_plan(
            [3; 32],
            ConnectorDataMutationPlanSummary::new(1, 2, 3),
            [6; 32],
            ConnectorProcessLocalPayload::new(self.key.clone(), frozen),
        )
    }

    fn execute(
        &self,
        request: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        self.execute_calls.fetch_add(1, Ordering::SeqCst);
        if request.plan.facts().operation_kind() == REGISTER_EXISTING_FILES_KIND {
            assert!(request.registration_byte_author().is_ok());
        }
        if matches!(self.mode, Mode::ExecuteContractFailure) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "connector violated execute outcome contract",
            ));
        }
        if matches!(
            self.mode,
            Mode::UnknownThenCommitted
                | Mode::UnknownThenNegative
                | Mode::UnknownThenReadError
                | Mode::UnknownStaysUnknown
        ) {
            return Ok(ExternalMutationOutcome::CommitUnknown {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "response lost",
                ),
                evidence: self.evidence(request.plan.facts()),
            });
        }
        if matches!(self.mode, Mode::Uncommitted) {
            return Ok(ExternalMutationOutcome::KnownUncommitted {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Conflict,
                    "base state changed",
                ),
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            });
        }
        self.events.lock().expect("events").push("connector");
        Ok(ExternalMutationOutcome::KnownCommitted {
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            effect: ExternalMutationEffect::Applied,
            receipt: self.receipt(request.plan.facts()),
            finalization: ExternalMutationFinalization::Complete,
        })
    }

    fn reconcile(
        &self,
        request: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        self.reconcile_calls.fetch_add(1, Ordering::SeqCst);
        *self.observed_reconcile_context.lock().unwrap() = Some(request.context.clone());
        assert_eq!(
            request
                .evidence
                .process_local_payload()
                .unwrap()
                .value::<String>(self.descriptor.catalog_name.as_str())
                .unwrap()
                .as_str(),
            "original connector owner"
        );
        if matches!(self.mode, Mode::UnknownThenReadError) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "read-only probe failed",
            ));
        }
        if matches!(self.mode, Mode::UnknownThenNegative) {
            return Ok(ExternalMutationOutcome::KnownUncommitted {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::NotFound,
                    "marker absent",
                ),
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        if matches!(self.mode, Mode::UnknownStaysUnknown) {
            return Ok(ExternalMutationOutcome::CommitUnknown {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "marker not visible",
                ),
                evidence: request.evidence,
            });
        }
        self.events.lock().expect("events").push("connector");
        Ok(ExternalMutationOutcome::KnownCommitted {
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            effect: ExternalMutationEffect::Applied,
            receipt: ConnectorDataMutationReceipt::try_new(
                self.descriptor.clone(),
                self.key.incarnation,
                request.facts.operation_id(),
                request.facts.operation_kind(),
                request.facts.request_digest(),
                request.facts.plan_digest(),
                request.facts.state_digest(),
                ConnectorDataMutationPlanSummary::new(1, 2, 3),
            )?,
            finalization: ExternalMutationFinalization::Complete,
        })
    }
}

struct Resolver {
    connector: Arc<FakeConnector>,
    releases: Arc<AtomicUsize>,
}

impl Resolver {
    fn new(connector: Arc<FakeConnector>) -> Self {
        Self {
            connector,
            releases: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl ConnectorDataMutationResolver for Resolver {
    fn acquire_current_data_mutation(
        &self,
        _catalog_name: &CatalogName,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        let releases = self.releases.clone();
        ConnectorDataMutationSession::new(
            self.connector.descriptor.clone(),
            self.connector.control_runtime_id,
            self.connector.key.incarnation,
            self.connector.clone(),
            self.connector.clone(),
            move || {
                releases.fetch_add(1, Ordering::SeqCst);
            },
        )
    }

    fn acquire_exact_data_mutation(
        &self,
        _control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        unreachable!()
    }
}

struct MissingResolver;

impl ConnectorDataMutationResolver for MissingResolver {
    fn acquire_current_data_mutation(
        &self,
        _catalog_name: &CatalogName,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "data mutation capability is unavailable",
        ))
    }

    fn acquire_exact_data_mutation(
        &self,
        _control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        unreachable!()
    }
}

fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

fn table(catalog_name: &CatalogName) -> ConnectorTableIdentity {
    ConnectorTableIdentity {
        catalog_name: catalog_name.clone(),
        namespace: Arc::from("db"),
        table: Arc::from("orders"),
    }
}

#[test]
fn uncommitted_cleanup_is_preserved_without_any_cache_finalization() {
    let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::Unavailable,
        "two owned files remain",
    ));
    let outcome = resolve_terminal_outcome(ExternalMutationOutcome::KnownUncommitted {
        failure: ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Conflict,
            "ref changed",
        ),
        cleanup: cleanup.clone(),
    });
    let ResolvedDataMutation::KnownUncommitted {
        failure,
        cleanup: observed,
    } = outcome
    else {
        panic!("definite refusal")
    };
    assert_eq!(observed, cleanup);
    assert_eq!(failure.to_string(), "Conflict: ref changed");
    assert!(
        novarocks_catalog::connector::mutation::known_uncommitted_message(failure, &observed)
            .contains("two owned files remain")
    );
}

fn truncate_intent() -> DataMutationIntent {
    DataMutationIntent::truncate("main")
}

fn resolve(connector: &Arc<FakeConnector>) -> ResolvedDataMutation {
    resolve_data_mutation(
        &Resolver::new(connector.clone()),
        &connector.descriptor.catalog_name,
        ConnectorMutationOperationId::from_bytes([9; 16]),
        table(&connector.descriptor.catalog_name),
        truncate_intent(),
        context(),
    )
}

fn test_registration_author() -> ConnectorPayloadRetentionGuard {
    use novarocks_connector_api::connector::ConnectorPayloadByteBudget;
    struct TestAuthor;
    impl ConnectorPayloadByteBudget for TestAuthor {
        fn reserve_bytes(
            &self,
            _bytes: usize,
        ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            unreachable!("the connector's synthetic receipt allocates no payload")
        }
    }
    ConnectorPayloadRetentionGuard::from_byte_budget(Arc::new(TestAuthor))
}

#[test]
fn stopped_or_expired_session_refuses_before_calling_the_provider() {
    for expected in [
        ConnectorErrorKind::Cancelled,
        ConnectorErrorKind::DeadlineExceeded,
    ] {
        let connector = FakeConnector::new(Mode::Committed);
        let stop = novarocks_resource_api::stop::StopSource::new();
        let mut session = DataMutationSession::plan(
            &Resolver::new(connector.clone()),
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            truncate_intent(),
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(10),
                stop.view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
        )
        .unwrap();
        if expected == ConnectorErrorKind::Cancelled {
            stop.request_stop();
        } else {
            session.context = session.context.with_earlier_deadline(Instant::now());
        }
        assert!(
            matches!(session.execute_once(), ResolvedDataMutation::ContractFailure {
                error, send_state: DataMutationSendState::ConfirmedNotSent,
            } if error.kind() == expected)
        );
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
        assert!(connector.frozen.lock().unwrap().upgrade().is_none());
    }
}

#[test]
fn missing_registration_author_refuses_before_send() {
    let connector = FakeConnector::new(Mode::Committed);

    let resolver = Resolver::new(connector.clone());
    let mut session = DataMutationSession::plan(
        &resolver,
        &connector.descriptor.catalog_name,
        ConnectorMutationOperationId::from_bytes([8; 16]),
        table(&connector.descriptor.catalog_name),
        DataMutationIntent::register_existing_files(
            Some("s3://bucket/import".into()),
            Some(ConnectorAddFilesFormat::Parquet),
            ConnectorAddFilesRecursion::Fail,
        ),
        context(),
    )
    .unwrap();
    assert!(matches!(
        session.execute_once(),
        ResolvedDataMutation::ContractFailure {
            send_state: DataMutationSendState::ConfirmedNotSent,
            ..
        }
    ));
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn exact_lease_loads_plans_executes_and_finalizes_once() {
    let connector = FakeConnector::new(Mode::Committed);

    let operation_id = ConnectorMutationOperationId::from_bytes([8; 16]);
    let resolver = Resolver::new(connector.clone());
    let mut session = DataMutationSession::plan(
        &resolver,
        &connector.descriptor.catalog_name,
        operation_id,
        table(&connector.descriptor.catalog_name),
        DataMutationIntent::register_existing_files(
            Some("s3://bucket/import".into()),
            Some(ConnectorAddFilesFormat::Parquet),
            ConnectorAddFilesRecursion::Fail,
        ),
        context(),
    )
    .expect("planned session");
    assert_eq!(session.facts.operation_id(), operation_id);
    assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
    assert!(matches!(
        session.execute_registration_once(test_registration_author()),
        ResolvedDataMutation::KnownCommitted(_)
    ));
    assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
    assert!(connector.frozen.lock().unwrap().upgrade().is_none());
    drop(session);
    assert_eq!(resolver.releases.load(Ordering::SeqCst), 1);
    assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        connector.events.lock().expect("events").as_slice(),
        ["connector"]
    );
}

#[test]
fn unknown_waits_for_explicit_reconcile_on_the_same_session() {
    let connector = FakeConnector::new(Mode::UnknownThenCommitted);

    let resolver = Resolver::new(connector.clone());
    let mut session = DataMutationSession::plan(
        &resolver,
        &connector.descriptor.catalog_name,
        ConnectorMutationOperationId::from_bytes([11; 16]),
        table(&connector.descriptor.catalog_name),
        truncate_intent(),
        context(),
    )
    .expect("planned session");

    let ResolvedDataMutation::CommitUnknown { .. } = session.execute_once() else {
        panic!("expected commit unknown");
    };
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 0);
    assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);

    let DataMutationSessionPhase::AwaitingAdjudication { evidence, .. } = &session.phase else {
        panic!("missing evidence")
    };
    assert!(evidence.process_local_payload().is_some());
    assert!(matches!(
        session.adjudicate_once(),
        ResolvedDataMutation::KnownCommitted(_)
    ));
    assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        session.adjudicate_once(),
        ResolvedDataMutation::ContractFailure { .. }
    ));
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        session.execute_once(),
        ResolvedDataMutation::ContractFailure {
            send_state: DataMutationSendState::ConfirmedNotSent,
            ..
        }
    ));
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn all_mutations_reconcile_with_a_fresh_observation_on_the_original_session() {
    let catalog = CatalogName::parse("catalog.analytics").unwrap();
    for intent in [
        DataMutationIntent::TruncateMain,
        DataMutationIntent::truncate("dev"),
        DataMutationIntent::DeleteByCondition {
            original_table: ConnectorTableHandle::try_new(catalog, Bytes::from_static(b"table"))
                .unwrap(),
            condition: ConnectorDeleteCondition::AllRows,
            process_local: None,
        },
        DataMutationIntent::register_existing_files(
            Some("s3://bucket/import".into()),
            Some(ConnectorAddFilesFormat::Parquet),
            ConnectorAddFilesRecursion::Fail,
        ),
    ] {
        let connector = FakeConnector::new(Mode::UnknownThenCommitted);
        let context = context();
        let deadline = context.deadline();
        let planning = context.request_scope_extension_or_insert_with(|| PlanningObservation);
        let register = matches!(intent, DataMutationIntent::RegisterExistingFiles { .. });
        let mut session = DataMutationSession::plan(
            &Resolver::new(connector.clone()),
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            intent,
            context,
        )
        .unwrap();
        assert!(connector.frozen.lock().unwrap().upgrade().is_some());
        let outcome = if register {
            session.execute_registration_once(test_registration_author())
        } else {
            session.execute_once()
        };
        assert!(connector.frozen.lock().unwrap().upgrade().is_none());
        let ResolvedDataMutation::CommitUnknown { .. } = outcome else {
            panic!("expected one unknown send");
        };
        assert!(matches!(
            session.adjudicate_once(),
            ResolvedDataMutation::KnownCommitted(_)
        ));

        let observed = connector.observed_reconcile_context.lock().unwrap();
        let observed = observed.as_ref().unwrap();
        assert_eq!(observed.deadline(), deadline);
        assert!(observed.fresh_catalog_observation_required());
        let scope = observed.request_scope_extension_or_insert_with(|| PlanningObservation);
        assert!(!Arc::ptr_eq(&planning, &scope));
        assert!(connector.frozen.lock().unwrap().upgrade().is_none());
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn negative_reconciliation_preserves_the_original_failure() {
    for mode in [
        Mode::UnknownThenNegative,
        Mode::UnknownThenReadError,
        Mode::UnknownStaysUnknown,
    ] {
        let connector = FakeConnector::new(mode);

        let mut session = DataMutationSession::plan(
            &Resolver::new(connector.clone()),
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            truncate_intent(),
            context(),
        )
        .unwrap();
        let ResolvedDataMutation::CommitUnknown { failure } = session.execute_once() else {
            panic!("unknown");
        };
        let ResolvedDataMutation::CommitUnknown { failure: original } = session.adjudicate_once()
        else {
            panic!("negative observation cannot clear Unknown");
        };
        assert!(matches!(session.phase, DataMutationSessionPhase::Terminal));
        assert_eq!(original, failure);
        assert!(connector.events.lock().unwrap().is_empty());
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn planning_failure_is_known_uncommitted_without_execute() {
    let connector = FakeConnector::new(Mode::PlanningFailure);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::KnownUncommitted {
            failure: KnownUncommittedDataMutation::Planning(_),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete
        }
    ));
    assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn metadata_failure_is_known_uncommitted_without_planning() {
    let connector = FakeConnector::new(Mode::MetadataFailure);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::KnownUncommitted {
            failure: KnownUncommittedDataMutation::Planning(_),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete
        }
    ));
    assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 0);
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn unknown_reconciles_once_without_reexecuting() {
    let connector = FakeConnector::new(Mode::UnknownThenCommitted);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::KnownCommitted(_)
    ));
    assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn connector_uncommitted_does_not_finalize_cache() {
    let connector = FakeConnector::new(Mode::Uncommitted);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::KnownUncommitted {
            failure: KnownUncommittedDataMutation::Connector(_),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete
        }
    ));
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 0);
    assert!(connector.events.lock().expect("events").is_empty());
}

#[test]
fn unresolved_unknown_is_returned_after_one_reconcile() {
    let connector = FakeConnector::new(Mode::UnknownStaysUnknown);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::CommitUnknown { .. }
    ));
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 1);
    assert!(connector.events.lock().expect("events").is_empty());
}

#[test]
fn missing_lease_is_contract_failure_before_send() {
    let catalog_name = CatalogName::parse("catalog.analytics").expect("instance");

    assert!(matches!(
        resolve_data_mutation(
            &MissingResolver,
            &catalog_name,
            ConnectorMutationOperationId::from_bytes([9; 16]),
            table(&catalog_name),
            truncate_intent(),
            context(),
        ),
        ResolvedDataMutation::ContractFailure {
            send_state: DataMutationSendState::ConfirmedNotSent,
            ..
        }
    ));
}

#[test]
fn a_receipt_for_a_different_plan_fails_after_provider_invocation() {
    let connector = FakeConnector::new(Mode::ForeignReceipt);
    assert!(
        matches!(resolve(&connector), ResolvedDataMutation::ContractFailure {
        error, send_state: DataMutationSendState::PossiblySent,
    } if error.kind() == ConnectorErrorKind::InvalidRequest)
    );
    assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(connector.reconcile_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn outer_execute_error_is_conservatively_possibly_sent() {
    let connector = FakeConnector::new(Mode::ExecuteContractFailure);

    assert!(matches!(
        resolve(&connector),
        ResolvedDataMutation::ContractFailure {
            send_state: DataMutationSendState::PossiblySent,
            ..
        }
    ));
}

use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorExecutionDistribution, ConnectorScan,
    ConnectorScanPlanning, ConnectorSplitPlanningRequest,
};
use novarocks_connector_types::{ConnectorScanHandle, LocalConnectorBinding};

impl ConnectorScanPlanning for FakeConnector {
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn begin_scan(
        &self,
        _table: &ConnectorTableHandle,
        _request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        unreachable!()
    }

    fn plan_splits(
        &self,
        _scan: &ConnectorScanHandle,
        _request: ConnectorSplitPlanningRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorSplitPlanningResult, ConnectorError>
    {
        unreachable!()
    }
}

impl ConnectorExecutionDistribution for FakeConnector {
    fn declaration(
        &self,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        LocalConnectorBinding::try_new(
            self.descriptor.connector_name.clone(),
            self.descriptor.catalog_name.as_str(),
            self.key.incarnation.to_bytes(),
            "default",
        )
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string()))
    }
}

#[test]
fn truncate_plans_and_executes_on_the_generation_that_passed_protection() {
    use novarocks_catalog::{
        ConnectorControlHost,
        test_support::{register_binding, retire_current},
    };
    use novarocks_connector_api::connector::ConnectorControlBinding;
    let host = ConnectorControlHost::new();
    let original = FakeConnector::new(Mode::Committed);
    let replacement = FakeConnector::generation(Mode::Committed, 9);
    let catalog = &original.descriptor.catalog_name;
    let register = |connector: &Arc<FakeConnector>| {
        register_binding(
            &host,
            ConnectorControlBinding::try_new_with_data_mutation(
                connector.descriptor.clone(),
                connector.key.incarnation,
                connector.control_runtime_id,
                connector.clone(),
                connector.clone(),
                connector.clone(),
                None,
                Some(connector.clone()),
            )
            .unwrap(),
        )
        .unwrap();
    };
    register(&original);
    let lease = crate::execution::truncate::guarded_truncate_lease(&host, catalog, |pin| {
        assert_eq!(pin.control_runtime_id(), original.control_runtime_id);
        retire_current(&host, catalog).unwrap();
        register(&replacement);
        assert_eq!(
            host.acquire_current_data_mutation(catalog)
                .unwrap()
                .control_runtime_id(),
            replacement.control_runtime_id
        );
        Ok(())
    })
    .expect("guarded lease");
    let mut session = DataMutationSession::plan_on_session(
        lease,
        ConnectorMutationOperationId::from_bytes([9; 16]),
        table(catalog),
        truncate_intent(),
        context(),
    )
    .expect("plan");
    assert!(matches!(
        session.execute_once(),
        ResolvedDataMutation::KnownCommitted(_)
    ));
    for (connector, count) in [(original, 1), (replacement, 0)] {
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), count);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), count);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), count);
    }
}
