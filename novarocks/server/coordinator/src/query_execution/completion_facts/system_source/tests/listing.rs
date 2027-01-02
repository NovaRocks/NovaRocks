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

//! These tests migrate the real view-listing cancellation and CPU-footer
//! contracts to the system-table Source. Only generation selection is seeded:
//! the original typed pin, connector API, I/O admission, metadata CPU and close
//! are production implementations. Statement verdict selection is tested by
//! the completion owner, independently of these raw Source outcomes.
use super::*;
use crate::catalog_application::listing::{FailurePoint, ListingFixture, ListingMetadataGate};
use crate::query_execution::internal_result_cpu::InternalResultCpuOwner;
use novarocks_failure_types::FailureProjection;
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::test_support::AdmittedQuery;
use novarocks_query::{cancellation::QueryCancellationView, cpu::CoordinatorCpuExecutorConfig};
use novarocks_query_admission::{AdmissionConfig, CancellationReason};
use novarocks_query_results::{ResultWindowClass, ResultWindowGrant};
use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};

struct Fixture {
    source: Option<Arc<CoordinatorSystemTableFacts>>,
    cpu: InternalResultCpuOwner,
    physical: crate::task_execution::blocking_io::tests::OriginalExecutorsFixture,
    control: StatementService,
    root: AdmittedQuery,
    window: Option<ResultWindowGrant>,
}
impl Fixture {
    async fn new(connector: &ListingFixture, class: ResultWindowClass) -> Self {
        Self::new_in(
            connector,
            class,
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
            Duration::from_secs(5),
        )
        .await
    }
    async fn new_in(
        connector: &ListingFixture,
        class: ResultWindowClass,
        registry: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        compile_duration: Duration,
    ) -> Self {
        let pin = novarocks_catalog::connector::metadata_binding_typed(
            connector.registry.as_ref(),
            "catalog",
        )
        .unwrap();
        Self::new_with_pin(pin, class, registry, compile_duration).await
    }
    async fn new_with_pin(
        pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
        class: ResultWindowClass,
        registry: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        compile_duration: Duration,
    ) -> Self {
        Self::with_root_deadline(pin, class, registry, compile_duration, None).await
    }
    async fn with_root_deadline(
        pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
        class: ResultWindowClass,
        registry: Arc<novarocks_query::system_tables::SystemTableRegistry>,
        compile_duration: Duration,
        root_deadline: Option<Instant>,
    ) -> Self {
        let catalog = pin.binding().descriptor().catalog_name.as_str().to_owned();
        let mut control = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 8,
                ..AdmissionConfig::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();

        let cpu = InternalResultCpuOwner::try_new(
            CoordinatorCpuExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
            &mut control,
        )
        .unwrap();
        let (physical, blocking) = crate::task_execution::blocking_io::tests::original_executors(
            tokio::runtime::Handle::current(),
        );
        blocking
            .install_connector_creator_cpu(cpu.runtime())
            .unwrap();
        control.admission.open();
        let (root, window) = control.test_admit(Some(class), root_deadline.map(Into::into));
        let window = window.unwrap_or_else(|| root.statement.results().internal());
        let scope = root.statement.clone();
        let io = crate::query_execution::maintenance::io_admission::MetadataIoAdmission::for_original_source(&root.statement, Vec::new()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                if io.poll_progress(&root.statement, cx).unwrap() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        let context = crate::connector::test_request_context().with_io_admission(io.clone());
        let cancellation = QueryCancellationView::governed(scope.cancellation(), Some(1000));
        let compile = novarocks_sql::compiler::SqlCompileControl::new(
            Some(Instant::now() + compile_duration),
            novarocks_query::preparation::planning::sql_cancellation_observation(
                cancellation.clone(),
            ),
        );
        let capacity = QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap();
        let scope = StatementFactScope::binding_only(
            &Default::default(),
            Arc::new(QueryTableBindingStore::try_new().unwrap()),
            context.clone(),
            Some(&catalog),
            &scope,
            capacity,
        )
        .unwrap()
        .with_snapshot_planning(
            compile,
            cancellation,
            CoordinatorPlanningCpuSource::new(physical.dispatcher()),
        );
        let source =
            super::source_in_registry(physical.dispatcher(), blocking, scope, registry).await;
        let pin = Arc::new(PinnedCatalogListing::new(pin, context).unwrap());
        source.test_state().pins.insert(catalog, pin);
        Self {
            source: Some(source),
            cpu,
            physical,
            control,
            root,
            window: Some(window),
        }
    }
    fn source(&self) -> Arc<CoordinatorSystemTableFacts> {
        self.source.as_ref().unwrap().clone()
    }
    async fn retire_source(&mut self) {
        let Some(source) = self.source.take() else {
            return;
        };
        tokio::time::timeout(Duration::from_secs(5), source.close())
            .await
            .unwrap()
            .unwrap();
        if let Some(cpu) = source
            .scope
            .planning
            .as_ref()
            .and_then(|planning| planning.cpu.as_ref())
        {
            tokio::time::timeout(Duration::from_secs(5), cpu.close())
                .await
                .unwrap()
                .unwrap();
        }
        drop(source);
    }
    async fn finish(mut self) {
        self.retire_source().await;
        drop(self.window.take());
        assert_eq!(
            self.control.results.snapshot().held_positions,
            [0; 4],
            "all original aliases retired after actual close"
        );
        self.root.statement.settle();

        self.cpu
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        self.physical.shutdown().await;
        drop(self.control);
    }
}
fn assert_original_error(
    response: Response<InventoryRow>,
    kind: ConnectorErrorKind,
    connector: &ListingFixture,
) {
    let Response::MetadataNames(Err(SystemTableError::Connector(error))) = response else {
        panic!("same original listing error")
    };
    assert_eq!(error.kind(), kind);
    assert_eq!(error.to_string(), connector.expected_error());
    let SqlCompileError::CompilationSource(cause) = sql_error(error.into()) else {
        panic!("typed compile cause")
    };
    assert_eq!(
        cause.failure_fact(),
        novarocks_failure_types::FailureProjection::failure_fact(&kind)
    );
}

#[tokio::test]
async fn broad_listing_charges_fe_names_until_the_original_observation_retires() {
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    let source = fixture.source();
    let context = source.scope.access.connector_context();
    let window = fixture.window.as_ref().unwrap().retain_alias();
    let schema_bytes = (2 * size_of::<String>() + "a".len() + "b".len()) as u64;
    let table_bytes = (size_of::<String>() + "existing_table".len()) as u64;
    let schemas = source.schema_names("catalog", context).await.unwrap();
    assert_eq!(&*schemas, ["a", "b"]);
    assert_eq!(window.retained_payload_bytes(), schema_bytes);
    let tables = source
        .table_names("catalog", &schemas[0], context)
        .await
        .unwrap();
    assert_eq!(&*tables, ["existing_table"]);
    assert_eq!(window.retained_payload_bytes(), schema_bytes + table_bytes);
    assert_eq!(connector.calls(), ["namespaces", "tables:a"]);
    drop(tables);
    assert_eq!(window.retained_payload_bytes(), schema_bytes);
    drop(schemas);
    assert_eq!(window.retained_payload_bytes(), 0);
    drop(window);
    drop(source);
    fixture.finish().await;
}

#[tokio::test]
async fn cancelled_listing_borrow_and_close_retain_the_original_raw_outcome() {
    for class in [ResultWindowClass::Client, ResultWindowClass::Local] {
        let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Cancelled);
        let gate = Arc::new(tokio::sync::Notify::new());
        connector.hold_views(gate.clone());
        let fixture = Fixture::new(&connector, class).await;
        let source = fixture.source();
        let mut borrowed =
            Box::pin(source.view_names("catalog", "db", source.scope.access.connector_context()));
        assert!(futures::poll!(borrowed.as_mut()).is_pending());
        assert_eq!(connector.calls(), ["views-start"]);
        drop(borrowed);
        fixture
            .root
            .statement
            .cancel(CancellationReason::ExplicitKill {
                requester_session: 23,
            });
        let mut close = Box::pin(source.close());
        assert!(
            futures::poll!(close.as_mut()).is_pending(),
            "Root stop cannot manufacture connector exit"
        );
        drop(close);
        assert!(source.test_state().future.is_some());
        assert!(!source.test_state().joined);
        assert!(source.local_health_failure().is_none());
        gate.notify_one();
        assert_original_error(
            source.test_receive().await,
            ConnectorErrorKind::Cancelled,
            &connector,
        );
        assert_eq!(connector.calls(), ["views-start", "views"]);
        drop(source);
        fixture.finish().await;
    }
}

#[tokio::test]
async fn same_poll_root_stop_does_not_reclassify_the_raw_listing_error() {
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::CorruptData);
    let gate = Arc::new(tokio::sync::Notify::new());
    connector.hold_views(gate.clone());
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    connector.stop_inside_view_poll(fixture.root.statement.clone());
    let source = fixture.source();
    let mut borrowed =
        Box::pin(source.view_names("catalog", "db", source.scope.access.connector_context()));
    assert!(futures::poll!(borrowed.as_mut()).is_pending());
    drop(borrowed);
    gate.notify_one();
    assert_original_error(
        source.test_receive().await,
        ConnectorErrorKind::CorruptData,
        &connector,
    );
    assert!(
        fixture
            .root
            .statement
            .clone()
            .cancellation()
            .reason()
            .is_some()
    );
    drop(source);
    fixture.finish().await;
}

#[tokio::test]
async fn original_metadata_cpu_footer_precedes_source_close_and_window_retirement() {
    struct Release(Arc<ListingMetadataGate>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::CorruptData);
    let gate = Arc::new(ListingMetadataGate::default());
    connector.hold_metadata_cpu(gate.clone());
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    let _release_on_panic = Release(gate.clone());
    let source = fixture.source();
    {
        let pin = source.pin("catalog").unwrap();
        let original = source.metadata_cpu("catalog", &pin).unwrap();
        let alias = source.metadata_cpu("catalog", &pin).unwrap();
        assert!(Arc::ptr_eq(&original, &alias));
    }
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        source.view_names("catalog", "db", source.scope.access.connector_context()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(error, SystemTableError::Connector(ref error) if error.kind() == ConnectorErrorKind::CorruptData)
    );
    assert!(
        connector
            .calls()
            .iter()
            .any(|call| call == "metadata-start")
    );
    let mut close = Box::pin(source.close());
    assert!(
        futures::poll!(close.as_mut()).is_pending(),
        "returned Connector error does not prove actual CPU exit"
    );
    drop(close);
    assert!(!source.test_state().ports.is_empty());
    assert!(!source.test_state().pins.is_empty());
    assert_eq!(
        fixture
            .control
            .results
            .snapshot()
            .held_positions
            .iter()
            .sum::<usize>(),
        1
    );
    fixture
        .root
        .statement
        .cancel(CancellationReason::ExplicitKill {
            requester_session: 29,
        });
    let mut close = Box::pin(source.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    assert!(source.local_health_failure().is_none());
    gate.release();
    tokio::time::timeout(Duration::from_secs(5), source.close())
        .await
        .unwrap()
        .unwrap();
    assert!(source.test_state().ports.is_empty());
    assert!(source.test_state().pins.is_empty());
    drop(source);
    fixture.finish().await;
}

mod completion;

mod scale;

mod dml;

mod current;

#[tokio::test]
async fn actual_root_deadline_does_not_release_a_held_snapshot_listing() {
    for class in [ResultWindowClass::Client, ResultWindowClass::Local] {
        let connector =
            ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::DeadlineExceeded);
        let gate = Arc::new(tokio::sync::Notify::new());
        connector.hold_views(gate.clone());
        let pin = novarocks_catalog::connector::metadata_binding_typed(
            connector.registry.as_ref(),
            "catalog",
        )
        .unwrap();
        let fixture = Fixture::with_root_deadline(
            pin,
            class,
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
            Duration::from_secs(5),
            Some(Instant::now() + Duration::from_secs(1)),
        )
        .await;
        let source = fixture.source();
        let mut borrowed =
            Box::pin(source.view_names("catalog", "db", source.scope.access.connector_context()));
        assert!(futures::poll!(borrowed.as_mut()).is_pending());
        drop(borrowed);
        let deadline = fixture
            .root
            .statement
            .clone()
            .cancellation()
            .deadline()
            .unwrap();
        tokio::time::sleep_until(deadline).await;
        assert!(fixture.root.statement.clone().check().is_err());
        assert!(matches!(
            fixture.root.statement.clone().cancellation().reason(),
            Some(CancellationReason::DeadlineExceeded)
        ));
        let mut close = Box::pin(source.close());
        assert!(futures::poll!(close.as_mut()).is_pending());
        drop(close);
        assert!(!source.test_state().joined);
        assert!(source.local_health_failure().is_none());
        gate.notify_one();
        assert_original_error(
            source.test_receive().await,
            ConnectorErrorKind::DeadlineExceeded,
            &connector,
        );
        drop(source);
        fixture.finish().await;
    }
}
#[tokio::test]
async fn stabilized_listing_errors_keep_their_original_cause_after_a_late_root_stop() {
    for kind in [
        ConnectorErrorKind::CorruptData,
        ConnectorErrorKind::ResourceExhausted,
        ConnectorErrorKind::Cancelled,
    ] {
        for late_root in [false, true] {
            let connector = ListingFixture::new(FailurePoint::Views, kind);
            let gate = Arc::new(tokio::sync::Notify::new());
            connector.hold_views(gate.clone());
            let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
            let source = fixture.source();
            let mut borrowed = Box::pin(source.view_names(
                "catalog",
                "db",
                source.scope.access.connector_context(),
            ));
            assert!(futures::poll!(borrowed.as_mut()).is_pending());
            drop(borrowed);
            gate.notify_one();
            std::future::poll_fn(|cx| source.test_progress(cx)).await;
            assert!(source.test_state().response.is_some());
            if late_root {
                fixture
                    .root
                    .statement
                    .cancel(CancellationReason::DeadlineExceeded);
            }
            assert_original_error(source.test_receive().await, kind, &connector);
            assert!(source.local_health_failure().is_none());
            assert_eq!(connector.calls(), ["views-start", "views"]);
            drop(source);
            fixture.finish().await;
        }
    }
}

#[tokio::test]
async fn original_listing_port_keeps_each_connector_error_fact_and_detail() {
    // Unsupported remains the raw port outcome; the information-schema
    // connector separately interprets view-listing Unsupported as no view rows.
    for kind in crate::catalog_application::listing::error_kinds() {
        let connector = ListingFixture::new(FailurePoint::Views, kind);
        let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
        let source = fixture.source();
        let error = source
            .view_names("catalog", "db", source.scope.access.connector_context())
            .await
            .unwrap_err();
        let SystemTableError::Connector(error) = error else {
            panic!("original connector error")
        };
        assert_eq!(error.kind(), kind);
        assert_eq!(error.to_string(), connector.expected_error());
        let SqlCompileError::CompilationSource(cause) = sql_error(error.clone().into()) else {
            panic!("original domain source")
        };
        assert_eq!(cause.downcast_ref::<ConnectorError>(), Some(&error));
        assert_eq!(cause.failure_fact(), kind.failure_fact());
        assert_eq!(cause.detail(), connector.expected_error());
        assert_eq!(connector.calls(), ["views"]);
        drop(cause);
        drop(error);
        drop(source);
        fixture.finish().await;
    }
}

#[tokio::test]
async fn show_columns_restores_the_original_table_failure_before_sql_projection() {
    use crate::query::compiler::CoordinatorQueryCompilerError;
    use novarocks_connector_api::connector::{
        DiscoveryTableColumnsStage as Stage, DiscoveryTableColumnsUnavailable as Unavailable,
    };
    use novarocks_connector_types::ConnectorTableFormatVersionUnsupported;
    use novarocks_query::session_error::QueryServiceError;
    use novarocks_scalar_types::CompileControlError;

    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    let source = fixture.source();
    let version = ConnectorTableFormatVersionUnsupported(12);
    let load = ConnectorError::from_domain(ConnectorErrorKind::Unavailable, version);
    for (stage, original) in [
        (Stage::Load, load),
        (
            Stage::Columns,
            ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "declaration limit"),
        ),
        (
            Stage::Columns,
            ConnectorError::new(ConnectorErrorKind::CorruptData, "invalid declaration"),
        ),
    ] {
        let original = original
            .with_public_failure_detail()
            .map_message(|detail| format!("private observation: {detail}"))
            .with_cleanup_context("private cleanup");
        connector.set_table_observation(Err(Unavailable::report(stage, original.clone())));
        let failure = source
            .statement_show()
            .discover_show_columns("catalog", "a", "existing_table")
            .await
            .unwrap_err();
        let CoordinatorQueryCompilerError::Source(cause) = failure else {
            panic!("expected original table metadata error")
        };
        assert_eq!(cause.failure_fact(), original.failure_fact());
        if stage == Stage::Load {
            assert_eq!(
                cause.downcast_ref::<ConnectorTableFormatVersionUnsupported>(),
                Some(&version)
            );
        } else {
            let restored = cause.downcast_ref::<ConnectorError>().unwrap();
            assert_eq!(restored, &original);
            assert!(restored.public_failure_detail().is_some());
        }
        let service = QueryServiceError::from_compile_control(CompileControlError::Source(cause));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            original.failure_fact()
        );
        assert!(!service.message().contains("private"));
        assert!(service.user_error().is_some());
    }
    assert_eq!(connector.calls(), ["columns:existing_table"; 3]);
    drop(source);
    fixture.finish().await;
}

#[tokio::test]
async fn original_table_discovery_separates_missing_identity_mismatch_and_credential_failure() {
    use novarocks_connector_api::connector::DiscoveryTableColumnsUnavailable;
    let connector = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new(&connector, ResultWindowClass::Client).await;
    let source = fixture.source();
    let observe = || {
        source.discover_relation(
            "catalog",
            "a",
            "existing_table",
            Some(DiscoveryRelationKind::Table),
            DiscoveryProjection {
                columns: Some(Default::default()),
                view_definition: false,
            },
        )
    };
    connector.set_table_observation(Err(ConnectorError::new(
        ConnectorErrorKind::NotFound,
        "missing table",
    )));
    assert!(observe().await.unwrap().is_none());

    connector.set_table_observation(Ok(DiscoveredRelation {
        connector_column_source: None,
        identity: ConnectorTableIdentity {
            catalog_name: CatalogName::try_from_canonical("catalog").unwrap(),
            namespace: "a".into(),
            table: "other_table".into(),
        },
        kind: DiscoveryRelationKind::Table,
        columns: vec![],
        view_definition: None,
        version: None,
        retention: novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    }));
    let SystemTableError::Connector(error) = observe().await.unwrap_err() else {
        panic!("expected identity mismatch")
    };
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    assert_eq!(DiscoveryTableColumnsUnavailable::stage(&error), None);

    let credential = ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "missing delegated credentials",
    );
    connector.set_table_observation(Err(credential.clone()));
    assert_eq!(
        observe().await.unwrap_err(),
        SystemTableError::Connector(credential)
    );
    assert_eq!(connector.calls(), ["columns:existing_table"; 3]);
    drop(source);
    fixture.finish().await;
}
