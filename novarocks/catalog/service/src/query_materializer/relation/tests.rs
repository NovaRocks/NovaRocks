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

use crate::test_support::ObservedCatalogAdmission;

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct RefusingLoader {
    calls: Arc<AtomicUsize>,
    error: CatalogResolutionError,
}
impl QueryTableBindingLoader for RefusingLoader {
    fn prepare_relation_async<'a>(
        &'a self,
        _: &'a CatalogRelationNeed,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = CatalogResolutionResult<ConnectorQueryRelationMaterialization>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Err(self.error.clone())
        })
    }
    fn load_strict_base_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("ordinary relation facts must not use the table-only loader")
    }
    fn load_metadata_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: novarocks_sql::planning::catalog::MetadataTableKind,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("ordinary relation facts must not use a metadata alias")
    }
}

fn query_source(
    sql: &str,
    catalog: Option<&str>,
    database: &str,
) -> (
    novarocks_sql_parser::ast::Query,
    novarocks_sql::compiler::SqlCapturedCatalogPreparation,
) {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let source = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        catalog,
        database,
        novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    (query.clone(), source)
}

fn assert_missing_reaches_original_analysis(
    query: novarocks_sql_parser::ast::Query,
    source: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
    fact: CatalogRelationFact,
    database: &str,
    kind: novarocks_sql::analyze_error::AnalyzeErrorKind,
    message: &str,
    start: usize,
) {
    use novarocks_sql::compiler::{
        SqlAnalyzeRequest, SqlCompileControl, SqlCompileIntent, SqlCompiler,
        SqlPlanningEnvironment, SqlSessionContext, SqlStatementInput,
    };
    let source = source
        .continue_catalog(vec![fact].into_boxed_slice())
        .unwrap();
    assert!(source.needs().is_empty());
    let catalog = source.capture(&[]).unwrap();
    let sealed = novarocks_functions::testkit::installed_bundles(&[
        &novarocks_functions::testkit::TextIdentity,
    ]);
    let result = SqlCompiler::analyze(SqlAnalyzeRequest::new(
        SqlStatementInput::parsed_query(Box::new(query)),
        SqlCompileIntent::AnalyzeOnly,
        SqlSessionContext {
            current_catalog: None,
            current_database: database.into(),
            optimizer_settings: Default::default(),
            sql_semantics: Default::default(),
        },
        SqlPlanningEnvironment::NotApplicable,
        &catalog,
        sealed.metadata(),
        sealed.clone(),
        None,
        novarocks_query::preparation::test_constant_policy(),
        SqlCompileControl::unbounded(),
    ));
    let Err(SqlCompileError::Analyze(error)) = result else {
        panic!("the original SQL analyzer must author the missing relation error")
    };
    assert_eq!(error.kind(), kind);
    assert_eq!(error.message(), message);
    assert_eq!(error.span().unwrap().start(), start);
}

#[tokio::test]
async fn initial_absent_catalog_answers_the_exact_need_without_entering_a_connector() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let application = ObservedCatalogAdmission {
        answers: vec![crate::CatalogAdmission::Absent],
        calls: AtomicUsize::new(0),
    };
    let materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        bindings.clone(),
        Box::new(RefusingLoader {
            calls: calls.clone(),
            error: CatalogResolutionError::failed("Connector must not observe an absent catalog"),
        }),
    )
    .with_catalog_application(Some(&application));
    let (query, source) = query_source("SELECT id FROM ice.db.orders", Some("ice"), "db");
    let [need] = source.needs() else {
        panic!("one real SQL relation need")
    };
    let fact = materializer
        .resolve_relation_fact_async(need)
        .await
        .unwrap();
    assert_eq!(fact.id(), need.id());
    assert_eq!(fact.relation(), need.relation());
    assert!(matches!(
        fact.outcome(),
        novarocks_sql::compiler::CatalogRelationOutcome::Missing {
            kind: CatalogRelationMissingKind::Catalog,
            reason,
        }
            if reason.contains("unknown catalog `ice`")
    ));
    assert_eq!(application.calls.load(Ordering::Relaxed), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(bindings.captured_bindings().is_empty());
    assert_missing_reaches_original_analysis(
        query,
        source,
        fact,
        "db",
        novarocks_sql::analyze_error::AnalyzeErrorKind::TableReferenceCatalogNotFound,
        "Catalog 'ice' not found",
        "SELECT id FROM ".len(),
    );
}

#[tokio::test]
async fn unavailable_catalog_is_a_typed_source_and_never_a_missing_fact() {
    let service = crate::query_catalog::new_query_catalog_service();
    let calls = Arc::new(AtomicUsize::new(0));
    let application = ObservedCatalogAdmission {
        answers: vec![crate::CatalogAdmission::Unavailable {
            reason: "original unavailable projection".into(),
        }],
        calls: AtomicUsize::new(0),
    };
    let materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        Arc::new(QueryTableBindingStore::try_new().unwrap()),
        Box::new(RefusingLoader {
            calls: calls.clone(),
            error: CatalogResolutionError::failed(
                "Connector must not observe an unavailable catalog",
            ),
        }),
    )
    .with_catalog_application(Some(&application));
    let need = orders_need("SELECT x FROM ice.db.orders");
    let result = materializer.resolve_relation_fact_async(&need).await;
    let Err(SqlCompileError::CompilationSource(source)) = result else {
        panic!("unavailable admission must retain the original typed source")
    };
    let original = source
        .downcast_ref::<crate::CatalogApplicationError>()
        .unwrap();
    assert_eq!(
        original.kind(),
        crate::CatalogApplicationErrorKind::Unavailable
    );
    assert!(
        original
            .to_string()
            .contains("original unavailable projection")
    );
    assert_eq!(application.calls.load(Ordering::Relaxed), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn post_observation_absence_or_unavailability_keeps_the_original_admission_failure() {
    use crate::{CatalogAdmission, CatalogRuntimeObservation};
    use novarocks_failure_types::FailureProjection;
    let id = novarocks_connector_types::CatalogName::parse("ice").unwrap();
    for answer in [
        CatalogAdmission::Absent,
        CatalogAdmission::Unavailable {
            reason: "original projection changed".into(),
        },
    ] {
        let expected = answer.clone().require_ready(&id).unwrap_err();
        let observation = CatalogRuntimeObservation {
            source_entry_id: uuid::Uuid::from_u128(1),
            catalog_name: id.clone(),
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            generation: 7,
        };
        let application = ObservedCatalogAdmission {
            answers: vec![CatalogAdmission::Ready(observation.clone()), answer],
            calls: AtomicUsize::new(0),
        };
        let service = crate::query_catalog::new_query_catalog_service();
        let calls = Arc::new(AtomicUsize::new(0));
        let materializer = CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            Arc::new(QueryTableBindingStore::try_new().unwrap()),
            Box::new(RefusingLoader {
                calls: calls.clone(),
                error: CatalogResolutionError::failed("this fixture only observes admission"),
            }),
        )
        .with_catalog_application(Some(&application));
        let admitted = materializer.require_catalog_admission("ice").unwrap();
        assert_eq!(admitted.as_ref(), Some(&observation));
        assert_eq!(application.calls.load(Ordering::Relaxed), 1);
        let error = materializer
            .verify_catalog_admission("ice", admitted.as_ref())
            .unwrap_err();
        let compile = error.clone().into_compile();
        assert_eq!(compile, error.into_compile());
        let SqlCompileError::CompilationSource(source) = compile else {
            panic!("the later absence is an original failure, not a missing relation")
        };
        assert_eq!(source.failure_fact(), expected.failure_fact());
        assert_eq!(
            source.downcast_ref::<crate::CatalogApplicationError>(),
            Some(&expected)
        );
        assert_eq!(application.calls.load(Ordering::Relaxed), 2);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn empty_local_view_snapshot_keeps_the_local_probe_missing_fact() {
    use novarocks_query::view::ViewService;
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let application = ObservedCatalogAdmission {
        answers: Vec::new(),
        calls: AtomicUsize::new(0),
    };
    let views = novarocks_query::view::QueryViewService::new();
    let materializer = CatalogServiceMaterializer::new(
        None,
        &service,
        bindings.clone(),
        Box::new(RefusingLoader {
            calls: calls.clone(),
            error: CatalogResolutionError::failed("local absence cannot acquire a Connector"),
        }),
    )
    .with_catalog_application(Some(&application))
    .with_local_views(views.catalog_snapshot().unwrap());
    let database = novarocks_catalog_types::naming::DEFAULT_DATABASE;
    let (query, source) = query_source("SELECT * FROM local_probe", None, database);
    let fact = materializer
        .resolve_relation_fact_async(&source.needs()[0])
        .await
        .unwrap();
    assert!(matches!(
        fact.outcome(),
        novarocks_sql::compiler::CatalogRelationOutcome::Missing {
            kind: CatalogRelationMissingKind::Table,
            reason,
        }
            if reason.contains("local_probe")
    ));
    assert_eq!(application.calls.load(Ordering::Relaxed), 0);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(bindings.captured_bindings().is_empty());
    assert_missing_reaches_original_analysis(
        query,
        source,
        fact,
        database,
        novarocks_sql::analyze_error::AnalyzeErrorKind::TableReferenceNotFound,
        &format!("Table 'default_catalog.{database}.local_probe' does not exist"),
        "SELECT * FROM ".len(),
    );
    let (query, source) = query_source(
        "SELECT * FROM default_catalog.absent.local_probe",
        None,
        database,
    );
    let fact = materializer
        .resolve_relation_fact_async(&source.needs()[0])
        .await
        .unwrap();
    assert_missing_reaches_original_analysis(
        query,
        source,
        fact,
        database,
        novarocks_sql::analyze_error::AnalyzeErrorKind::TableReferenceSchemaNotFound,
        "Schema 'absent' does not exist",
        "SELECT * FROM ".len(),
    );
}

fn orders_need(sql: &str) -> CatalogRelationNeed {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let source = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        Some("ice"),
        "db",
        novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    source
        .needs()
        .iter()
        .find(|need| need.relation().table == "orders")
        .unwrap()
        .clone()
}

#[test]
fn timestamp_reselection_preserves_the_first_switch_within_a_millisecond() {
    use crate::query_catalog::relation::project_reference;
    use novarocks_connector_types::{ConnectorReadReferenceFacts, ConnectorReadSnapshotLogEntry};
    use novarocks_sql::compiler::CatalogTimeTravelResolution;
    use novarocks_sql::planning::catalog::SqlMvReadChoice;

    let need = novarocks_sql::compiler::fixtures::evaluated_timestamp(
        orders_need(
            "SELECT x FROM ice.db.orders FOR TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:02 UTC'",
        ),
        2000,
    );
    for (switches, expected) in [(vec![105, 102], 105), (vec![101, 102, 101], 101)] {
        let references = ConnectorReadReferenceFacts::try_new(
            vec![101, 102, 105],
            switches
                .into_iter()
                .map(|snapshot_id| ConnectorReadSnapshotLogEntry {
                    timestamp_millis: 2000,
                    snapshot_id,
                })
                .chain([ConnectorReadSnapshotLogEntry {
                    timestamp_millis: 3000,
                    snapshot_id: 105,
                }])
                .collect(),
            vec![],
            Some(105),
        )
        .unwrap();
        let CatalogTimeTravelResolution::Selected(selection) =
            project_reference(&need, &references).unwrap()
        else {
            panic!("timestamp must resolve on the observed history");
        };
        assert_eq!(selection.snapshot_id(), expected);
        assert_eq!(
            selection.choice().unwrap(),
            SqlMvReadChoice::TimestampMillis(2000)
        );
    }
}

#[tokio::test]
async fn sealed_statement_cannot_load_an_unobserved_original_by_name() {
    let bindings = QueryTableBindingStore::try_new().unwrap();
    bindings.seal_catalog_observations().await;
    let key = QueryTableBindingKey::strict_base("ice", "db", "orders");
    let context = crate::test_support::test_request_context();
    assert!(
        crate::query_catalog::relation::held_table_observation(&bindings, &key, &context)
            .await
            .is_err()
    );
    assert!(bindings.captured_bindings().is_empty());
}

#[tokio::test]
async fn the_original_statement_retries_typed_control_failures_across_materializer_rounds() {
    use novarocks_scalar_types::{
        CompileControlError, owned_resources::layout::LayoutResourceError,
    };
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let failure = CatalogResolutionError::from_connector(
        novarocks_connector_types::ConnectorError::compile_interruption(
            CompileControlError::from_domain(LayoutResourceError::SourceModel),
        ),
    );
    let expected = failure.clone().into_compile();
    for (round, sql) in [
        "SELECT x FROM ice.db.orders",
        "SELECT b.x FROM ice.db.another a JOIN ice.db.orders b ON 1=1",
    ]
    .iter()
    .enumerate()
    {
        let materializer = CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            bindings.clone(),
            Box::new(RefusingLoader {
                calls: calls.clone(),
                error: failure.clone(),
            }),
        );
        let need = orders_need(sql);
        assert_eq!(need.id().get(), round as u32);
        let actual = if round == 0 {
            materializer.resolve_relation_fact(&need)
        } else {
            materializer.resolve_relation_fact_async(&need).await
        };
        assert_eq!(actual.unwrap_err(), expected);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert!(bindings.captured_bindings().is_empty());
}

#[tokio::test]
async fn a_missing_relation_reanswers_each_exact_need_without_publishing_a_scan_token() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    for sql in [
        "SELECT x FROM ice.db.orders",
        "SELECT b.x FROM ice.db.another a JOIN ice.db.orders b ON 1=1",
    ] {
        let materializer = CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            bindings.clone(),
            Box::new(RefusingLoader {
                calls: calls.clone(),
                error: CatalogResolutionError::missing("absent original relation"),
            }),
        );
        let need = orders_need(sql);
        let fact = materializer
            .resolve_relation_fact_async(&need)
            .await
            .unwrap();
        assert_eq!(fact.id(), need.id());
        assert!(matches!(
            fact.outcome(),
            novarocks_sql::compiler::CatalogRelationOutcome::Missing { .. }
        ));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(bindings.captured_bindings().is_empty());
}

#[test]
fn a_sealed_statement_cannot_observe_an_unknown_view_without_a_scan_token() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    bindings.seal_for_topology_replan();
    let calls = Arc::new(AtomicUsize::new(0));
    let materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        bindings,
        Box::new(RefusingLoader {
            calls: calls.clone(),
            error: CatalogResolutionError::missing("must not load"),
        }),
    );
    assert!(
        materializer
            .resolve_relation_fact(&orders_need("SELECT x FROM ice.db.orders"))
            .is_err()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn native_historical_selection_preserves_numeric_tags_and_rejects_snapshot_substitution() {
    use novarocks_sql::{
        compiler::CatalogTimeTravelResolution as Result,
        planning::catalog::SqlMvReadChoice as Choice,
    };
    let tag = orders_need("SELECT x FROM ice.db.orders FOR VERSION AS OF '17'");
    let Result::Selected(facts) = tag.resolve_native_history(Some(4)).unwrap() else {
        panic!()
    };
    assert_eq!(facts.snapshot_id(), 4);
    assert_eq!(facts.choice().unwrap(), Choice::Tag("17".into()));
    let snapshot = orders_need("SELECT x FROM ice.db.orders FOR VERSION AS OF 17");
    assert!(matches!(
        snapshot.resolve_native_history(Some(4)).unwrap(),
        Result::Rejected(_)
    ));
    assert!(matches!(
        tag.resolve_native_history(None).unwrap(),
        Result::Rejected(_)
    ));
    let instant = novarocks_sql::compiler::fixtures::evaluated_timestamp(
        orders_need(
            "SELECT x FROM ice.db.orders FOR TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:02 UTC'",
        ),
        2000,
    );
    let Result::Selected(facts) = instant.resolve_native_history(Some(4)).unwrap() else {
        panic!()
    };
    assert_eq!(facts.choice().unwrap(), Choice::TimestampMillis(2000));
}
