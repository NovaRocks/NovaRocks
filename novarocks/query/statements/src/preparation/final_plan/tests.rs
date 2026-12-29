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

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::cancellation::deadlines::StatementService;
use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use novarocks_query_admission::AdmissionConfig;
use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, ExplainLevel, SessionOptimizerSettings, SqlCompileControl,
    SqlCompileIntent, SqlFinalPlanCompileRequest, SqlPlanningEnvironment, SqlSessionContext,
    SqlStatementInput,
};

use super::*;

#[test]
fn compiler_control_errors_keep_their_completion_category() {
    use novarocks_sql::compiler::SqlCompileError;
    assert!(matches!(
        compiler_error(SqlCompileError::Cancelled),
        FinalPlanCompletionError::Cancelled { .. }
    ));
    assert_eq!(
        compiler_error(SqlCompileError::DeadlineExceeded),
        FinalPlanCompletionError::DeadlineExceeded
    );
    assert_eq!(
        compiler_error(SqlCompileError::ResourceExhausted),
        FinalPlanCompletionError::ResourceExhausted
    );
}

#[test]
fn actual_constant_limit_keeps_the_same_source_through_completion() {
    use arrow::array::{Array, Int64Array};
    use arrow::datatypes::{DataType, Field};
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, domain};
    use novarocks_physical_plan::{ConstantError, ConstantPool, ValueType};
    use novarocks_sql::compiler::{SqlCompileError, SqlCompileProgressError};
    let source = ConstantPool::try_new(
        Arc::new(Field::new("value", DataType::Int64, false)),
        ValueType::new(DataType::Int64, false),
        Int64Array::from(vec![1, 2]).to_data(),
        novarocks_constant_types::ConstantValidation::bounded(
            novarocks_constant_types::ConstantPolicy {
                max_rows: 1,
                max_array_nodes: 8,
                max_logical_elements: 8,
                max_retained_buffer_bytes: 4096,
                max_type_depth: 8,
                max_type_nodes: 8,
                max_dictionary_depth: 8,
                max_metadata_bytes: 32768,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
        novarocks_scalar_types::CompilePhase::Validate,
        &SqlCompileControl::unbounded(),
    )
    .unwrap_err();
    assert!(matches!(source, ConstantError::Limit(_)));
    let expected = source.failure_fact();
    assert_eq!(expected.class(), FailureClass::Resource);
    assert_eq!(expected.reason().domain(), domain::CONSTANT.get());
    assert_eq!(expected.reason().code(), 2);
    let compile = SqlCompileError::from(source);
    let SqlCompileError::CompilationSource(original) = &compile else {
        panic!("the constant author must keep its original source");
    };
    let original = original.clone();
    for completion in [
        compiler_error(compile.clone()),
        compiler_progress_error(SqlCompileProgressError::Compile(compile)),
    ] {
        assert!(std::error::Error::source(&completion).is_some());
        let FinalPlanCompletionError::Source { source } = completion else {
            panic!("completion must preserve the original compiler source");
        };
        assert_eq!(source, original);
        assert_eq!(source.failure_fact(), expected);
        assert!(matches!(
            source.downcast_ref::<ConstantError>(),
            Some(ConstantError::Limit(_))
        ));
    }
}

struct NoFactSource {
    calls: AtomicUsize,
}

#[async_trait]
impl SqlCompletionFactSource for NoFactSource {
    type Access = ();

    async fn resolve(
        &self,
        _needs: &SqlNeedBatch,
        _taken: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Err("VALUES completion must not request facts"
            .to_string()
            .into())
    }
}

fn scope() -> (crate::test_support::AdmittedQuery, StatementContext) {
    let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
        .expect("query admission");
    control.admission.open();
    let root = control.test_query();
    let scope = root.statement.clone();
    (root, scope)
}

fn request(
    functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    control: SqlCompileControl,
    intent: SqlCompileIntent,
) -> SqlFinalPlanCompileRequest {
    SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([9; 16]).expect("plan version"),
        SqlStatementInput::parsed_query(crate::completed_plan_fixture::parse_query(sql)),
        intent,
        SqlSessionContext {
            sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            current_catalog: Some("iceberg".to_string()),
            current_database: "db".to_string(),
            optimizer_settings: SessionOptimizerSettings::default(),
        },
        SqlPlanningEnvironment::Distributed,
        novarocks_sql::compiler::SqlFunctionCatalog::snapshot(functions.metadata()),
        functions,
        crate::preparation::completion_fixture::test_constant_policy(),
        control,
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        DEFAULT_COMPLETION_LIMITS,
    )
}

fn values_request() -> SqlFinalPlanCompileRequest {
    request(
        crate::completed_plan_fixture::identity_only(),
        "SELECT 1",
        SqlCompileControl::unbounded(),
        SqlCompileIntent::Query,
    )
}

#[tokio::test]
async fn cancelled_root_keeps_original_work_cause_through_final_plan_completion() {
    use crate::cancellation::QueryCancellationView;
    use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
    use crate::statement_error::StatementError;
    use novarocks_execution_types::failure::FailureEvidence;
    use novarocks_query_admission::CancellationReason;

    let source = Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    });
    let driver = FinalPlanCompletionDriver::new(source.clone());
    let (root, scope) = scope();
    let cancellation = QueryCancellationView::governed(scope.cancellation(), Some(5_000));
    root.statement.cancel(CancellationReason::DeadlineExceeded);
    let expected =
        crate::session_outcome::cancellation_failure_input(cancellation.reason().unwrap());
    let completed = driver.complete_for_test(values_request(), &scope).await;
    let observed = match completed {
        Err(failure) => {
            let (error, taken) = failure.into_parts();
            let taken_count = taken.len();
            drop(taken);
            match error {
                FinalPlanCompletionError::Source { source } => {
                    let service = QueryServiceError::from_failure_cause(source.clone());
                    let evidence = service
                        .execution_failure()
                        .map(|input| input.fact().evidence());
                    let selected = service.reconcile_local_stop_observation(&cancellation);
                    Some((taken_count, source, evidence, selected))
                }
                _ => None,
            }
        }
        Ok(completed) => {
            drop(completed);
            None
        }
    };
    let fact_calls = source.calls.load(Ordering::Relaxed);
    // Retire the actual cancelled Root before asserting the completion
    // contract. Its entry check must not launch CPU work or connector IO.
    drop((driver, source, cancellation, scope));
    // Both calls consume their Root fields, including the owner pin.
    root.statement.settle();

    let (taken_count, cause, evidence, selected) =
        observed.expect("completion must retain the original workload cause");
    assert_eq!(taken_count, 0);
    assert_eq!(fact_calls, 0);
    assert!(matches!(
        cause.downcast_ref::<StatementError>(),
        Some(StatementError::Cancelled(
            CancellationReason::DeadlineExceeded
        )),
    ));
    assert_eq!(evidence, Some(FailureEvidence::StopObservation));
    assert_eq!(selected.kind(), QueryServiceErrorKind::Timeout);
    assert_eq!(selected.execution_failure(), Some(&expected));
    assert_eq!(selected.failure_cause(), Some(&cause));
}

#[tokio::test]
async fn values_completion_publishes_a_valid_candidate_without_fact_io() {
    let source = Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    });
    let driver = FinalPlanCompletionDriver::new(source.clone());
    let (_root, scope) = scope();

    let completed = driver
        .complete_for_test(values_request(), &scope)
        .await
        .expect("VALUES final plan completion");
    // A statement that scans no connector publishes an empty sidecar, not
    // an absent one.
    assert!(completed.access().is_empty());
    let candidate = completed.candidate();

    assert_eq!(
        candidate.plan().version(),
        PlanVersionId::try_new([9; 16]).unwrap()
    );
    assert_eq!(candidate.display_intent(), SqlDisplayIntent::Execute);
    assert!(candidate.display_annotations().is_empty());
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn sql_candidate_clone_and_internal_publication_retain_the_original_source_owner() {
    let driver = FinalPlanCompletionDriver::new(Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    }));
    let (_root, scope) = scope();
    let completed = driver
        .complete_for_test(
            request(
                novarocks_functions::testkit::installed_bundles(&[
                    &novarocks_aggregate_functions::AggregateFunctions,
                ]),
                "SELECT COUNT(*)",
                SqlCompileControl::unbounded(),
                SqlCompileIntent::Query,
            ),
            &scope,
        )
        .await
        .unwrap();
    let candidate = completed.candidate();
    let CompletedPlanSource::Sql(source) = &candidate.source else {
        panic!("SQL completion must retain its complete source owner");
    };
    assert!(source.plan().fragments().values().any(|fragment| {
        fragment.nodes().values().any(|node| {
            matches!(
                node.kind,
                novarocks_physical_plan::NodeKind::Aggregate { .. }
            )
        })
    }));
    let original_plan = Arc::clone(source.plan_arc());
    let weak_source = Arc::downgrade(source);
    let cloned = candidate.clone();
    let CompletedPlanSource::Sql(cloned_source) = &cloned.source else {
        panic!("candidate clone must keep the SQL source variant");
    };
    assert!(Arc::ptr_eq(source, cloned_source));
    let published = CompletedPhysicalPlanCandidate::for_sql_program(
        source.as_ref().clone(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(matches!(&published.source, CompletedPlanSource::Sql(_)));
    assert!(Arc::ptr_eq(published.plan(), &original_plan));
    let structural = CompletedPhysicalPlanCandidate::for_program(
        original_plan.as_ref().clone(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(matches!(
        &structural.source,
        CompletedPlanSource::Program(_)
    ));
    drop(completed);
    assert!(weak_source.upgrade().is_some());
    drop(cloned);
    assert!(weak_source.upgrade().is_none());
    assert!(Arc::ptr_eq(published.plan(), &original_plan));
}

#[tokio::test]
async fn program_publication_rechecks_selected_sources_under_every_original_refusal() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct Control {
        events: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut events = self.events.lock().unwrap();
            let at = events.len();
            events.push((phase, units));
            match self.refusal.clone() {
                Some((stop, cause)) if stop == at => Err(cause),
                Some((stop, _)) if at > stop => panic!("callback after originating refusal"),
                _ => Ok(()),
            }
        }
    }
    let driver = FinalPlanCompletionDriver::new(Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    }));
    let (_root, scope) = scope();
    let completed = driver
        .complete_for_test(values_request(), &scope)
        .await
        .unwrap();
    let plan = completed.candidate().plan();
    assert!(!plan.constants().entries().is_empty());
    assert!(
        plan.fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter_map(|node| node.expressions.as_deref())
            .flat_map(|unit| unit.definitions())
            .any(|expression| matches!(
                expression.kind,
                novarocks_expression_types::ExprKind::Constant(_)
            ))
    );
    let baseline = Control {
        events: Default::default(),
        refusal: None,
    };
    let published =
        CompletedPhysicalPlanCandidate::for_program(plan.as_ref().clone(), &baseline).unwrap();
    for (key, source) in plan.constants().entries() {
        assert_eq!(
            published.plan().constants().entries()[key].backing_identity(),
            source.backing_identity()
        );
    }
    let trace = baseline.events.lock().unwrap().clone();
    assert!(!trace.is_empty());
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 0..trace.len() {
            let control = Control {
                events: Default::default(),
                refusal: Some((at, cause.clone())),
            };
            let error =
                CompletedPhysicalPlanCandidate::for_program(plan.as_ref().clone(), &control)
                    .unwrap_err();
            assert_eq!(
                error,
                compiler_error(novarocks_sql::compiler::SqlCompileError::from(
                    cause.clone()
                ))
            );
            assert_eq!(*control.events.lock().unwrap(), trace[..=at]);
        }
    }
}

#[derive(Default)]
struct AnalysisFacts {
    checks: std::sync::Mutex<Vec<Vec<novarocks_sql::compiler::AccessRecord>>>,
}

#[async_trait]
impl SqlCompletionFactSource for AnalysisFacts {
    type Access = ();

    async fn resolve(
        &self,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
        use crate::system_tables::{SystemTableLookup, SystemTableRegistry};
        use novarocks_sql::compiler::CatalogRelationFact;
        use novarocks_sql::planning::catalog::{
            SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
        };
        use novarocks_sql::system_table::SystemTableBinding;
        match needs {
            SqlNeedBatch::RelationAccess { id, relations } => {
                self.checks.lock().unwrap().push(relations.to_vec());
                Ok(SqlFactBatch::RelationAccess(*id))
            }
            SqlNeedBatch::CatalogRelations(batch) => {
                let [need] = batch.as_ref() else {
                    panic!("expected one catalog request per analysis round");
                };
                let fact = match need.relation().table.as_str() {
                    "schemata" => {
                        let registry = SystemTableRegistry::try_new([]).unwrap();
                        let SystemTableLookup::Declared(table) = registry.declare(
                            &SystemTableBinding::Catalog("iceberg".into()),
                            "information_schema",
                            "schemata",
                        ) else {
                            panic!("expected an information schema declaration");
                        };
                        CatalogRelationFact::system_table(need, Ok(table)).unwrap()
                    }
                    "owned_view" => {
                        let view = SqlViewDefinition {
                            materialized: false,
                            execution_mode: novarocks_connector_types::ViewExecutionMode::Definer {
                                owner: "alice".into(),
                            },
                            identity: need.relation().clone(),
                            origin: SqlViewOrigin::Session,
                            dialect: SqlViewDialect::Trino,
                            version: "1".into(),
                            raw_sql: "SELECT k FROM iceberg.db.orders".into(),
                            default_catalog: "iceberg".into(),
                            default_database: "db".into(),
                            columns: vec![SqlViewColumn {
                                name: "k".into(),
                                value_type: novarocks_scalar_types::FunctionValueType::new(
                                    arrow::datatypes::DataType::Int32,
                                    true,
                                ),
                            }]
                            .into(),
                        };
                        let mut fact = CatalogRelationFact::view(need, Arc::new(view)).unwrap();
                        fact.set_view_owner(
                            novarocks_access_control::AccessSubject::new("alice", vec![]).unwrap(),
                        );
                        fact
                    }
                    "orders" => return ScanFacts.resolve(needs, taken).await,
                    name => panic!("unexpected catalog request for {name}"),
                };
                Ok(SqlFactBatch::CatalogRelations(
                    vec![fact].into_boxed_slice(),
                ))
            }
            _ => panic!("validation cannot request optimizer facts, reads or snapshots"),
        }
    }
}

async fn analyze(sql: &str) -> Vec<novarocks_sql::compiler::AccessRecord> {
    use novarocks_sql::compiler::SqlFinalPlanEvent;
    let (_root, scope) = scope();
    let source = Arc::new(AnalysisFacts::default());
    let driver = FinalPlanCompletionDriver::new(source.clone());
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = events.clone();
    let control = SqlCompileControl::unbounded().with_final_plan_observer(Arc::new(move |event| {
        observed.lock().unwrap().push(event);
    }));
    let request = request(
        crate::completed_plan_fixture::identity_only(),
        sql,
        control,
        SqlCompileIntent::Query,
    )
    .require_relation_access();
    let taken = ReadAccessSink::new();
    let authorized = driver
        .bind(request, &scope, &taken, &PureSqlCompletionCpuFixture)
        .await
        .unwrap()
        .unwrap();
    drop(authorized);
    assert!(taken.into_taken().is_empty());
    assert_eq!(
        *events.lock().unwrap(),
        [
            SqlFinalPlanEvent::AnalysisStarted,
            SqlFinalPlanEvent::AnalysisFinished
        ],
        "{sql}"
    );
    let mut checks = source.checks.lock().unwrap();
    assert_eq!(checks.len(), 1, "{sql}");
    checks.pop().unwrap()
}

#[tokio::test]
async fn binding_requires_one_access_check_even_without_table_reads() {
    assert!(analyze("SELECT 1").await.is_empty());
    assert!(
        analyze("SELECT test_text_identity('text')")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn binding_system_tables_stops_after_declaration_and_access() {
    analyze("SELECT schema_name FROM iceberg.information_schema.schemata").await;
}

#[tokio::test]
async fn binding_definer_views_preserves_first_the_caller_then_the_delegated_owner() {
    use novarocks_sql::compiler::{AccessTarget, CheckSubject};
    let records = analyze("SELECT k FROM iceberg.db.owned_view").await;
    let [view, base] = records.as_slice() else {
        panic!("expected the view and its underlying relation");
    };
    assert_eq!(view.context.subject, CheckSubject::Statement);
    assert!(!view.context.delegated);
    assert!(base.context.delegated);
    assert!(
        matches!(&base.context.subject, CheckSubject::Explicit(owner) if owner.user().as_ref() == "alice")
    );
    assert!(
        matches!(&base.target, AccessTarget::Relation(read) if read.relation.table == "orders")
    );
}

/// Drive the private completion loop and retain the original access on both
/// kinds of root freeze. The scan also makes the display retention observable.
struct ScanFacts;

#[async_trait]
impl SqlCompletionFactSource for ScanFacts {
    type Access = ();

    async fn resolve(
        &self,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
        use arrow::datatypes::{DataType, Field, Schema};
        use novarocks_catalog_types::schema::ColumnDef;
        use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition;
        use novarocks_connector_types::{ConnectorReadSelector, ConnectorTablePlanningFacts};
        use novarocks_sql::compiler::{
            CatalogRelationFact, ConnectorReadFact, MaterializedViewFact, StatisticsFact,
        };
        use novarocks_sql::planning::catalog::{
            ConnectorReadTableFacts, materialize_connector_read_table,
        };
        use novarocks_sql::planning::dml::DmlStatisticsEvidence;

        Ok(match needs {
            SqlNeedBatch::RelationAccess { id, .. } => SqlFactBatch::RelationAccess(*id),
            SqlNeedBatch::MaterializedViews(needs) => SqlFactBatch::MaterializedViews(
                needs
                    .iter()
                    .map(|need| {
                        MaterializedViewFact::missing(need, "fixture has no views").unwrap()
                    })
                    .collect(),
            ),
            SqlNeedBatch::CatalogRelations(needs) => {
                let mut bindings =
                    novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
                SqlFactBatch::CatalogRelations(
                    needs
                        .iter()
                        .map(|need| {
                            let relation = need.relation();
                            let table = materialize_connector_read_table(ConnectorReadTableFacts {
                                catalog: relation.catalog.clone(),
                                namespace: relation.namespace.clone(),
                                table: relation.table.clone(),
                                columns: vec![ColumnDef {
                                    name: "k".into(),
                                    data_type: DataType::Int32,
                                    nullable: true,
                                    write_default: None,
                                    logical_type: None,
                                }],
                                iceberg_row_lineage_metadata_columns: Vec::new(),
                                schema: Arc::new(Schema::new(vec![Field::new(
                                    "k",
                                    DataType::Int32,
                                    true,
                                )])),
                                binding: bindings.allocate().unwrap(),
                                selector: ConnectorReadSelector::Current,
                                planning_facts: ConnectorTablePlanningFacts::empty(),
                            })
                            .unwrap();
                            CatalogRelationFact::resolved(need, table.into_resolved_table())
                                .unwrap()
                        })
                        .collect(),
                )
            }
            SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(
                needs
                    .iter()
                    .map(|need| {
                        StatisticsFact::try_new(
                            need,
                            need.metrics().to_vec(),
                            DmlStatisticsEvidence::Missing {
                                binding: need.binding(),
                                label: "fixture".into(),
                                reason: "fixture has no statistics".into(),
                            },
                        )
                        .unwrap()
                    })
                    .collect(),
            ),
            SqlNeedBatch::ConnectorReads(needs) => SqlFactBatch::ConnectorReads(
                needs
                    .iter()
                    .map(|need| {
                        taken
                            .deposit(
                                need.occurrence(),
                                FrozenReadAccess {
                                    binding: need.binding(),
                                    access: (),
                                },
                            )
                            .unwrap();
                        ConnectorReadFact::negotiated_with_filter_disposition(
                            need,
                            novarocks_sql_testkit::connector_contract(need),
                            (!need.predicates().is_empty())
                                .then_some(ReadPushdownDisposition::Exact),
                        )
                        .unwrap()
                    })
                    .collect(),
            ),
            other => panic!("unexpected request: {other:?}"),
        })
    }
}

struct InterruptedRead {
    scope: StatementContext,
    cancel: bool,
}

#[async_trait]
impl SqlCompletionFactSource for InterruptedRead {
    type Access = ();

    async fn resolve(
        &self,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, SqlCompileError> {
        let facts = ScanFacts.resolve(needs, taken).await?;
        if matches!(needs, SqlNeedBatch::ConnectorReads(_)) {
            if self.cancel {
                self.scope
                    .cancel(novarocks_query_admission::CancellationReason::Requested);
                return std::future::pending().await;
            }
            return Err(SqlCompileError::DeadlineExceeded);
        }
        Ok(facts)
    }
}

async fn io_for_test(
    sql: &str,
    scope: &StatementContext,
    source: Arc<dyn SqlCompletionFactSource<Access = ()>>,
    taken: &ReadAccessSink<()>,
) -> Result<Box<novarocks_sql::compiler::IoFacts>, FinalPlanCompletionError> {
    let driver = FinalPlanCompletionDriver::new(source);
    let request = request(
        novarocks_functions::testkit::installed_bundles(&[
            &novarocks_value_functions::ValueFunctions,
        ]),
        sql,
        SqlCompileControl::unbounded(),
        SqlCompileIntent::Query,
    )
    .require_relation_access();
    let cpu = PureSqlCompletionCpuFixture;
    let authorized = driver
        .bind(request, scope, taken, &cpu)
        .await
        .unwrap()
        .unwrap();
    driver
        .plan_io(
            authorized,
            novarocks_sql::compiler::OptimizerWorkerCount::UNKNOWN,
            scope,
            taken,
            &cpu,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn io_finishes_at_the_negotiated_inputs_and_leaves_reads_with_the_original_sink() {
    for (sql, inputs) in [("SELECT 1", 0), ("SELECT k FROM lakehouse.db.orders", 1)] {
        let (_root, scope) = scope();
        let taken = ReadAccessSink::new();
        let io = io_for_test(sql, &scope, Arc::new(ScanFacts), &taken)
            .await
            .unwrap();
        assert_eq!(taken.into_taken().len(), inputs);
        let body = io.encode(&SqlCompileControl::unbounded()).unwrap();
        let document: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            document["inputTableColumnInfos"].as_array().unwrap().len(),
            inputs
        );
        assert!(document.get("outputTable").is_none());
    }
}

#[tokio::test]
async fn io_keeps_a_borrowed_read_on_negotiation_failure_and_cancellation() {
    for cancel in [false, true] {
        let (_root, scope) = scope();
        let taken = ReadAccessSink::new();
        let source = Arc::new(InterruptedRead {
            scope: scope.clone(),
            cancel,
        });
        let outcome =
            io_for_test("SELECT k FROM lakehouse.db.orders", &scope, source, &taken).await;
        if cancel {
            assert!(matches!(
                outcome,
                Err(FinalPlanCompletionError::Cancelled { .. })
            ));
        } else {
            assert!(matches!(
                outcome,
                Err(FinalPlanCompletionError::DeadlineExceeded)
            ));
        }
        assert_eq!(taken.into_taken().len(), 1);
    }
}

/// A completed plan renders its own EXPLAIN. Nothing is asked of a
/// catalog, a connector or a backend to produce the text - the plan is
/// already the answer.
#[tokio::test]
async fn a_completed_explain_renders_from_the_candidate_alone() {
    let source = Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    });
    let driver = FinalPlanCompletionDriver::new(source.clone());
    let (_root, scope) = scope();
    let completed = driver
        .complete_for_test(
            request(
                crate::completed_plan_fixture::identity_only(),
                "SELECT 1",
                SqlCompileControl::unbounded(),
                SqlCompileIntent::Explain {
                    level: ExplainLevel::Normal,
                    analyze: false,
                },
            ),
            &scope,
        )
        .await
        .expect("VALUES explain final plan completion");

    let lines = completed
        .candidate()
        .render_explain_lines(
            false,
            ExplainRenderBudget::default(),
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .expect("a completed plan renders its own explain");
    // EXPLAIN answers what the statement will do, so what it prints is
    // the operators, read from the plan alone.
    assert!(
        lines.iter().any(|line| line.contains("VALUES")),
        "{lines:?}"
    );
    let error = completed
        .candidate()
        .render_explain_lines(
            false,
            ExplainRenderBudget::try_new(1, 1).unwrap(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("EXPLAIN render exceeds budget"));
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn root_purpose_freeze_preserves_plan_version_display_and_access() {
    use novarocks_result_types::FrozenRootOutput;
    let driver = FinalPlanCompletionDriver::new(Arc::new(ScanFacts));
    let (_root, scope) = scope();
    for (client, sql) in [
        (false, "SELECT 1 AS display"),
        (true, "SELECT 1 AS display"),
        (false, "SELECT k FROM lakehouse.db.orders WHERE k >= 7"),
        (true, "SELECT k FROM lakehouse.db.orders WHERE k >= 7"),
    ] {
        let completed = driver
            .complete_for_test(
                request(
                    novarocks_functions::testkit::installed_bundles(&[
                        &novarocks_value_functions::ValueFunctions,
                    ]),
                    sql,
                    SqlCompileControl::unbounded(),
                    SqlCompileIntent::Explain {
                        level: ExplainLevel::Normal,
                        analyze: false,
                    },
                ),
                &scope,
            )
            .await
            .unwrap();
        let version = completed.candidate().plan().version();
        let intent = completed.candidate().display_intent();
        let annotations = completed.candidate().display_annotations().to_vec();
        let expected_lines = completed
            .candidate()
            .render_explain_lines(
                false,
                ExplainRenderBudget::default(),
                &SqlCompileControl::unbounded(),
            )
            .unwrap();
        let with_scan = sql.contains("orders");
        assert_eq!(completed.access().len(), usize::from(with_scan));
        if with_scan {
            let text = expected_lines.join("\n");
            assert!(
                text.contains("connector-filter scan=cr0 disposition=exact"),
                "{text}"
            );
            assert!(
                text.contains("column=k ordinal=0 values=[7,+inf)"),
                "{text}"
            );
        }
        let output = if client {
            FrozenRootOutput::ClientRows(
                novarocks_sql::compiler::client_render_schema(
                    completed.candidate().plan(),
                    novarocks_sql::compiler::RenderFamilyRequest::TrinoJson(
                        &novarocks_result_types::TrinoJsonFacts {
                            parametric_datetime: true,
                            parametric_interval: false,
                            variant: true,
                            variant_binary: true,
                            number: false,
                        },
                    ),
                )
                .unwrap(),
            )
        } else {
            FrozenRootOutput::CountOnly
        };
        let completed = completed.freeze_root_output(output).unwrap();
        let candidate = completed.candidate();
        assert_eq!(candidate.plan().version(), version);
        assert_eq!(candidate.display_intent(), intent);
        assert_eq!(candidate.display_annotations(), annotations);
        assert_eq!(
            candidate
                .render_explain_lines(
                    false,
                    ExplainRenderBudget::default(),
                    &SqlCompileControl::unbounded(),
                )
                .unwrap(),
            expected_lines
        );
        assert_eq!(completed.access().len(), usize::from(with_scan));
        assert!(novarocks_physical_plan::validate_plan(candidate.plan()).is_ok());
        let (_, access) = completed
            .freeze_root_output(FrozenRootOutput::CountOnly)
            .unwrap_err();
        assert_eq!(access.len(), usize::from(with_scan));
    }
}

#[tokio::test]
async fn root_purpose_freeze_refuses_published_alias_without_cloning_a_plan() {
    let driver = FinalPlanCompletionDriver::new(Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    }));
    let (_root, scope) = scope();
    let completed = driver
        .complete_for_test(values_request(), &scope)
        .await
        .unwrap();
    let alias = completed.candidate().clone();
    let (_, access) = completed
        .freeze_root_output(novarocks_result_types::FrozenRootOutput::CountOnly)
        .unwrap_err();
    assert!(access.is_empty());
    let result = alias.plan().result_port().unwrap();
    assert!(matches!(
        alias.plan().fragments()[&result.fragment].sink(),
        novarocks_physical_plan::FragmentSink::Result
    ));
    assert_eq!(Arc::strong_count(alias.plan()), 1);
}

/// A statement compiled to be executed has no EXPLAIN text to give.
#[tokio::test]
async fn an_executable_plan_has_no_explain_text() {
    let driver = FinalPlanCompletionDriver::new(Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    }));
    let (_root, scope) = scope();
    let completed = driver
        .complete_for_test(values_request(), &scope)
        .await
        .expect("VALUES final plan completion");
    assert!(
        completed
            .candidate()
            .render_explain_lines(
                false,
                ExplainRenderBudget::default(),
                &novarocks_sql::compiler::SqlCompileControl::unbounded()
            )
            .is_err()
    );
}

#[tokio::test]
async fn candidate_retains_completed_explain_semantics() {
    let source = Arc::new(NoFactSource {
        calls: AtomicUsize::new(0),
    });
    let driver = FinalPlanCompletionDriver::new(source.clone());
    let (_root, scope) = scope();

    let candidate = driver
        .complete_for_test(
            request(
                crate::completed_plan_fixture::identity_only(),
                "SELECT 1",
                SqlCompileControl::unbounded(),
                SqlCompileIntent::Explain {
                    level: ExplainLevel::Verbose,
                    analyze: false,
                },
            ),
            &scope,
        )
        .await
        .expect("VALUES explain final plan completion");
    let candidate = candidate.candidate();

    assert_eq!(
        candidate.display_intent(),
        SqlDisplayIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        }
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
}

struct PendingFactSource;

struct RefusingFactSource(novarocks_sql::compiler::SqlCompileError);

#[async_trait]
impl SqlCompletionFactSource for RefusingFactSource {
    type Access = ();

    async fn resolve(
        &self,
        _: &SqlNeedBatch,
        _: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
        Err(self.0.clone())
    }
}

#[tokio::test]
async fn completion_driver_preserves_catalog_analysis_and_original_source_refusals() {
    use novarocks_scalar_types::{
        CompileControlError, owned_resources::layout::LayoutResourceError,
    };
    use novarocks_sql::{analyze_error::AnalyzeError, compiler::SqlCompileError};
    for original in [
        SqlCompileError::Cancelled,
        SqlCompileError::DeadlineExceeded,
        SqlCompileError::ResourceExhausted,
        SqlCompileError::from(CompileControlError::from_domain(
            LayoutResourceError::SourceModel,
        )),
        SqlCompileError::Analyze(AnalyzeError::invalid_view("stored definition", None)),
        SqlCompileError::Analyze(AnalyzeError::view_is_stale("stored schema", None)),
        SqlCompileError::Analyze(AnalyzeError::view_is_recursive("stored cycle", None)),
    ] {
        let driver = FinalPlanCompletionDriver::new(Arc::new(RefusingFactSource(original.clone())));
        let (_root, scope) = scope();
        let error = driver
            .complete_for_test(
                request(
                    crate::completed_plan_fixture::identity_only(),
                    "SELECT * FROM iceberg.db.orders",
                    SqlCompileControl::new(None, Arc::new(NeverCancelled)),
                    SqlCompileIntent::Query,
                ),
                &scope,
            )
            .await
            .expect_err("catalog refusal must terminate the same completion");
        assert_eq!(error.error(), &compiler_error(original));
        assert!(error.into_taken().is_empty());
    }
}

#[async_trait]
impl SqlCompletionFactSource for PendingFactSource {
    type Access = ();

    async fn resolve(
        &self,
        _needs: &SqlNeedBatch,
        _taken: &ReadAccessSink<()>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn deadline_interrupts_a_pending_fact_round() {
    let driver = FinalPlanCompletionDriver::new(Arc::new(PendingFactSource));
    let (_root, scope) = scope();
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(10);

    let error = driver
        .complete_for_test(
            request(
                crate::completed_plan_fixture::identity_only(),
                "SELECT * FROM iceberg.db.orders",
                SqlCompileControl::new(deadline.into(), Arc::new(NeverCancelled)),
                SqlCompileIntent::Query,
            ),
            &scope,
        )
        .await
        .expect_err("deadline must interrupt a pending fact round");

    assert_eq!(error.error(), &FinalPlanCompletionError::DeadlineExceeded);
    // The round was interrupted before any read was frozen, so there is
    // nothing owed back.
    assert!(error.into_taken().is_empty());
}

struct NeverCancelled;

impl novarocks_sql::compiler::SqlCancellationObservation for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}
