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

//! Inspect diagnostic writers, injected runtime filters, completed profile
//! maps and planner-only scan sources that cannot be supplied by SQL text.

use crate::compiler::ScanFilterDecision;
use crate::fixtures::{category_payload as encoded, connector_binding};
use crate::testkit::completion::{display_request, exact_profile};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorCodecCategory;
use novarocks_physical_plan::{ConnectorColumnReference, PipelineDopDomain, PlanVersionId};

use super::*;
use crate::binding::SqlTableBindingId;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact, SqlCompilation, SqlCompileControl,
    SqlCompileIntent, SqlCompileProgress, SqlCompileProgressError, SqlCompiler, SqlFactBatch,
    SqlFinalPlanCompileRequest, StatisticsFact,
};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use crate::planning::dml::DmlStatisticsEvidence;

#[test]
fn explicit_interval_literal_display_preserves_all_three_components() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let ty = novarocks_scalar_types::FunctionValueType::new(
        arrow::datatypes::DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
        false,
    );
    let value = novarocks_constant_types::ConstantValue::from_interval_month_day_nano(
        std::sync::Arc::new(ty.try_to_field("interval original").unwrap()),
        ty,
        (-7, 23, i64::MIN),
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::Validate,
        &control,
    )
    .unwrap();
    assert_eq!(
        value.try_interval_month_day_nano().unwrap(),
        Some((-7, 23, i64::MIN))
    );
    let diagnostic = super::RenderDiagnostic::new(&control);
    let mut rendered = String::new();
    diagnostic.constant(&value, &mut rendered).unwrap();
    assert!(diagnostic.take_error().is_none());
    assert_eq!(
        rendered,
        "INTERVAL(months=-7, days=23, nanoseconds=-9223372036854775808)"
    );
    assert_eq!(
        crate::constant::format_constant_observed(&value, &control).unwrap(),
        rendered
    );
    use arrow::array::Array as _;
    let array = arrow::array::IntervalMonthDayNanoArray::from(vec![
        Some(arrow::datatypes::IntervalMonthDayNano::new(99, 99, 99)),
        Some(arrow::datatypes::IntervalMonthDayNano::new(
            i32::MIN,
            i32::MAX,
            i64::MAX,
        )),
        Some(arrow::datatypes::IntervalMonthDayNano::new(0, 0, 0)),
        None,
    ]);
    let ty = novarocks_scalar_types::FunctionValueType::new(array.data_type().clone(), true);
    let pool = novarocks_constant_types::ConstantPool::try_new(
        std::sync::Arc::new(ty.try_to_field("original interval pool").unwrap()),
        ty,
        array.to_data(),
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::Validate,
        &control,
    )
    .unwrap();
    for (ordinal, expected) in [
        (
            1,
            "INTERVAL(months=-2147483648, days=2147483647, nanoseconds=9223372036854775807)",
        ),
        (2, "INTERVAL(months=0, days=0, nanoseconds=0)"),
        (3, "NULL"),
    ] {
        let value = pool.value(ordinal).unwrap();
        assert_eq!(value.ordinal(), ordinal);
        let mut rendered = String::new();
        diagnostic.constant(&value, &mut rendered).unwrap();
        assert!(diagnostic.take_error().is_none());
        assert_eq!(rendered, expected);
        assert_eq!(
            crate::constant::format_constant_observed(&value, &control).unwrap(),
            expected
        );
    }
}

fn request(sql: &str, intent: SqlCompileIntent, version_byte: u8) -> SqlFinalPlanCompileRequest {
    let installation = installation![Numeric, Value, Aggregate];

    display_request(
        installation.clone(),
        sql,
        intent,
        version_byte,
        SqlCompileControl::unbounded(),
    )
}

fn completed(intent: SqlCompileIntent, version_byte: u8) -> SqlCompletedPlan {
    completed_sql("select 1", intent, version_byte)
}

fn completed_sql(sql: &str, intent: SqlCompileIntent, version_byte: u8) -> SqlCompletedPlan {
    let SqlCompileProgress::Complete(completed) =
        complete_sql_progress(sql, intent, version_byte).expect("completed values plan")
    else {
        panic!("VALUES must not require external facts");
    };
    completed
}

fn complete_sql_progress(
    sql: &str,
    intent: SqlCompileIntent,
    version_byte: u8,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let request = request(sql, intent, version_byte)
        .try_into_completion()
        .map_err(SqlCompileProgressError::Compile)?;
    SqlCompiler::start(request, &SqlCompileControl::unbounded())
}

fn incomplete(progress: SqlCompileProgress) -> SqlCompilation {
    match progress {
        SqlCompileProgress::Incomplete(compilation) => compilation,
        SqlCompileProgress::Complete(_) => panic!("expected an external fact need"),
    }
}

fn resolved_table(need: &CatalogRelationNeed) -> ResolvedAnalyzerTable {
    let relation = need.relation();
    ResolvedAnalyzerTable::from_planner(
        Some(&relation.catalog),
        &relation.namespace,
        TableDef {
            name: relation.table.clone(),
            columns: vec![novarocks_catalog_types::schema::ColumnDef {
                name: "order_key".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new_for_test(41),
                SqlTableIdentity::try_new(
                    relation.catalog.clone(),
                    relation.namespace.clone(),
                    relation.table.clone(),
                )
                .expect("table identity"),
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        },
    )
}

fn connector_contract(
    need: &crate::compiler::ConnectorReadNeed,
    guarantee: ScanFilterDecision,
) -> crate::compiler::ConnectorReadStaticContract {
    crate::fixtures::projected_read_contract(need, guarantee, Box::default())
}

fn completed_external_sql(
    sql: &str,
    version_byte: u8,
    guarantee: ScanFilterDecision,
) -> SqlCompletedPlan {
    completed_external_sql_with_tables(
        request(
            sql,
            SqlCompileIntent::Explain {
                level: ExplainLevel::Verbose,
                analyze: false,
            },
            version_byte,
        ),
        guarantee,
        resolved_table,
        None,
    )
}

fn table_rows(
    need: &crate::compiler::StatisticsNeed,
    table: &TableDef,
    rows: u64,
) -> DmlStatisticsEvidence {
    use novarocks_connector_types::{
        StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision, StatisticsMetric,
        StatisticsMetricObservation, StatisticsMetricSource, StatisticsMetricState,
        StatisticsMetricValue, StatisticsMissing, StatisticsMissingKind, StatisticsNumericNature,
        StatisticsRowCoverage,
    };
    let basis = StatisticsDataVersion::new(bytes::Bytes::from_static(b"cte-version"));
    let metrics = need
        .metrics()
        .iter()
        .map(|metric| {
            (
                metric.clone(),
                match metric {
                    StatisticsMetric::RowCount => {
                        StatisticsMetricState::Available(StatisticsMetricObservation::new(
                            StatisticsMetricValue::U64(rows),
                            basis.clone(),
                            StatisticsMetricSource::CurrentManifest,
                            StatisticsNumericNature::Exact,
                        ))
                    }
                    _ => StatisticsMetricState::Missing(StatisticsMissing {
                        kind: StatisticsMissingKind::NotCollected,
                        message: "no column metrics".into(),
                    }),
                },
            )
        })
        .collect();
    DmlStatisticsEvidence::Available {
        binding: need.binding(),
        label: table.name.clone(),
        columns: table.columns.clone(),
        evidence: StatisticsEvidence::try_new(
            basis,
            StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"cte-revision")),
            StatisticsRowCoverage::AllVisibleRows,
            metrics,
        )
        .unwrap(),
    }
}

fn completed_external_sql_with_tables(
    request: SqlFinalPlanCompileRequest,
    guarantee: ScanFilterDecision,
    table: fn(&CatalogRelationNeed) -> ResolvedAnalyzerTable,
    row_count: Option<u64>,
) -> SqlCompletedPlan {
    let seed = request.try_into_completion().expect("completion request");
    let catalog = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let catalog_needs = match catalog.needs() {
        crate::compiler::SqlNeedBatch::CatalogRelations(needs) => needs,
        other => panic!("expected catalog needs, got {other:?}"),
    };
    let mut tables = std::collections::HashMap::new();
    let catalog_facts = catalog_needs
        .iter()
        .map(|need| {
            let table = table(need);
            let ScanSource::Sql(source) = &table.planner.source;
            tables.insert(source.binding, table.planner.clone());
            CatalogRelationFact::resolved(need, table).expect("catalog relation fact")
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let statistics = incomplete(
        SqlCompiler::finish(
            catalog,
            SqlFactBatch::CatalogRelations(catalog_facts),
            &SqlCompileControl::unbounded(),
        )
        .expect("catalog round"),
    );
    let statistics_needs = match statistics.needs() {
        crate::compiler::SqlNeedBatch::Statistics(needs) => needs,
        other => panic!("expected statistics needs, got {other:?}"),
    };
    let statistics_facts = statistics_needs
        .iter()
        .map(|need| {
            StatisticsFact::try_new(
                need,
                need.metrics().to_vec(),
                if let Some(count) = row_count {
                    let table = &tables[&need.binding()];
                    table_rows(need, table, count)
                } else {
                    DmlStatisticsEvidence::Missing {
                        binding: need.binding(),
                        label: "iceberg.db.orders".to_string(),
                        reason: "test fixture has no statistics".to_string(),
                    }
                },
            )
            .expect("statistics fact")
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let connector = incomplete(
        SqlCompiler::finish(
            statistics,
            SqlFactBatch::Statistics(statistics_facts),
            &SqlCompileControl::unbounded(),
        )
        .expect("statistics round"),
    );
    let connector_needs = match connector.needs() {
        crate::compiler::SqlNeedBatch::ConnectorReads(needs) => needs,
        other => panic!("expected connector needs, got {other:?}"),
    };
    let connector_facts = connector_needs
        .iter()
        .map(|need| {
            ConnectorReadFact::negotiated(need, connector_contract(need, guarantee))
                .expect("connector read fact")
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let SqlCompileProgress::Complete(completed) = SqlCompiler::finish(
        connector,
        SqlFactBatch::ConnectorReads(connector_facts),
        &SqlCompileControl::unbounded(),
    )
    .expect("connector round") else {
        panic!("connector facts must complete the plan");
    };
    completed
}

#[test]
fn original_cte_join_on_in_subquery_resolves_optional_runtime_filter_waits() {
    let original = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../tests/sql/correctness/cte/sql/cte_in_where_subquery.sql"
    ));
    let sql = original
        .split("-- query 6\n")
        .nth(1)
        .expect("original query 6")
        .split("-- query 7\n")
        .next()
        .unwrap()
        .replace("${case_db}", "db");
    let sql = sql
        .trim()
        .strip_suffix(';')
        .expect("one terminated suite query");
    fn table(need: &CatalogRelationNeed) -> ResolvedAnalyzerTable {
        let relation = need.relation();
        let (binding, names) = match relation.table.as_str() {
            "t_cte_0" => (101, ["v1", "v2", "v3"]),
            "t_cte_1" => (102, ["v4", "v5", "v6"]),
            other => panic!("unexpected original query relation: {other}"),
        };
        ResolvedAnalyzerTable::from_planner(
            Some(&relation.catalog),
            &relation.namespace,
            TableDef {
                name: relation.table.clone(),
                columns: names
                    .into_iter()
                    .map(|name| novarocks_catalog_types::schema::ColumnDef {
                        name: name.to_owned(),
                        data_type: DataType::Int64,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    })
                    .collect(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: ScanSource::Sql(SqlScanSource::new(
                    SqlTableBindingId::new_for_test(binding),
                    SqlTableIdentity::try_new(
                        relation.catalog.clone(),
                        relation.namespace.clone(),
                        relation.table.clone(),
                    )
                    .unwrap(),
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    },
                )),
            },
        )
    }
    use crate::compiler::JoinDistributionType::Broadcast;
    use novarocks_physical_plan::RuntimeFilterApplyPoint::{NodeInput, ScanSource as ScanPoint};
    // Missing base counts preserve the original join direction. Known
    // counts allow commutation and exercise the original scan wait.
    for (rows, apply_point) in [
        (None, NodeInput { input_ordinal: 0 }),
        (Some(100_000), ScanPoint),
    ] {
        let request = crate::testkit::completion::plan_request(
            installation![Numeric, Value, Aggregate].clone(),
            sql,
            SqlCompileIntent::Query,
            85,
            crate::compiler::SessionOptimizerSettings {
                enable_materialized_view_rewrite: Some(false),
                join_distribution_type: Some(Broadcast),
                ..Default::default()
            },
            SqlCompileControl::unbounded(),
            crate::compiler::DEFAULT_COMPLETION_LIMITS,
        );
        let completed =
            completed_external_sql_with_tables(request, ScanFilterDecision::Exact, table, rows);
        let plan = completed.plan();
        let shared = plan
            .fragments()
            .values()
            .filter_map(|fragment| match fragment.sink() {
                FragmentSink::Multicast { edges } => Some(edges),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(shared.len(), 1, "the original CTE remains shared");
        assert_eq!(
            shared[0].len(),
            3,
            "IN null semantics use three CTE branches"
        );
        for edge in shared[0].iter() {
            let branch = &plan.fragments()[&plan.edges()[edge].destination.fragment];
            assert!(
                branch
                    .nodes()
                    .values()
                    .any(|node| matches!(node.kind, NodeKind::Aggregate { .. })),
                "each shared branch drains its CTE input before publishing output"
            );
        }
        assert!(
            !plan.runtime_filters().is_empty(),
            "the original equijoins must retain their optional runtime filters"
        );
        for filter in plan.runtime_filters().values() {
            for consumer in &filter.consumers {
                assert_eq!(
                    consumer.activation,
                    novarocks_physical_plan::RuntimeFilterConsumerActivation::BlockingSnapshot,
                    "absorbing all shared branches lets the filter build finish independently"
                );
                assert_eq!(consumer.apply_point, apply_point);
            }
        }
    }
}

#[test]
fn verbose_scan_reports_min_max_eligibility_for_canonical_byte_views() {
    fn table_with_views(need: &CatalogRelationNeed) -> ResolvedAnalyzerTable {
        let relation = need.relation();
        let mut planner = resolved_table(need).planner;
        planner.columns.extend(
            [("pad", DataType::Utf8View), ("raw", DataType::BinaryView)]
                .into_iter()
                .map(
                    |(name, data_type)| novarocks_catalog_types::schema::ColumnDef {
                        name: name.to_owned(),
                        data_type,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    },
                ),
        );
        ResolvedAnalyzerTable::from_planner(Some(&relation.catalog), &relation.namespace, planner)
    }

    let completed = completed_external_sql_with_tables(
        request(
            "select order_key, pad, raw from orders",
            SqlCompileIntent::Explain {
                level: ExplainLevel::Verbose,
                analyze: false,
            },
            86,
        ),
        ScanFilterDecision::Exact,
        table_with_views,
        None,
    );
    let contract = completed.render_explain_lines().unwrap();
    // Use the scan's actual value IDs, independent of the EXPLAIN formatter.
    let outputs = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            novarocks_physical_plan::NodeKind::Scan {
                connector_outputs, ..
            } => Some(connector_outputs),
            _ => None,
        })
        .expect("one scan");
    assert_eq!(outputs.len(), 3);
    let ids = outputs
        .iter()
        .map(|(_, value)| format!("v{}", value.get()))
        .collect::<Vec<_>>();
    let expected = format!("connector-outputs=[{}],", ids.join(", "));
    assert!(
        contract
            .iter()
            .any(|line| line.trim_start().starts_with(&expected)),
        "{contract:#?}"
    );
    for (i, id) in ids.iter().enumerate() {
        assert!(
            contract.iter().any(
                |line| line.contains(&format!("connector-output[{i}] column="))
                    && line
                        .split_once(" -> ")
                        .is_some_and(
                            |(_, output)| output.split(['{', ' ']).next() == Some(id.as_str())
                        )
            ),
            "{contract:#?}"
        );
    }
    assert!(contract.iter().any(|line| line.contains("type=Utf8View")));
    assert!(contract.iter().any(|line| line.contains("type=BinaryView")));
    let lines = crate::compiler::render_completed_plan_tree(
        completed.plan(),
        ExplainLevel::Verbose,
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(
        lines.iter().any(|line| line.trim() == "min-max stats"),
        "{lines:#?}"
    );
}

#[test]
fn io_estimate_is_available_on_the_real_values_root_before_fragment_building() {
    use crate::explain::estimate_facts::{IoEstimate, root_estimate, scan_estimate};
    let control = crate::optimizer::test_optimizer_control();
    let query = novarocks_sql_parser::parser::parse_query("SELECT 1").unwrap();
    let (resolved, registry, mut factory) = crate::analyzer::analyze(
        sql_catalog![Value],
        &query,
        &crate::planning::catalog::PlannerMemoryCatalog::default(),
        "default",
    )
    .unwrap();
    let logical = crate::planner::plan_query(
        resolved,
        registry,
        &Default::default(),
        &mut factory,
        control,
    )
    .unwrap();
    let mut arena = crate::optimizer::scalar::ScalarArena::new();
    let expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical, &mut arena, control,
    )
    .unwrap();
    let winner = crate::optimizer::optimize_with_test_table_statistics(
        expr,
        arena,
        &Default::default(),
        factory,
        vec![],
        &Default::default(),
    )
    .unwrap();
    let physical = crate::planner::optimizer_bridge::to_physical_plan(&winner, control).unwrap();
    let estimate = serde_json::to_value(root_estimate(&physical)).unwrap();
    assert_eq!(estimate["outputRowCount"], 1.);
    assert!(estimate["cpuCost"].is_number());
    assert_eq!(scan_estimate(&physical), IoEstimate::default());
}

#[test]
fn completed_display_annotations_are_rendered_explicitly() {
    let annotation = SqlDisplayAnnotation::try_new("optimizer", "stable").expect("annotation");
    let mut lines = ExplainRenderOutput::new(ExplainRenderBudget::default());

    render_display_annotations(&[annotation], &mut lines).expect("display annotations");
    let rendered = lines.finish().join("\n");

    assert!(rendered.contains("DISPLAY ANNOTATIONS"), "{rendered}");
    assert!(rendered.contains("optimizer=stable"), "{rendered}");
}

#[test]
fn completed_renderer_exposes_final_runtime_filter_bindings() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        38,
    );
    let (&fragment_id, fragment) = completed
        .plan()
        .fragments()
        .first_key_value()
        .expect("fragment");
    let value = fragment.nodes()[&fragment.root()].output.columns[0];
    let endpoint = novarocks_physical_plan::RuntimeFilterEndpoint {
        fragment: fragment_id,
        node: fragment.root(),
        values: Box::from([value]),
    };
    let filter = novarocks_physical_plan::RuntimeFilter {
        id: novarocks_physical_plan::RuntimeFilterId::new(7),
        domain: novarocks_physical_plan::RuntimeFilterDomain::Ordered {
            key: novarocks_physical_plan::RuntimeFilterOrderKey {
                ty: novarocks_physical_plan::ValueType::new(DataType::Int64, false),
                direction: novarocks_physical_plan::SortDirection::Ascending,
                null_ordering: novarocks_physical_plan::NullOrdering::Last,
            },
            inclusive: true,
            comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        producer: novarocks_physical_plan::RuntimeFilterProducer {
            endpoint: endpoint.clone(),
            apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeOutput,
            target: novarocks_physical_plan::RuntimeFilterProducerTarget::AggregateTopNKey {
                group_key_ordinal: 0,
                topn: fragment.root(),
                phase: novarocks_physical_plan::TopNPhase::Single,
                order_key_ordinal: 0,
                limit: 2,
                offset: 0,
                direction: novarocks_physical_plan::SortDirection::Ascending,
                null_ordering: novarocks_physical_plan::NullOrdering::Last,
            },
        },
        consumers: Box::from([novarocks_physical_plan::RuntimeFilterConsumer {
            endpoint,
            apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([
                novarocks_physical_plan::RuntimeFilterArtifactCapability::OrderedRange,
            ]),
            activation: novarocks_physical_plan::RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: novarocks_physical_plan::LateApplyGranularity::Batch,
            },
            target: novarocks_physical_plan::RuntimeFilterConsumerTarget::AggregateTopNScan,
        }]),
        policy: novarocks_physical_plan::RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 4096,
        },
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut lines =
        ExplainRenderOutput::new_observed(ExplainRenderBudget::default(), &control).unwrap();
    let context =
        RenderContext::new(completed.plan(), ExplainLevel::Verbose, None, &mut lines).unwrap();
    render_runtime_filter(&context, &filter, &mut lines).expect("runtime filter");
    let rendered = lines.finish().join("\n");

    assert!(
            rendered.contains("domain = OrderedBound(key=Int64 ASC NULLS LAST, inclusive=true, comparator=novarocks.scalar-order.v1)"),
            "{rendered}"
        );
    assert!(rendered.contains("producer binding"), "{rendered}");
    assert!(rendered.contains("consumer binding"), "{rendered}");
    assert!(
        rendered.contains("target = AggregateTopNKey(group_key_ordinal=0, topn=n"),
        "{rendered}"
    );
    assert!(
        rendered.contains("activation = NonBlockingLive(batch)"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("top-N ordered bound channel"),
        "{rendered}"
    );

    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut lines =
        ExplainRenderOutput::new_observed(ExplainRenderBudget::default(), &control).unwrap();
    let analyze = RenderContext::new(
        completed.plan(),
        ExplainLevel::Analyze { verbose: false },
        None,
        &mut lines,
    )
    .unwrap();
    render_runtime_filter(&analyze, &filter, &mut lines).expect("runtime filter");
    let analyzed = lines.finish().join("\n");
    assert!(
        analyzed.contains("top-N ordered bound channel 7"),
        "{analyzed}"
    );
    assert!(analyzed.contains(&rendered), "{analyzed}");
}

#[test]
fn completed_renderer_defines_expression_dag_once_with_explicit_grouping() {
    let completed = completed_sql(
        "select x * (y + z) as answer from (values (1, 2, 3), (4, 5, 6)) t(x, y, z)",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        40,
    );
    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");
    let expression_count = completed
        .plan()
        .fragments()
        .values()
        .map(|fragment| {
            fragment
                .nodes()
                .values()
                .filter_map(|node| node.expressions.as_ref())
                .map(|unit| unit.definitions().len())
                .sum::<usize>()
        })
        .sum::<usize>();
    let definition_count = rendered
        .lines()
        .filter(|line| {
            let line = line.trim_start();
            line.starts_with('n')
                && line.contains(":e")
                && line.contains(" = ")
                && line.contains(" : ")
        })
        .count();
    assert_eq!(definition_count, expression_count, "{rendered}");
    // Local definition zero in two real node units must remain distinct
    // in the contract listing; the DAG itself is never flattened.
    let (first, second) = completed
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            let mut owners = fragment
                .nodes()
                .values()
                .filter(|node| {
                    node.expressions.as_ref().is_some_and(|unit| {
                        unit.definitions()
                            .first()
                            .is_some_and(|definition| definition.id == ExprId::new(0))
                    })
                })
                .map(|node| node.id);
            Some((owners.next()?, owners.next()?))
        })
        .expect("VALUES and its Project retain separate expression units");
    for owner in [first, second] {
        let label = format!("{} = ", DefinitionRef(owner, ExprId::new(0)));
        assert!(
            rendered
                .lines()
                .any(|line| line.trim_start().starts_with(&label)),
            "{rendered}"
        );
    }

    use novarocks_expression_types::ExprKind;
    use novarocks_scalar_types::{
        FunctionArgumentType, FunctionIntrinsicRowError, OperatorFunction,
    };

    let (owner, unit, multiply) = completed
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| {
                let unit = node.expressions.as_ref()?;
                let multiply = unit.definitions().iter().find(|expression| {
                    matches!(&expression.kind, ExprKind::FunctionCall { function, .. }
                            if function.function_id == OperatorFunction::Multiply.function_id())
                })?;
                Some((node.id, unit, multiply))
            })
        })
        .expect("multiply expression");
    let ExprKind::FunctionCall {
        function: multiply_binding,
        args,
    } = &multiply.kind
    else {
        unreachable!("multiply is a function call");
    };
    let [x, add_id] = args.as_ref() else {
        panic!("multiply must consume x and the grouped addition");
    };
    let add = unit.definition(*add_id).expect("grouped addition");
    let ExprKind::FunctionCall {
        function: add_binding,
        args,
    } = &add.kind
    else {
        panic!("the right multiply operand must be an addition");
    };
    assert_eq!(add_binding.function_id, OperatorFunction::Add.function_id());
    let [y, z] = args.as_ref() else {
        panic!("addition must consume y and z");
    };
    let [input] = unit.ports() else {
        panic!("the projection must retain its original input port");
    };
    let [(input_x, _), (input_y, _), (input_z, _)] = input.values.as_ref() else {
        panic!("the projection input must expose x, y, and z");
    };
    for (operand, expected) in [(x, input_x), (y, input_y), (z, input_z)] {
        assert_eq!(
            unit.definition(*operand)
                .expect("input definition")
                .kind
                .input_value(),
            Some(*expected),
        );
    }
    for (definition, binding, left, right) in [
        (add, add_binding, y, z),
        (multiply, multiply_binding, x, add_id),
    ] {
        assert_eq!(definition.ty, binding.result_type);
        let [
            FunctionArgumentType::Value(left_type),
            FunctionArgumentType::Value(right_type),
        ] = &binding.argument_types[..]
        else {
            panic!("arithmetic must retain two selected value types");
        };
        assert_eq!(left_type, &unit.definition(*left).expect("left operand").ty);
        assert_eq!(
            right_type,
            &unit.definition(*right).expect("right operand").ty
        );
        let use_id = unit
            .control_flow()
            .uses()
            .iter()
            .find_map(|(id, invocation)| (invocation.definition == definition.id).then_some(id))
            .expect("arithmetic call use");
        assert_eq!(
            unit.claims()[use_id].effects.own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
    }
    for (definition, left, op, right) in [(add.id, *y, "+", *z), (multiply.id, *x, "*", *add_id)] {
        assert!(
            rendered.contains(&format!(
                "{} = ({} {op} {})",
                DefinitionRef(owner, definition),
                DefinitionRef(owner, left),
                DefinitionRef(owner, right)
            )),
            "{rendered}"
        );
    }
}

#[test]
fn bounded_writer_rejects_large_single_fields_and_wide_hex() {
    let huge = "x".repeat(1024 * 1024);
    let mut text =
        ExplainRenderOutput::new(ExplainRenderBudget::try_new(4, 128).expect("small budget"));
    assert!(text.push(format_args!("{}", quote_text(&huge))).is_err());

    let bytes = vec![0xab; 128 * 1024];
    let mut hex =
        ExplainRenderOutput::new(ExplainRenderBudget::try_new(4, 128).expect("small budget"));
    assert!(hex.push(format_args!("{}", format_hex(&bytes))).is_err());
}

#[test]
fn wide_values_and_deep_join_chains_remain_budgeted_and_iterative() {
    let values = (0..256).map(|_| "1").collect::<Vec<_>>().join(",");
    let completed = completed_sql(
        &format!("select * from (values ({values})) t"),
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        46,
    );
    assert!(matches!(
        completed.render_explain_lines_with_budget(
            ExplainRenderBudget::try_new(4096, 512).expect("small budget")
        ),
        Err(SqlCompileError::InvalidRequest(message)) if message.contains("exceeds budget")
    ));

    let seed = completed_sql(
        "select 1 limit 1",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Normal,
            analyze: false,
        },
        47,
    );
    let fragment_id = FragmentId::new(0);
    let mut builder = novarocks_physical_plan::FragmentBuilder::new(fragment_id);
    let root = builder.reserve_node_id().expect("values node id");
    let ty = novarocks_physical_plan::ValueType::new(DataType::Int64, false);
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let kind = crate::test_constants::insert(&mut constants, crate::test_constants::i64(1)(&ty));
    let expression = builder
        .unit(root)
        .unwrap()
        .add(None, ty.clone(), kind)
        .expect("constant expression");
    let expression = builder
        .unit(root)
        .unwrap()
        .root(
            expression,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::AllPorts,
        )
        .unwrap();
    let value = builder
        .add_value(
            ty.clone(),
            novarocks_physical_plan::ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 0,
            },
        )
        .expect("values output");
    let properties = novarocks_physical_plan::PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Single,
        distribution: novarocks_physical_plan::Distribution::Singleton,
        row_multiplicity: novarocks_physical_plan::RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: root,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties.clone(),
            output: novarocks_physical_plan::OutputPort {
                node: root,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .expect("values node");
    let ports = builder.node_ports(root).unwrap();
    let draft = builder.take_unit_builder(root).unwrap();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder
        .install_unit(root, std::sync::Arc::new(unit))
        .unwrap();
    let mut root = root;
    let mut output = novarocks_physical_plan::OutputPort {
        node: root,
        columns: Box::from([value]),
    };
    for _ in 0..4_000 {
        let node = builder.reserve_node_id().expect("deep node id");
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: node,
                inputs: Box::from([root]),
                required_inputs: Box::from([novarocks_physical_plan::PhysicalProperties {
                    local: novarocks_physical_plan::LocalLayout::Unknown,
                    ..properties.clone()
                }]),
                output_properties: properties.clone(),
                output: novarocks_physical_plan::OutputPort {
                    node,
                    columns: output.columns.clone(),
                },
                kind: NodeKind::Limit {
                    limit: Some(1),
                    offset: 0,
                    phase: novarocks_physical_plan::LimitPhase::Single,
                },
            })
            .expect("deep limit node");
        root = node;
        output.node = node;
    }
    let deep_fragment = builder
        .finish_definition(
            root,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("deep fragment");
    let mut plan = novarocks_physical_plan::PlanBuilder::new(seed.plan().version())
        .with_constant_pools(constants);
    plan.add_fragment(deep_fragment)
        .expect("deep fragment in plan");
    plan.set_result_port(novarocks_physical_plan::ResultPort {
        fragment: fragment_id,
        output,
        fields: Box::from([novarocks_physical_plan::ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::Plain,
            name: "one".into(),
            alias: None,
            value,
            ty,
        }]),
    })
    .expect("deep result port");
    let deep = plan
        .finish_observed(&crate::compiler::SqlCompileControl::unbounded())
        .expect("deep complete plan");
    let rendered = render_plan(
        &seed,
        &deep,
        ExplainLevel::Normal,
        None,
        ExplainRenderBudget::default(),
    )
    .expect("iterative deep render");
    assert!(rendered.len() > 4_000, "deep chain must be fully rendered");
}

#[test]
fn connector_guarantee_and_residual_facts_change_the_complete_explain() {
    // Use a BIGINT literal to isolate connector negotiation from cast folding.
    let sql = "select order_key from orders where order_key > 2147483648";
    let exact = completed_external_sql(sql, 60, ScanFilterDecision::Exact)
        .render_explain_lines()
        .expect("exact connector explain")
        .join("\n");
    let pruning = completed_external_sql(sql, 60, ScanFilterDecision::PruningOnly)
        .render_explain_lines()
        .expect("pruning connector explain")
        .join("\n");

    assert_ne!(exact, pruning);
    assert!(exact.contains("sql_guarantee=exact"), "{exact}");
    assert!(!exact.contains("residual root="), "{exact}");
    assert!(pruning.contains("sql_guarantee=pruning-only"), "{pruning}");
    assert!(pruning.contains("residual root=n"), "{pruning}");
    assert!(
        pruning.contains("occurrence=cr0, relation=data"),
        "{pruning}"
    );
    assert!(pruning.contains("relation-field[0] column="), "{pruning}");
    assert!(pruning.contains("connector-output[0] column="), "{pruning}");
    assert!(
            pruning.contains("connector-read={connector=iceberg, catalog=lakehouse, catalog-version=0303030303030303, input-version="),
            "{pruning}"
        );
    assert!(
        pruning.contains("input-version={bytes=1, digest="),
        "{pruning}"
    );
    assert!(
        pruning.contains(&format!("selection-digest={}", "08".repeat(32))),
        "{pruning}"
    );
}

#[test]
fn connector_diagnostics_render_binding_category_and_payload_facts() {
    let binding = connector_binding();
    let payload = encoded(&binding, ConnectorCodecCategory::ReadColumn);
    let description = format!(
        "{{connector=iceberg, catalog=lakehouse, catalog-version=0303030303030303, category=read-column, bytes=1, digest={}}}",
        digest_bytes(payload.payload())
    );
    assert_eq!(ConnectorPayloadDisplay(&payload).to_string(), description);

    let origin = novarocks_physical_plan::ValueOrigin::ConnectorField {
        scan_node: NodeId::new(7),
        field: ConnectorColumnReference {
            column_payload: payload,
        },
    };
    assert_eq!(
        ValueOriginDisplay(&origin).to_string(),
        format!("connector-field(scan=n7, column={description})")
    );
}

#[test]
fn analyze_profile_is_bound_to_plan_version_and_exact_node_key() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Analyze { verbose: false },
            analyze: true,
        },
        33,
    );
    let profile = exact_profile(
        &completed,
        SqlExplainOperatorMetrics::new(1, 7, Some(8)).into(),
        SqlExplainFragmentMetrics::new(7, 2).into(),
    );
    let rendered =
        explain_completed_plan_analyze(&completed, &profile, ExplainRenderBudget::default())
            .expect("version-bound profile")
            .join("\n");
    assert!(rendered.contains("act={rows=1"), "{rendered}");
    assert!(rendered.contains("Profile: active=7ns"), "{rendered}");

    let mismatched = SqlCompletedExplainProfile::try_new(
        PlanVersionId::try_new([34; 16]).expect("other version"),
        profile
            .operators
            .iter()
            .map(|(key, metrics)| (*key, metrics.clone()))
            .collect(),
        profile
            .fragments
            .iter()
            .map(|(fragment, metrics)| (*fragment, *metrics))
            .collect(),
    )
    .expect("mismatched profile");
    assert!(matches!(
        explain_completed_plan_analyze(&completed, &mismatched, ExplainRenderBudget::default()),
        Err(SqlCompileError::InvalidRequest(_))
    ));
}

#[test]
fn analyze_profile_requires_exact_fragment_and_operator_coverage() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Analyze { verbose: false },
            analyze: true,
        },
        43,
    );
    let mut missing_operator = exact_profile(
        &completed,
        SqlExplainOperatorMetrics::new(1, 2, Some(3)).into(),
        SqlExplainFragmentMetrics::new(4, 5).into(),
    );
    missing_operator
        .operators
        .pop_first()
        .expect("operator fact");
    assert!(matches!(
        completed.render_explain_analyze_lines(&missing_operator),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("operator coverage mismatch") && message.contains("missing=[")
    ));

    let mut extra_fragment = exact_profile(
        &completed,
        SqlExplainOperatorMetrics::new(1, 2, Some(3)).into(),
        SqlExplainFragmentMetrics::new(4, 5).into(),
    );
    extra_fragment.fragments.insert(
        FragmentId::new(u32::MAX),
        SqlExplainFragmentMetrics::new(0, 0).into(),
    );
    assert!(matches!(
        completed.render_explain_analyze_lines(&extra_fragment),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("fragment coverage mismatch") && message.contains("extra=[")
    ));

    let mut missing_fragment = exact_profile(
        &completed,
        SqlExplainOperatorMetrics::new(1, 2, Some(3)).into(),
        SqlExplainFragmentMetrics::new(4, 5).into(),
    );
    missing_fragment
        .fragments
        .pop_first()
        .expect("fragment fact");
    assert!(matches!(
        completed.render_explain_analyze_lines(&missing_fragment),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("fragment coverage mismatch") && message.contains("missing=[")
    ));

    let mut extra_operator = exact_profile(
        &completed,
        SqlExplainOperatorMetrics::new(1, 2, Some(3)).into(),
        SqlExplainFragmentMetrics::new(4, 5).into(),
    );
    let fragment = *completed
        .plan()
        .fragments()
        .keys()
        .next()
        .expect("fragment");
    extra_operator.operators.insert(
        SqlExplainNodeKey::new(fragment, NodeId::new(u32::MAX)),
        SqlExplainOperatorMetrics::new(0, 0, Some(0)).into(),
    );
    assert!(matches!(
        completed.render_explain_analyze_lines(&extra_operator),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("operator coverage mismatch") && message.contains("extra=[")
    ));

    let key = *extra_operator
        .operators
        .keys()
        .next()
        .expect("operator key");
    assert!(matches!(
        SqlCompletedExplainProfile::try_new(
            completed.plan().version(),
            vec![
                (key, SqlExplainOperatorMetrics::new(0, 0, Some(0)).into()),
                (key, SqlExplainOperatorMetrics::new(0, 0, Some(0)).into())
            ],
            Vec::new()
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("repeats a fragment/node key")
    ));
    assert!(matches!(
        SqlCompletedExplainProfile::try_new(
            completed.plan().version(),
            Vec::new(),
            vec![
                (fragment, SqlExplainFragmentMetrics::new(0, 0).into()),
                (fragment, SqlExplainFragmentMetrics::new(0, 0).into())
            ]
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("repeats a fragment key")
    ));
}

#[test]
fn lane_input_reports_actual_denominator_and_population_deviation() {
    for (nonempty, sum, sum_squares, expected) in [
        (1, 6, 36, "nonempty=1/4, avg=1.50, relative-stddev=173.21%"),
        (3, 6, 14, "nonempty=3/4, avg=1.50, relative-stddev=74.54%"),
        (
            0,
            0,
            0,
            "nonempty=0/4, avg=0.00, relative-stddev=not applicable",
        ),
    ] {
        assert_eq!(
            LaneInputDisplay(&SqlExplainLaneInput::Complete {
                instances: 4,
                nonempty,
                sum,
                sum_squares
            })
            .to_string(),
            expected
        );
    }
    assert_eq!(
        LaneInputDisplay(&SqlExplainLaneInput::Incomplete).to_string(),
        "incomplete"
    );
    assert_eq!(
        LaneInputDisplay(&SqlExplainLaneInput::Unavailable).to_string(),
        "unavailable"
    );
    assert_eq!(
        LaneInputDisplay(&SqlExplainLaneInput::NotApplicable).to_string(),
        "not applicable"
    );
}

#[test]
fn an_ordered_limit_keeps_two_coverage_keys_and_one_merging_receiver() {
    let sql = "SELECT order_key FROM orders ORDER BY order_key DESC NULLS FIRST OFFSET 2 LIMIT 2";
    let completed = completed_external_sql_with_tables(
        request(
            sql,
            SqlCompileIntent::Explain {
                level: ExplainLevel::Analyze { verbose: false },
                analyze: true,
            },
            81,
        ),
        ScanFilterDecision::Exact,
        resolved_table,
        Some(30),
    );
    let plan = completed.plan();
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.merge_keys.is_some())
        .unwrap();
    let fragment_id = edge.destination.fragment;
    let receiver = edge.destination.node;
    let limit = plan.fragments()[&fragment_id]
        .nodes()
        .values()
        .find(|node| {
            matches!(
                node.kind,
                NodeKind::Limit {
                    phase: novarocks_physical_plan::LimitPhase::OrderedFinal,
                    ..
                }
            ) && node.inputs.as_ref() == [receiver]
        })
        .unwrap();
    let tree = crate::explain::completed_tree::render_completed_plan_tree(
        plan,
        ExplainLevel::Verbose,
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
    .join("\n");
    assert!(
        tree.contains("MERGING-EXCHANGE [") && tree.contains("DESC NULLS FIRST"),
        "{tree}"
    );
    assert!(
        tree.contains("LOCAL TOP-N (limit=4, offset=0)")
            && tree.contains("LIMIT (limit=2, offset=2)"),
        "{tree}"
    );
    let mut profile = exact_profile(
        &completed,
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::RuntimeDidNotReport),
        SqlExplainFragmentMetrics::default().into(),
    );
    let source_key = SqlExplainNodeKey::new(fragment_id, receiver);
    profile.operators.insert(
        source_key,
        SqlExplainOperatorMetrics::for_merge(vec![
            SqlExplainMergeTask {
                scope: "Task (stage=2 task=1)".to_owned(),
                received: Some(5),
                merged: Some(4),
                skipped: Some(2),
                output: Some(2),
                time_ns: Some(711),
                peak_bytes: Some(13),
                ..Default::default()
            },
            SqlExplainMergeTask {
                scope: "Task (stage=2 task=2)".to_owned(),
                skipped: Some(0),
                counters_truncated: true,
                ..Default::default()
            },
        ])
        .into(),
    );
    // Two Tasks of four lanes merged the candidates of one source fragment.
    let sender = &plan.fragments()[&edge.source.fragment];
    let merge = sender.root();
    assert!(matches!(
        sender.nodes()[&merge].kind,
        NodeKind::LocalExchange(novarocks_physical_plan::LocalExchange::MergeLanes { .. })
    ));
    profile.operators.insert(
        SqlExplainNodeKey::new(edge.source.fragment, merge),
        SqlExplainOperatorMetrics::new(8, 0, Some(0))
            .with_lane_inputs(BTreeMap::from([(
                format!("LOCAL_MERGE_SINK (id={})", merge.get()),
                SqlExplainLaneInput::Complete {
                    instances: 8,
                    nonempty: 5,
                    sum: 17,
                    sum_squares: 63,
                },
            )]))
            .into(),
    );
    let text = completed
        .render_explain_analyze_lines(&profile)
        .unwrap()
        .join("\n");
    assert_eq!(
        text.matches("local-merge: lanes=8, input-rows=17, output-rows=8")
            .count(),
        1,
        "{text}"
    );
    assert_eq!(
        text.matches("fused with MERGING-EXCHANGE").count(),
        1,
        "{text}"
    );
    assert_eq!(
        text.matches(
            "receivedRows=5, mergedRows=4, skippedRows=2, rows=2, time=711ns, peak-mem=13B"
        )
        .count(),
        1,
        "{text}"
    );
    assert!(text.contains("mergedRows=unavailable, skippedRows=0, rows=unavailable, time=unavailable, peak-mem=unavailable, counters-truncated"),"{text}");
    for key in [source_key, SqlExplainNodeKey::new(fragment_id, limit.id)] {
        let mut missing = profile.clone();
        missing.operators.remove(&key).unwrap();
        assert!(
            matches!(completed.render_explain_analyze_lines(&missing),Err(SqlCompileError::InvalidRequest(message)) if message.contains("operator coverage mismatch"))
        );
    }
}
