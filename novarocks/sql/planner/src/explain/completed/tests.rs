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

use crate::fixtures::{category_payload as encoded, connector_binding};
use crate::testkit::completion::{display_request, exact_profile};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorCodecCategory;
use novarocks_physical_plan::{
    ConnectorColumnReference, PipelineDopDomain, PlanVersionId, PredicateGuaranteeKind,
};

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

    display_request(installation.clone(), sql, intent, version_byte)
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

/// Deep legal source must exit through the original compiler result or its
/// existing physical expression-depth admission, including ordinary drop.
#[test]
fn deep_scalar_source_returns_a_plan_or_the_existing_physical_depth_error() {
    use crate::compiler::CompletionProtocolError;
    use novarocks_expression_types::UnitError;
    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    use novarocks_physical_plan::{ValidationErrorCategory, ValidationErrors};
    use novarocks_scalar_types::ExpressionControlFlowError;

    fn original_depth_rejection(message: &str) -> bool {
        let prefix = "physical plan retains 1 validation error(s); [resource-limit] fragments[";
        let Some(rest) = message.strip_prefix(prefix) else {
            return false;
        };
        let Some((fragment, detail)) = rest.split_once("].expressions: ") else {
            return false;
        };
        !fragment.is_empty()
            && fragment.bytes().all(|byte| byte.is_ascii_digit())
            && detail
                == format!(
                    "expression semantic depth exceeds {}",
                    novarocks_physical_plan::PlanLimits::FROZEN.expression_semantic_depth
                )
    }

    const DEPTH: usize = 5_000;
    let baseline = completed_sql(
        "SELECT abs(x) AS result FROM (VALUES (1)) AS t(x)",
        SqlCompileIntent::Query,
        7,
    );
    let expected = baseline.plan().result_port().expect("baseline result port");
    assert_eq!(expected.fields.len(), 1);
    assert_eq!(expected.fields[0].alias.as_deref(), Some("result"));
    let sql = format!(
        "SELECT {}x{} AS result FROM (VALUES (1)) AS t(x)",
        "abs(".repeat(DEPTH),
        ")".repeat(DEPTH),
    );
    // A self-contained query can reach physical validation while preparing
    // the first completion step, before start consumes that step.
    let result = complete_sql_progress(&sql, SqlCompileIntent::Query, 7);
    match result {
        Ok(SqlCompileProgress::Complete(completed)) => {
            let actual = completed.plan().result_port().expect("deep result port");
            assert_eq!(actual.fields.len(), expected.fields.len());
            assert_eq!(actual.fields[0].alias, expected.fields[0].alias);
            assert_eq!(actual.fields[0].ty, expected.fields[0].ty);
            eprintln!(
                "Deep source completed with {} fragment(s)",
                completed.plan().fragments().len()
            );
            drop(completed);
        }
        Err(SqlCompileProgressError::Compile(SqlCompileError::CompilationSource(source))) => {
            let unit_depth = ExpressionControlFlowError::TooDeep.failure_fact();
            if source.failure_fact() == unit_depth {
                return;
            }
            if matches!(
                source.downcast_ref::<UnitError>(),
                Some(UnitError::Resource(
                    "expression semantic depth exceeds the caller limit"
                ))
            ) {
                assert_eq!(source.failure_fact().class(), FailureClass::Resource);
                assert_eq!(
                    source.failure_fact().reason().domain(),
                    domain::EXPRESSION_CONTRACT.get()
                );
                return;
            }
            let errors = source
                .downcast_ref::<ValidationErrors>()
                .unwrap_or_else(|| panic!("unexpected deep-source compiler cause: {source:?}"));
            let [error] = errors.errors() else {
                panic!("expected one original physical depth refusal: {errors}");
            };
            assert_eq!(error.category(), ValidationErrorCategory::ResourceLimit);
            assert_eq!(source.failure_fact().class(), FailureClass::Resource);
            assert_eq!(
                source.failure_fact().reason().domain(),
                domain::PHYSICAL_PLAN.get()
            );
            assert!(original_depth_rejection(&errors.to_string()), "{errors}");
        }
        Err(SqlCompileProgressError::Protocol(CompletionProtocolError::PlanValidation(
            message,
        ))) => {
            assert!(original_depth_rejection(&message), "{message}");
            eprintln!("Deep source rejected at original physical admission: {message}");
        }
        Ok(SqlCompileProgress::Incomplete(_)) => {
            panic!("self-contained source requires no external facts")
        }
        Err(error) => panic!("unexpected deep-source compiler error: {error}"),
    }
    drop(baseline);
}

/// Shapes that generated SQL actually produces at scale.
///
/// Every structural bound that can refuse a plan needs the symmetric
/// evidence: not only that it rejects what it should, but that no
/// legitimate query trips it. A dashboard filter panel, an ORM `IN`
/// expansion and a wide `UNION ALL` are ordinary queries, and a bound that
/// refuses one is a user-visible loss of function rather than a slow path.
fn generated_sql_corpus() -> Vec<(&'static str, String)> {
    let conjuncts = (0..512)
        .map(|i| format!("c0 <> {i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let disjuncts = (0..512)
        .map(|i| format!("(c0 = {i} AND c1 = {i})"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let in_list = (0..4096)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let union_all = (0..256)
        .map(|i| format!("SELECT {i} AS c0"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let wide_projection = (0..1024)
        .map(|i| format!("c0 + {i} AS p{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut nested = "SELECT c0 FROM (VALUES (1)) AS t(c0)".to_string();
    for _ in 0..64 {
        nested = format!("SELECT c0 FROM ({nested}) AS s");
    }
    vec![
        (
            "wide filter panel",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {conjuncts}"),
        ),
        (
            "generated disjunction",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {disjuncts}"),
        ),
        (
            "orm in expansion",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE c0 IN ({in_list})"),
        ),
        ("wide union all", union_all),
        (
            "wide projection",
            format!("SELECT {wide_projection} FROM (VALUES (1, 2)) AS t(c0, c1)"),
        ),
        ("deeply nested subqueries", nested),
    ]
}

/// Ordinary wide AND/OR chains complete on a bounded planning stack.
/// The 20,000-term witness also reaches the original typed control limit
/// when its physical expression unit exceeds the reference budget.
#[test]
fn wide_boolean_chains_compile_through_the_original_complete_pipeline() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_wide_boolean_chains_compile)
        .expect("spawn")
        .join()
        .expect("wide Boolean compilation thread");
}

fn check_wide_boolean_chains_compile() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_scalar_types::ExpressionControlFlowError;

    let baseline = completed_sql(
        "SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1)",
        SqlCompileIntent::Query,
        7,
    );
    let expected = baseline.plan().result_port().expect("baseline result port");
    assert_eq!(expected.fields.len(), 1);
    for (keyword, count) in [("AND", 4_097), ("OR", 4_097), ("OR", 20_000)] {
        let conditions = (0..count)
            .map(|index| format!("c0 <> {index}"))
            .collect::<Vec<_>>()
            .join(&format!(" {keyword} "));
        let sql = format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {conditions}");
        let completed = match complete_sql_progress(&sql, SqlCompileIntent::Query, 7) {
            Ok(SqlCompileProgress::Complete(completed)) => completed,
            Err(SqlCompileProgressError::Compile(SqlCompileError::CompilationSource(source)))
                if count == 20_000 =>
            {
                assert_eq!(
                    source.failure_fact(),
                    ExpressionControlFlowError::TooManyItems.failure_fact()
                );
                continue;
            }
            _ => panic!("expected a completed {keyword} plan at {count} terms"),
        };
        let physical = completed.plan();
        assert!(!physical.fragments().is_empty(), "{keyword}");
        let actual = physical.result_port().expect("wide result port");
        assert_eq!(actual.fields.len(), expected.fields.len(), "{keyword}");
        assert_eq!(actual.fields[0].name, expected.fields[0].name, "{keyword}");
        assert_eq!(actual.fields[0].ty, expected.fields[0].ty, "{keyword}");
        // Both the completed product and its intermediate owners must exit.
        drop(completed);
    }
}

#[test]
fn generated_sql_shapes_are_not_refused_by_a_structural_bound() {
    // Match a bounded production planning stack instead of masking deep
    // recursive walks with the former 64 MiB test-only stack.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_generated_sql_shapes)
        .expect("spawn")
        .join()
        .expect("corpus thread");
}

fn check_generated_sql_shapes() {
    for (name, sql) in generated_sql_corpus() {
        let plan = completed_sql(&sql, SqlCompileIntent::Query, 7);
        let physical = plan.plan();
        // Record the headroom, so a future bound change shows which shape
        // is closest to it rather than only that something broke.
        let nodes = physical
            .fragments()
            .values()
            .map(|fragment| fragment.nodes().len())
            .max()
            .unwrap_or(0);
        let expressions = physical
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
            .max()
            .unwrap_or(0);
        let values = physical
            .fragments()
            .values()
            .map(|fragment| fragment.values().len())
            .max()
            .unwrap_or(0);
        println!(
            "{name}: fragments={}, max_nodes={nodes}, max_values={values}, max_expressions={expressions}",
            physical.fragments().len(),
        );
        assert!(
            nodes <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_nodes,
            "{name}: {nodes} nodes"
        );
        assert!(
            values <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_values,
            "{name}: {values} values"
        );
        assert!(
            expressions <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_expressions,
            "{name}: {expressions} expressions"
        );
    }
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
    guarantee: PredicateGuaranteeKind,
) -> crate::compiler::ConnectorReadStaticContract {
    crate::fixtures::projected_read_contract(need, guarantee, Box::default())
}

fn completed_external_sql(
    sql: &str,
    version_byte: u8,
    guarantee: PredicateGuaranteeKind,
) -> SqlCompletedPlan {
    completed_external_sql_with_tables(
        sql,
        version_byte,
        guarantee,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        resolved_table,
    )
}

fn completed_external_sql_with_tables(
    sql: &str,
    version_byte: u8,
    guarantee: PredicateGuaranteeKind,
    intent: SqlCompileIntent,
    table: fn(&CatalogRelationNeed) -> ResolvedAnalyzerTable,
) -> SqlCompletedPlan {
    let seed = request(sql, intent, version_byte)
        .try_into_completion()
        .expect("completion request");
    let catalog = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let catalog_needs = match catalog.needs() {
        crate::compiler::SqlNeedBatch::CatalogRelations(needs) => needs,
        other => panic!("expected catalog needs, got {other:?}"),
    };
    let catalog_facts = catalog_needs
        .iter()
        .map(|need| {
            CatalogRelationFact::resolved(need, table(need)).expect("catalog relation fact")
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
                DmlStatisticsEvidence::Missing {
                    binding: need.binding(),
                    label: "iceberg.db.orders".to_string(),
                    reason: "test fixture has no statistics".to_string(),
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
    let completed = completed_external_sql_with_tables(
        sql,
        85,
        PredicateGuaranteeKind::Exact,
        SqlCompileIntent::Query,
        table,
    );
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
            assert_eq!(
                consumer.apply_point,
                novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource
            );
        }
    }
}

#[test]
fn relation_explain_publishes_completion_needs_before_rendering() {
    let request = request(
        "select order_key from orders",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Normal,
            analyze: false,
        },
        30,
    )
    .try_into_completion()
    .expect("completion request");

    assert!(matches!(
        SqlCompiler::start(request, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
        SqlCompileProgress::Incomplete(_)
    ));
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
        "select order_key, pad, raw from orders",
        86,
        PredicateGuaranteeKind::Exact,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        table_with_views,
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
fn ordinary_explain_renders_only_after_completion() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        31,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("complete EXPLAIN")
        .join("\n");

    assert!(rendered.contains("RESULT PORT"), "{rendered}");
    assert_eq!(
        rendered.lines().next().unwrap(),
        format!("PHYSICAL PLAN version={}", "1f".repeat(16))
    );
    assert!(rendered.contains("type=Int32, NOT NULL"), "{rendered}");
    assert!(rendered.contains("VALUE DEFINITIONS"), "{rendered}");
    assert!(rendered.contains("origin="), "{rendered}");
    assert!(rendered.contains("required-input["), "{rendered}");
    assert!(rendered.contains("multiplicity="), "{rendered}");
    assert!(rendered.contains("ordering=["), "{rendered}");
    assert!(rendered.contains("VALUES"), "{rendered}");
    assert!(rendered.contains("stats={rows="), "{rendered}");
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
fn completed_renderer_uses_final_node_contract_semantics() {
    let completed = completed_sql(
        "select sum(x) as total from (values (1), (2)) t(x) where x > 0 order by total limit 1",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        37,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(rendered.contains("EXPRESSION DEFINITIONS"), "{rendered}");
    let (filter, predicate) = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            novarocks_physical_plan::NodeKind::Filter { predicates } => {
                Some((node.id, predicates[0]))
            }
            _ => None,
        })
        .expect("actual Filter root");
    assert!(
        rendered.contains(&format!(
            "predicates[0]: n{}:r{}",
            filter.get(),
            predicate.get()
        )),
        "{rendered}"
    );
    assert!(rendered.contains("HASH AGGREGATE"), "{rendered}");
    assert!(rendered.contains("builtin.aggregate/sum/v1"), "{rendered}");
    let (sort, key) = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            novarocks_physical_plan::NodeKind::Sort { order_by, .. }
            | novarocks_physical_plan::NodeKind::TopN { order_by, .. }
                if !order_by.is_empty() =>
            {
                Some((node.id, order_by[0].expr))
            }
            _ => None,
        })
        .expect("actual ordering root");
    assert!(
        rendered.contains(&format!("order-by=[n{}:r{}", sort.get(), key.get())),
        "{rendered}"
    );
    assert!(rendered.contains("limit=1"), "{rendered}");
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
    let witness = novarocks_physical_plan::RuntimeFilterWitnessId::new(1);
    let coverage = novarocks_physical_plan::RuntimeFilterCoverage {
        nodes: Box::from(
            [novarocks_physical_plan::RuntimeFilterCoverageNode::Witness(
                witness,
            )],
        ),
        root: 0,
    };
    let endpoint = novarocks_physical_plan::RuntimeFilterEndpoint {
        fragment: fragment_id,
        node: fragment.root(),
        values: Box::from([value]),
    };
    let filter = novarocks_physical_plan::RuntimeFilter {
        id: novarocks_physical_plan::RuntimeFilterId::new(7),
        kind: novarocks_physical_plan::RuntimeFilterKind::MinMax,
        domain: novarocks_physical_plan::RuntimeFilterDomain::Ordered {
            key: novarocks_physical_plan::RuntimeFilterOrderKey {
                ty: novarocks_physical_plan::ValueType::new(DataType::Int64, false),
                direction: novarocks_physical_plan::SortDirection::Ascending,
                null_ordering: novarocks_physical_plan::NullOrdering::Last,
            },
            inclusive: true,
            comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        lifecycle: novarocks_physical_plan::RuntimeFilterLifecycle::MonotonicUpdates,
        reduction: novarocks_physical_plan::RuntimeFilterReduction::TightenOrderedBound,
        availability_coverage: coverage.clone(),
        terminal_coverage: coverage,
        equality_witnesses: Box::default(),
        producers: Box::from([novarocks_physical_plan::RuntimeFilterProducer {
            witness,
            endpoint: endpoint.clone(),
            apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeOutput,
            contribution_kinds: Box::from([
                novarocks_physical_plan::RuntimeFilterContributionKind::OrderedBoundUpdate,
                novarocks_physical_plan::RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: novarocks_physical_plan::RuntimeFilterCompletion::ProducerClosed,
            progress: novarocks_physical_plan::RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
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
        }]),
        consumers: Box::from([novarocks_physical_plan::RuntimeFilterConsumer {
            endpoint,
            apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([
                novarocks_physical_plan::RuntimeFilterArtifactCapability::OrderedRange,
            ]),
            activation: novarocks_physical_plan::RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: novarocks_physical_plan::LateApplyGranularity::Batch,
            },
            target: novarocks_physical_plan::RuntimeFilterConsumerTarget::AggregateTopNScanField {
                producer: witness,
            },
        }]),
        policy: novarocks_physical_plan::RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 4096,
            deadline_ms: 100,
            max_retries: 1,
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
    let analyze =
        RenderContext::new(completed.plan(), ExplainLevel::Analyze, None, &mut lines).unwrap();
    render_runtime_filter(&analyze, &filter, &mut lines).expect("runtime filter");
    let analyzed = lines.finish().join("\n");
    assert!(
        analyzed.contains("top-N ordered bound channel 7"),
        "{analyzed}"
    );
    assert!(analyzed.contains(&rendered), "{analyzed}");
}

#[test]
fn completed_renderer_preserves_hash_join_shape_tokens() {
    let completed = completed_sql(
        "select l.k from (values (1), (2)) l(k) join (values (1), (3)) r(k) on l.k = r.k",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        39,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(rendered.contains("HASH JOIN ("), "{rendered}");
    assert!(rendered.contains("kind=INNER"), "{rendered}");
    assert!(rendered.contains("keys=["), "{rendered}");
    assert!(rendered.contains(" = "), "{rendered}");
    assert!(rendered.contains("stats={rows="), "{rendered}");

    assert!(!completed.plan().edges().is_empty(), "{rendered}");
    assert!(rendered.contains("EDGE GRAPH"), "{rendered}");
    assert!(rendered.contains("source={fragment=f"), "{rendered}");
    assert!(rendered.contains("mapping=["), "{rendered}");
    assert!(rendered.contains("CUT ATTACHMENTS"), "{rendered}");
    assert!(rendered.contains("change-stream-writer=none"), "{rendered}");
    assert!(rendered.contains("writer-result=none"), "{rendered}");
    assert!(rendered.contains("SINK stream edge=edge"), "{rendered}");
    assert!(!completed.plan().runtime_filters().is_empty(), "{rendered}");
    assert!(rendered.contains("RUNTIME FILTER GRAPH"), "{rendered}");
    assert!(rendered.contains("availability-coverage="), "{rendered}");
    assert!(rendered.contains("producer binding witness="), "{rendered}");
    assert!(
        rendered.contains("consumer binding fragment="),
        "{rendered}"
    );

    let tree = super::super::completed_tree::render_completed_plan_tree(
        completed.plan(),
        ExplainLevel::Verbose,
        &SqlCompileControl::unbounded(),
    )
    .expect("operator tree");
    for filter in completed.plan().runtime_filters().values() {
        assert!(tree.contains(&format!("  dynamic filter channel {}", filter.id.get())));
        assert!(tree.iter().any(|line| {
            line.starts_with(&format!("    producer binding {},", filter.id.get()))
        }));
        assert!(tree.iter().any(|line| {
            line.starts_with(&format!("    consumer binding {},", filter.id.get()))
        }));
    }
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
fn result_aliases_are_bound_only_to_result_port_occurrences() {
    let completed = completed_sql(
        "select x as left_alias, x as right_alias from (values (1), (2)) t(x)",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        41,
    );
    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"left_alias\""))
            .count(),
        1,
        "{rendered}"
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"right_alias\""))
            .count(),
        1,
        "{rendered}"
    );
    // An alias names a result field, not the value behind it: one value
    // read twice under two aliases is still one value with one name.
    assert!(!rendered.contains("{left_alias}"), "{rendered}");
    assert!(!rendered.contains("{right_alias}"), "{rendered}");
    assert!(rendered.contains("value=v"), "{rendered}");
    assert!(rendered.contains("EXPRESSION DEFINITIONS"), "{rendered}");
}

#[test]
fn result_alias_does_not_hide_internal_value_rendering_with_the_same_name() {
    let completed = completed_sql(
        "select y as x from (values (1, 2), (3, 4)) t(x, y) where x > 0",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        45,
    );
    // The value the result field aliases `x`: the alias belongs to the
    // field, and the value keeps whatever the statement calls it.
    let aliased = completed
        .plan()
        .result_port()
        .and_then(|port| port.fields.first())
        .map(|field| field.value)
        .expect("a result field");
    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(
        rendered.contains(&format!("v{}{{", aliased.get())),
        "the aliased value keeps a display name of its own: {rendered}"
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"x\""))
            .count(),
        1,
        "{rendered}"
    );
}

#[test]
fn completed_renderer_enforces_checked_line_and_byte_budgets() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        42,
    );
    assert!(matches!(
        ExplainRenderBudget::try_new(0, 1),
        Err(SqlCompileError::InvalidRequest(_))
    ));
    assert!(matches!(
        completed.render_explain_lines_with_budget(
            ExplainRenderBudget::try_new(1, 1024).expect("line budget")
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("exceeds budget")
    ));
    assert!(matches!(
        completed.render_explain_lines_with_budget(
            ExplainRenderBudget::try_new(1024, 8).expect("byte budget")
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("exceeds budget")
    ));
}

#[test]
fn bounded_writer_rejects_large_single_fields_wide_hex_and_coverage() {
    let huge = "x".repeat(1024 * 1024);
    let mut text =
        ExplainRenderOutput::new(ExplainRenderBudget::try_new(4, 128).expect("small budget"));
    assert!(text.push(format_args!("{}", quote_text(&huge))).is_err());

    let bytes = vec![0xab; 128 * 1024];
    let mut hex =
        ExplainRenderOutput::new(ExplainRenderBudget::try_new(4, 128).expect("small budget"));
    assert!(hex.push(format_args!("{}", format_hex(&bytes))).is_err());

    let coverage = novarocks_physical_plan::RuntimeFilterCoverage {
        nodes: (0..32_768)
            .map(|index| {
                novarocks_physical_plan::RuntimeFilterCoverageNode::Witness(
                    novarocks_physical_plan::RuntimeFilterWitnessId::new(index),
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        root: 32_767,
    };
    let mut coverage_output =
        ExplainRenderOutput::new(ExplainRenderBudget::try_new(4, 128).expect("small budget"));
    assert!(
        coverage_output
            .push(format_args!("{}", runtime_filter_coverage(&coverage)))
            .is_err()
    );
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
                required_inputs: Box::from([properties.clone()]),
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
fn cyclic_cte_has_the_same_delivery_in_query_and_explain() {
    use novarocks_physical_plan::CteDeliveryMode;

    let sql = "with c(x) as (values (1), (2)) select a.x from c a join c b on a.x = b.x";
    let mut modes_from_query = None;
    for intent in [
        SqlCompileIntent::Query,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Contract,
            analyze: false,
        },
    ] {
        let is_explain = matches!(&intent, SqlCompileIntent::Explain { .. });
        let completed = completed_sql(sql, intent, 49);
        let modes: Vec<_> = completed
            .plan()
            .edges()
            .values()
            .filter_map(|edge| edge.kind.cte_delivery_mode().map(|mode| (edge.id, mode)))
            .collect();
        if is_explain {
            assert_eq!(modes_from_query.as_ref(), Some(&modes));
            let rendered = completed.render_explain_lines().unwrap().join("\n");
            for mode in ["coupled", "retained"] {
                assert!(rendered.contains(&format!("kind=cte-multicast delivery={mode}")));
            }
        } else {
            assert_eq!(modes.len(), 2);
            assert!(
                modes
                    .iter()
                    .any(|(_, mode)| *mode == CteDeliveryMode::Retained)
            );
            assert!(
                modes
                    .iter()
                    .any(|(_, mode)| *mode == CteDeliveryMode::Coupled)
            );
            modes_from_query = Some(modes);
        }
    }
}

#[test]
fn cte_outer_join_and_set_operation_publish_distinct_complete_structures() {
    let cases = [
        (
            // UNION ALL drains both shared branches without a build gate.
            "with c(x) as (values (1), (2)) select a.x from c a union all select b.x from c b",
            "cte-multicast",
        ),
        (
            "select l.x from (values (1)) l(x) left join (values (2)) r(x) on l.x = r.x",
            "kind=LEFT OUTER",
        ),
        ("select 1 union all select 2", "kind=union-all"),
    ];
    let mut outputs = Vec::new();
    for (ordinal, (sql, token)) in cases.into_iter().enumerate() {
        let completed = completed_sql(
            sql,
            SqlCompileIntent::Explain {
                level: ExplainLevel::Verbose,
                analyze: false,
            },
            50 + ordinal as u8,
        );
        if ordinal == 0 {
            let plan = completed.plan();
            let cte_edges = plan
                .edges()
                .values()
                .filter(|edge| edge.kind.cte_delivery_mode().is_some())
                .collect::<Vec<_>>();
            assert_eq!(
                cte_edges.len(),
                2,
                "both CTE occurrences must remain shared"
            );
            assert_eq!(cte_edges[0].source.fragment, cte_edges[1].source.fragment);
            let producer = &plan.fragments()[&cte_edges[0].source.fragment];
            let FragmentSink::Multicast { edges } = producer.sink() else {
                panic!("the shared CTE must retain its multicast producer");
            };
            assert_eq!(edges.len(), 2);
            assert!(plan.fragments().values().any(|fragment| {
                fragment.nodes().values().any(|node| {
                    matches!(
                        &node.kind,
                        NodeKind::SetOp {
                            kind: novarocks_physical_plan::SetOperationKind::UnionAll,
                            ..
                        }
                    )
                })
            }));
        }
        let rendered = completed
            .render_explain_lines()
            .expect("completed structural explain")
            .join("\n");
        assert!(rendered.contains(token), "missing {token}: {rendered}");
        outputs.push(rendered);
    }
    assert_ne!(outputs[0], outputs[1]);
    assert_ne!(outputs[1], outputs[2]);
    assert_ne!(outputs[0], outputs[2]);
}

#[test]
fn connector_guarantee_and_residual_facts_change_the_complete_explain() {
    // Use a BIGINT literal to isolate connector negotiation from cast folding.
    let sql = "select order_key from orders where order_key > 2147483648";
    let exact = completed_external_sql(sql, 60, PredicateGuaranteeKind::Exact)
        .render_explain_lines()
        .expect("exact connector explain")
        .join("\n");
    let pruning = completed_external_sql(sql, 60, PredicateGuaranteeKind::PruningOnly)
        .render_explain_lines()
        .expect("pruning connector explain")
        .join("\n");

    assert_ne!(exact, pruning);
    assert!(exact.contains("connector-guarantee root=n"), "{exact}");
    assert!(exact.contains("kind=exact"), "{exact}");
    assert!(pruning.contains("kind=pruning-only"), "{pruning}");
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
fn execute_intent_cannot_enter_the_explain_renderer() {
    let completed = completed(SqlCompileIntent::Query, 32);

    assert!(matches!(
        completed.render_explain_lines(),
        Err(SqlCompileError::InvalidRequest(_))
    ));
}

#[test]
fn costs_are_read_from_completed_plan_annotations() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Costs,
            analyze: false,
        },
        35,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("completed cost explain")
        .join("\n");

    assert!(rendered.contains("stats={rows="), "{rendered}");
}

#[test]
fn analyze_profile_is_bound_to_plan_version_and_exact_node_key() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Analyze,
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
            .map(|(key, metrics)| (*key, *metrics))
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
            level: ExplainLevel::Analyze,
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
fn analyze_profile_preserves_unavailable_and_legacy_metric_dimensions() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Analyze,
            analyze: true,
        },
        44,
    );
    let unavailable = exact_profile(
        &completed,
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::RuntimeDidNotReport),
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::NotScheduled),
    );
    let rendered = completed
        .render_explain_analyze_lines(&unavailable)
        .expect("typed unavailable profile")
        .join("\n");
    assert!(
        rendered.contains("act={unavailable=runtime-did-not-report}"),
        "{rendered}"
    );
    assert!(
        rendered.contains("Profile: unavailable=not-scheduled"),
        "{rendered}"
    );

    for (peak, expected) in [(Some(0), "peak-mem=0B,"), (None, "peak-mem=unavailable,")] {
        let profile = exact_profile(
            &completed,
            SqlExplainOperatorMetrics::new(11, 12, peak).into(),
            SqlExplainFragmentMetrics::new(27, 28).into(),
        );
        let rendered = completed
            .render_explain_analyze_lines(&profile)
            .unwrap()
            .join("\n");
        assert!(rendered.contains(expected), "{rendered}");
    }

    let metrics = SqlExplainOperatorMetrics::new(11, 12, Some(13))
        .with_time_range(14, 15)
        .with_hash_join_times(16, 17, 18, 19)
        .with_dictionary_counts(20, 21, 22, 23, 24, 25, 26);
    let fragment_metrics = SqlExplainFragmentMetrics::new(27, 28).with_wait_times(29, 30, 31, 32);
    let available = exact_profile(&completed, metrics.into(), fragment_metrics.into());
    let rendered = completed
        .render_explain_analyze_lines(&available)
        .expect("full metrics profile")
        .join("\n");
    assert!(
        rendered.contains("rows=11, time=12ns, min=14ns, max=15ns, peak-mem=13B"),
        "{rendered}"
    );
    assert!(
        rendered.contains("build-ht=16ns, search=17ns, out-build=18ns, out-probe=19ns"),
        "{rendered}"
    );
    assert!(rendered.contains("in_rows=20, kept_rows=22, hydrated_rows=24, in_cols=21, kept_cols=23, hydrated_cols=25, unsupported_cols=26"), "{rendered}");
    assert!(rendered.contains("active=27ns, blocked=28ns, dependency-wait=29ns, exchange-wait=30ns, network=31ns, scan-io=32ns"), "{rendered}");
}
