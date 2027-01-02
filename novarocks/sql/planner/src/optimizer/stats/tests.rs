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

//! Check cardinality and column estimates derived from private operator and scalar facts.

fn derive_statistics(
    expr: &super::MExpr,
    memo: &super::Memo,
    input: &super::OptimizerStatsInput,
) -> super::Statistics {
    let control = crate::optimizer::test_optimizer_control();
    let mut work =
        super::CompileCheckpoints::try_new(control, super::CompilePhase::Validate).unwrap();
    let statistics = super::derive_statistics(expr, memo, input, &mut work, control).unwrap();
    work.finish().unwrap();
    statistics
}
use std::num::{NonZeroU32, NonZeroU64};

use super::*;
use crate::analysis::{ExprKind, JoinKind, LiteralValue, OutputColumn, ProjectItem, TypedExpr};
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::optimizer::memo::{GroupId, Memo};
use crate::optimizer::operator::AggregateOutputLayout;
use crate::optimizer::stats_input::{
    BaseColumnStatistics, BaseTableStatistics, QueryStatsSnapshot, StatValue, StatsMissingReason,
    StatsRef, StatsSource,
};
use crate::planner::logical::*;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use crate::planner::optimizer_bridge::scalar::{
    intern_aggregate_calls, intern_exprs, intern_window_exprs,
};
use crate::planner::payload::*;
use crate::planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn logical_plan_to_memo_for_test(plan: &LogicalPlanNode, memo: &mut Memo) -> GroupId {
    let mut opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        plan,
        &mut memo.scalars,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical plan to opt expr");
    bind_test_scan_refs(&mut opt_expr);
    crate::optimizer::memo_copy::opt_expr_to_memo(
        &opt_expr,
        memo,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

fn bind_test_scan_refs(expr: &mut OptExpr) {
    match &mut expr.op {
        Operator::LogicalScan(scan) | Operator::PhysicalScan(scan) => {
            scan.stats_ref = Some(test_stats_ref_for_table(&scan.table.name));
        }
        _ => {}
    }
    for child in &mut expr.children {
        bind_test_scan_refs(child);
    }
}

fn test_stats_ref_for_table(table: &str) -> StatsRef {
    let mut hash = 2_166_136_261u32;
    for byte in table.to_ascii_lowercase().bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16_777_619);
    }
    StatsRef::new(hash)
}

fn estimate_selectivity_for_test(
    expr: &TypedExpr,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> f64 {
    let mut arena = ScalarArena::new();
    let id = intern_typed(&mut arena, expr, crate::optimizer::test_optimizer_control()).unwrap();
    let mut work = CompileCheckpoints::try_new(
        crate::optimizer::test_optimizer_control(),
        CompilePhase::Validate,
    )
    .unwrap();
    estimate_selectivity_scalar(&arena, id, column_stats, column_stats, &mut work)
        .unwrap()
        .cost
}

fn sql_test_scan_source(table: &str) -> ScanSource {
    let scope = SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("non-zero scope"));
    let binding =
        SqlTableBindingId::new(scope, NonZeroU32::new(1).expect("non-zero binding ordinal"));
    ScanSource::Sql(SqlScanSource::new(
        binding,
        SqlTableIdentity {
            catalog: "test_catalog".to_string(),
            namespace: "db".to_string(),
            table: table.to_string(),
        },
        SqlScanKind::Data {
            version: crate::planner::table::SqlTableVersionSelector::Current,
        },
    ))
}

fn make_table_stats(
    name: &str,
    row_count: u64,
    columns: &[(&str, f64)],
) -> (String, TableStatistics) {
    let mut cs = HashMap::new();
    for &(col_name, ndv) in columns {
        cs.insert(
            col_name.to_string(),
            ColumnStatistic {
                min_value: 0.0,
                max_value: row_count as f64,
                nulls_fraction: 0.01,
                width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
                ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
            },
        );
    }
    (
        name.to_string(),
        TableStatistics {
            row_count,
            column_stats: cs,
        },
    )
}

fn query_stats_input_for_test(stats: &HashMap<String, TableStatistics>) -> OptimizerStatsInput {
    let mut snapshot = QueryStatsSnapshot::empty();
    for (name, stats) in stats {
        let stats_ref = test_stats_ref_for_table(name);
        assert!(
            snapshot.get(stats_ref).is_none(),
            "test stats ref collision for table {name}"
        );
        snapshot.insert(
            stats_ref,
            format!("db.{name}"),
            base_stats_from_table_statistics(stats),
        );
    }
    OptimizerStatsInput::from_query_stats(&snapshot)
}

fn empty_stats_input() -> OptimizerStatsInput {
    OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty())
}

fn base_stats_from_table_statistics(stats: &TableStatistics) -> BaseTableStatistics {
    BaseTableStatistics {
        row_count: StatValue::known(stats.row_count, Confidence::Exact, StatsSource::TestFixture),
        columns: stats
            .column_stats
            .iter()
            .map(|(name, stat)| {
                (
                    name.to_ascii_lowercase(),
                    BaseColumnStatistics {
                        nulls_fraction: StatValue::known(
                            stat.nulls_fraction,
                            stat.confidence,
                            StatsSource::TestFixture,
                        ),
                        average_row_size: StatValue::known(
                            stat.row_size(),
                            stat.confidence,
                            StatsSource::TestFixture,
                        ),
                        min_value: StatValue::known(
                            stat.min_value,
                            stat.confidence,
                            StatsSource::TestFixture,
                        ),
                        max_value: StatValue::known(
                            stat.max_value,
                            stat.confidence,
                            StatsSource::TestFixture,
                        ),
                        ndv: stat.ndv_value().map_or_else(
                            || {
                                StatValue::missing(StatsMissingReason::ColumnNotReported(
                                    name.to_ascii_lowercase(),
                                ))
                            },
                            |ndv| StatValue::known(ndv, stat.confidence, StatsSource::TestFixture),
                        ),
                    },
                )
            })
            .collect(),
        source: StatsSource::TestFixture,
    }
}

fn test_col_id(name: &str) -> ColumnId {
    let id = match name {
        "id" | "a" | "base" | "k1" | "filter_col" | "l_key" | "l_k1" | "l_filter"
        | "l_orderkey" => 1,
        "status" | "payload" | "rn" | "k2" | "r_key" | "r_k1" | "r_filter" | "o_orderkey" => 2,
        "missing" | "k3" | "l_payload" | "l_k2" | "count(v)" => 3,
        "r_payload" | "r_k2" | "count(*)" => 4,
        "k" => 10,
        other => {
            let mut hash = 2_166_136_261u32;
            for byte in other.bytes() {
                hash ^= byte as u32;
                hash = hash.wrapping_mul(16_777_619);
            }
            1_000 + (hash % 100_000)
        }
    };
    ColumnId::new_for_test(id)
}

fn stat_by_name<'a>(
    stats: &'a HashMap<ColumnId, ColumnStatistic>,
    name: &str,
) -> &'a ColumnStatistic {
    stats.get(&test_col_id(name)).unwrap()
}

fn has_stat(stats: &HashMap<ColumnId, ColumnStatistic>, name: &str) -> bool {
    stats.contains_key(&test_col_id(name))
}

fn scan_plan(name: &str, cols: &[&str]) -> LogicalPlanNode {
    let columns: Vec<OutputColumn> = cols
        .iter()
        .map(|c| OutputColumn {
            column_id: test_col_id(c),
            name: c.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

            is_internal: false,
        })
        .collect();
    let col_defs: Vec<ColumnDef> = cols
        .iter()
        .map(|c| ColumnDef {
            name: c.to_string(),
            data_type: DataType::Int32,
            nullable: false,
            write_default: None,
            logical_type: None,
        })
        .collect();
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "db".to_string(),
            table: TableDef {
                name: name.to_string(),
                columns: col_defs,
                iceberg_row_lineage_metadata_columns: vec![],
                source: sql_test_scan_source(name),
            },
            alias: None,
            columns,
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn scan_plan_with_predicates(
    name: &str,
    cols: &[&str],
    predicates: Vec<TypedExpr>,
) -> LogicalPlanNode {
    let mut plan = scan_plan(name, cols);
    let LogicalPlanKind::Scan(node) = &mut plan.kind else {
        unreachable!("scan_plan always returns a Scan");
    };
    node.predicates = predicates;
    plan
}

fn bound_scan_opt_expr(name: &str, cols: &[&str], stats_ref: StatsRef) -> OptExpr {
    let columns: Vec<OutputColumn> = cols
        .iter()
        .map(|c| OutputColumn {
            column_id: test_col_id(c),
            name: c.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

            is_internal: false,
        })
        .collect();
    let col_defs: Vec<ColumnDef> = cols
        .iter()
        .map(|c| ColumnDef {
            name: c.to_string(),
            data_type: DataType::Int32,
            nullable: false,
            write_default: None,
            logical_type: None,
        })
        .collect();
    OptExpr::leaf(Operator::LogicalScan(super::super::operator::ScanOp {
        database: "db".to_string(),
        table: TableDef {
            name: name.to_string(),
            columns: col_defs,
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: Some(stats_ref),
        columns,
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

#[test]
fn fallback_scan_applies_predicate_selectivity() {
    // No bound snapshot entry -> derive_scan takes the neutral fallback.
    // The predicate should still reduce the row count.
    let table_stats: HashMap<String, TableStatistics> = HashMap::new();
    let pred = eq_expr(col_ref("a"), int_lit(42));
    let plan = scan_plan_with_predicates("unknown_tbl", &["a"], vec![pred]);

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Neutral fallback rows = 100000; unknown-column eq selectivity
    // = PREDICATE_UNKNOWN_FILTER (0.25) -> 100000 * 0.25 = 25000.
    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((props.row_count - 25_000.0).abs() < 1.0);
    assert_eq!(props.row_count_confidence, Confidence::Fallback);
}

#[test]
fn bound_scan_missing_snapshot_ref_uses_neutral_non_name_fallback() {
    let stats_input = OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty());

    for table_name in ["store_sales", "tiny_dim"] {
        let stats_ref = StatsRef::new(42);
        let scan = bound_scan_opt_expr(table_name, &["k"], stats_ref);
        let stats = derive_opt_expr_statistics(
            &scan,
            &ScalarArena::new(),
            &stats_input,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!((stats.output_row_count - MISSING_BASE_ROW_COUNT_FALLBACK).abs() < 1.0);
        assert_eq!(stats.row_count_confidence, Confidence::Fallback);
    }
}

#[test]
fn bound_scan_preserves_snapshot_row_count_despite_misleading_name() {
    let stats_ref = StatsRef::new(7);
    let mut snapshot = QueryStatsSnapshot::empty();
    snapshot.insert(
        stats_ref,
        "db.misleading_sales_table",
        BaseTableStatistics {
            row_count: StatValue::known(2, Confidence::Estimated, StatsSource::ConnectorEstimate),
            columns: HashMap::new(),
            source: StatsSource::ConnectorEstimate,
        },
    );
    let scan = bound_scan_opt_expr("misleading_sales_table", &["k"], stats_ref);
    let stats_input = OptimizerStatsInput::from_query_stats(&snapshot);
    let stats = derive_opt_expr_statistics(
        &scan,
        &ScalarArena::new(),
        &stats_input,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    assert!((stats.output_row_count - 2.0).abs() < 1.0);
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
}

#[test]
fn scan_with_table_stats_marks_real_stats_exact_and_missing_columns_fallback() {
    let (name, mut ts) = make_table_stats("orders", 100_000, &[("id", 100_000.0)]);
    ts.column_stats.insert(
        "status".to_string(),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 100_000.0,
            nulls_fraction: 0.01,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(5.0, Confidence::Estimated)
        },
    );
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);
    let plan = scan_plan("orders", &["id", "status", "missing"]);

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((props.row_count - 100_000.0).abs() < 1.0);
    assert_eq!(props.row_count_confidence, Confidence::Exact);
    assert_eq!(
        stat_by_name(&props.column_statistics, "id").confidence,
        Confidence::Exact
    );
    assert_eq!(
        stat_by_name(&props.column_statistics, "status").confidence,
        Confidence::Estimated
    );
    assert_eq!(
        stat_by_name(&props.column_statistics, "missing").confidence,
        Confidence::Fallback
    );
}

#[test]
fn scan_with_table_stats_and_predicate_downgrades_row_confidence() {
    let (name, ts) = make_table_stats("orders", 100_000, &[("id", 100.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);
    let plan =
        scan_plan_with_predicates("orders", &["id"], vec![eq_expr(col_ref("id"), int_lit(42))]);

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((props.row_count - 1_000.0).abs() < 1.0);
    assert_eq!(props.row_count_confidence, Confidence::Estimated);
}

#[test]
fn scan_with_table_stats_and_predicate_caps_ndv_at_output_rows() {
    let (name, ts) = make_table_stats("orders", 1_000, &[("id", 1_000_000.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);
    let plan =
        scan_plan_with_predicates("orders", &["id"], vec![eq_expr(col_ref("id"), int_lit(42))]);

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert_eq!(props.row_count, 1.0);
    assert_eq!(props.row_count_confidence, Confidence::Fallback);
    assert_eq!(
        stat_by_name(&props.column_statistics, "id").ndv_or_legacy_unknown_sentinel_for_test(),
        1.0
    );
}

#[test]
fn physical_scan_uses_same_confidence_rules_as_logical_scan() {
    use crate::optimizer::memo::MExpr;
    use crate::optimizer::operator::{Operator, ScanOp};

    let (name, ts) = make_table_stats("orders", 100_000, &[("id", 100.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);
    let scan_plan =
        scan_plan_with_predicates("orders", &["id"], vec![eq_expr(col_ref("id"), int_lit(42))]);
    let LogicalPlanKind::Scan(scan) = scan_plan.kind else {
        unreachable!("scan_plan_with_predicates always returns a Scan");
    };
    let mut memo = Memo::new();
    let predicates = intern_exprs(
        &mut memo.scalars,
        &scan.predicates,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalScan(ScanOp {
            database: scan.database,
            table: scan.table,
            alias: scan.alias,
            stats_ref: Some(test_stats_ref_for_table("orders")),
            columns: scan.columns,
            predicates,
            required_columns: scan.required_columns,
            mv_rewritten_from: None,
        }),
        children: vec![],
    };

    let stats = derive_statistics(&expr, &memo, &query_stats_input_for_test(&table_stats));

    assert!((stats.output_row_count - 1_000.0).abs() < 1.0);
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    assert_eq!(
        stat_by_name(&stats.column_statistics, "id").confidence,
        Confidence::Exact
    );
}

#[test]
fn child_statistics_preserves_logical_props_row_count_confidence() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{Operator, ValuesOp};

    let mut memo = Memo::new();
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![], 42.0);
    props.row_count_confidence = Confidence::Fallback;
    memo.groups[child].logical_props = Some(props);

    let stats = child_statistics(&memo, &[child], 0);
    assert_eq!(stats.output_row_count, 42.0);
    assert_eq!(stats.row_count_confidence, Confidence::Fallback);
}

#[test]
fn change_event_expand_output_columns_are_declared_schema() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{
        ChangeEventExpandOp, ChangeEventOutputExpr, ChangeEventSpec, Operator, ValuesOp,
    };

    fn output_column(id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: name.starts_with('_'),
        }
    }

    let mut memo = Memo::new();
    let child_columns = vec![output_column(1, "payload")];
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: child_columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[child].logical_props = Some(LogicalProperties::new(child_columns, 10.0));

    let output_columns = vec![
        output_column(101, "_file"),
        output_column(102, "_pos"),
        output_column(103, "__change_op"),
    ];
    let expand_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalChangeEventExpand(ChangeEventExpandOp {
            old_row_selection: None,
            events: vec![ChangeEventSpec {
                predicate: None,
                effect: novarocks_connector_types::ConnectorRowMutationEffect::Delete,
                assignments: vec![ChangeEventOutputExpr {
                    write_input: None,
                    output_column_id: ColumnId::new_for_test(101),
                    expr: None,
                }],
            }],
            output_columns: output_columns.clone(),
            effect_column_id: ColumnId::new_for_test(103),
        }),
        children: vec![child],
    });

    let derived = derive_output_columns(&memo, expand_group).unwrap();
    assert_eq!(
        derived
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>()
    );
}

#[test]
fn aggregate_stats_are_independent_of_split_stage_metadata() {
    use std::collections::HashMap;

    use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
    use crate::optimizer::operator::{AggStage, LogicalAggregateOp, Operator, ValuesOp};
    use crate::optimizer::statistics::ColumnStatistic;
    use crate::planner::payload::AggregateCall;

    fn col_ref(id: u32, name: &str) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(id),
                qualifier: Some("t".to_string()),
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        }
    }

    fn output_column(id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),

            is_internal: false,
        }
    }

    fn count_call() -> AggregateCall {
        AggregateCall {
            name: "count".to_string(),
            distinct: false,
            result_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
            output_column_id: ColumnId::new_for_test(3),
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![col_ref(2, "v")],
                vec![],
                crate::functions::test_resolved_aggregate(
                    "count",
                    &[arrow::datatypes::DataType::Int64],
                    false,
                ),
            ),
        }
    }

    fn values_group(memo: &mut Memo) -> usize {
        let id = memo.next_expr_id();
        memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        })
    }

    let mut memo = Memo::new();
    let child_group = values_group(&mut memo);
    let mut child_props = LogicalProperties::new(vec![output_column(1, "k")], 10_000.0);
    child_props.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 10_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(100.0, Confidence::Exact)
        },
    );
    memo.groups[child_group].logical_props = Some(child_props);

    fn aggregate_expr(
        memo: &mut Memo,
        child_group: usize,
        stage: AggStage,
        state_inputs: Vec<Option<ColumnId>>,
        is_split: bool,
    ) -> MExpr {
        let group_by = intern_exprs(
            &mut memo.scalars,
            &[col_ref(1, "k")],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let aggregates = intern_aggregate_calls(
            &mut memo.scalars,
            &[count_call()],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
        let output_layout = full_aggregate_output_layout(group_by.len(), &output_columns);
        MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalAggregate(LogicalAggregateOp::staged(
                stage,
                group_by,
                aggregates,
                output_layout,
                output_columns,
                state_inputs,
                is_split,
            )),
            children: vec![child_group],
        }
    }

    let single_group_by = intern_exprs(
        &mut memo.scalars,
        &[col_ref(1, "k")],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let single_aggregates = intern_aggregate_calls(
        &mut memo.scalars,
        &[count_call()],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let single_output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
    let single_output_layout =
        full_aggregate_output_layout(single_group_by.len(), &single_output_columns);
    let single = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            single_group_by,
            single_aggregates,
            single_output_layout,
            single_output_columns,
        )),
        children: vec![child_group],
    };
    let local = aggregate_expr(&mut memo, child_group, AggStage::Local, vec![None], true);
    let global = aggregate_expr(
        &mut memo,
        child_group,
        AggStage::Global,
        vec![Some(ColumnId(3))],
        true,
    );
    let global_without_split = aggregate_expr(
        &mut memo,
        child_group,
        AggStage::Global,
        vec![Some(ColumnId(3))],
        false,
    );

    let table_stats = HashMap::new();
    let single_stats = derive_statistics(&single, &memo, &query_stats_input_for_test(&table_stats));
    for alternative in [&local, &global, &global_without_split] {
        let alternative_stats = derive_statistics(
            alternative,
            &memo,
            &query_stats_input_for_test(&table_stats),
        );
        assert_eq!(
            single_stats.output_row_count,
            alternative_stats.output_row_count
        );
        assert_eq!(
            single_stats.column_statistics.len(),
            alternative_stats.column_statistics.len()
        );
    }
}

fn aggregate_expected_three_key_rows() -> f64 {
    100.0 * 100.0_f64.sqrt() * 100.0_f64.powf(0.25)
}

fn assert_row_count_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 0.000_001,
        "expected row count {expected}, got {actual}"
    );
}

fn stats_output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn set_op_column_stat(
    min_value: f64,
    max_value: f64,
    nulls_fraction: f64,
    average_row_size: f64,
    ndv: f64,
    confidence: Confidence,
) -> ColumnStatistic {
    ColumnStatistic {
        min_value,
        max_value,
        nulls_fraction,
        width: ColumnWidth::fixture(average_row_size),
        ..ColumnStatistic::for_test_with_ndv(ndv, confidence)
    }
}

fn set_op_child_group(
    memo: &mut Memo,
    rows: f64,
    row_count_confidence: Confidence,
    output_name: &str,
    stat: ColumnStatistic,
) -> usize {
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![stats_output_column(1, output_name)], rows);
    props.row_count_confidence = row_count_confidence;
    props
        .column_statistics
        .insert(ColumnId::new_for_test(1), stat);
    memo.groups[group].logical_props = Some(props);
    group
}

fn set_op_child_group_without_column_stat(
    memo: &mut Memo,
    rows: f64,
    row_count_confidence: Confidence,
    output_name: &str,
) -> usize {
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![stats_output_column(1, output_name)], rows);
    props.row_count_confidence = row_count_confidence;
    memo.groups[group].logical_props = Some(props);
    group
}

#[test]
fn logical_union_all_saturates_rows_and_caps_merged_column_ndv() {
    use crate::optimizer::estimate::arith::MAX_ROW_COUNT;
    use crate::optimizer::operator::{Operator, UnionOp};

    let mut memo = Memo::new();
    let left = set_op_child_group(
        &mut memo,
        9.0e14,
        Confidence::Exact,
        "left_k",
        set_op_column_stat(0.0, 20.0, 0.10, 8.0, 8.0e14, Confidence::Exact),
    );
    let right = set_op_child_group(
        &mut memo,
        9.0e14,
        Confidence::Exact,
        "right_k",
        set_op_column_stat(-10.0, 10.0, 0.20, 16.0, 8.0e14, Confidence::Estimated),
    );
    let union = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![stats_output_column(10, "k")],
            child_output_columns: vec![],
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&union, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, MAX_ROW_COUNT);
    assert_eq!(stats.row_count_confidence, Confidence::Fallback);
    let col = stat_by_name(&stats.column_statistics, "k");
    assert_eq!(col.min_value, -10.0);
    assert_eq!(col.max_value, 20.0);
    assert_eq!(col.nulls_fraction, 0.15);
    assert_eq!(col.row_size(), 16.0);
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), MAX_ROW_COUNT);
    assert_eq!(col.confidence, Confidence::Estimated);
}

#[test]
fn logical_union_distinct_applies_correlation_and_merges_column_ranges() {
    use crate::optimizer::operator::{Operator, UnionOp};

    let mut memo = Memo::new();
    let left = set_op_child_group(
        &mut memo,
        100.0,
        Confidence::Exact,
        "left_k",
        set_op_column_stat(5.0, 30.0, 0.01, 8.0, 40.0, Confidence::Exact),
    );
    let right = set_op_child_group(
        &mut memo,
        300.0,
        Confidence::Exact,
        "right_k",
        set_op_column_stat(-5.0, 50.0, 0.15, 12.0, 90.0, Confidence::Estimated),
    );
    let union = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all: false,
            output_columns: vec![stats_output_column(10, "k")],
            child_output_columns: vec![],
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&union, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 300.0);
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    let col = stat_by_name(&stats.column_statistics, "k");
    assert_eq!(col.min_value, -5.0);
    assert_eq!(col.max_value, 50.0);
    assert_eq!(col.nulls_fraction, 0.115);
    assert_eq!(col.row_size(), 12.0);
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 130.0);
    assert_eq!(col.confidence, Confidence::Estimated);
}

#[test]
fn logical_union_column_stat_missing_child_degrades_confidence() {
    use crate::optimizer::operator::{Operator, UnionOp};

    let mut memo = Memo::new();
    let left = set_op_child_group(
        &mut memo,
        100.0,
        Confidence::Exact,
        "left_k",
        set_op_column_stat(5.0, 30.0, 0.01, 8.0, 40.0, Confidence::Exact),
    );
    let right =
        set_op_child_group_without_column_stat(&mut memo, 200.0, Confidence::Exact, "right_k");
    let union = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![stats_output_column(10, "k")],
            child_output_columns: vec![],
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&union, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 300.0);
    let col = stat_by_name(&stats.column_statistics, "k");
    assert_eq!(col.min_value, 5.0);
    assert_eq!(col.max_value, 30.0);
    assert!(col.ndv_value().is_none());
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    assert_eq!(col.confidence, Confidence::Fallback);
}

#[test]
fn logical_intersect_halves_min_rows_and_uses_min_column_ndv() {
    use crate::optimizer::operator::{IntersectOp, Operator};

    let mut memo = Memo::new();
    let left = set_op_child_group(
        &mut memo,
        1_000.0,
        Confidence::Exact,
        "left_k",
        set_op_column_stat(0.0, 100.0, 0.10, 8.0, 80.0, Confidence::Exact),
    );
    let right = set_op_child_group(
        &mut memo,
        200.0,
        Confidence::Exact,
        "right_k",
        set_op_column_stat(-20.0, 80.0, 0.25, 16.0, 30.0, Confidence::Estimated),
    );
    let intersect = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalIntersect(IntersectOp {
            all: false,
            output_columns: vec![stats_output_column(10, "k")],
            child_output_columns: vec![],
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&intersect, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 100.0);
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    let col = stat_by_name(&stats.column_statistics, "k");
    assert_eq!(col.min_value, -20.0);
    assert_eq!(col.max_value, 100.0);
    assert_eq!(col.nulls_fraction, 0.25);
    assert_eq!(col.row_size(), 16.0);
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 30.0);
    assert_eq!(col.confidence, Confidence::Estimated);
}

#[test]
fn logical_except_halves_first_rows_and_merges_column_stats_with_min_ndv() {
    use crate::optimizer::operator::{ExceptOp, Operator};

    let mut memo = Memo::new();
    let left = set_op_child_group(
        &mut memo,
        1_000.0,
        Confidence::Exact,
        "left_k",
        set_op_column_stat(10.0, 100.0, 0.05, 8.0, 80.0, Confidence::Exact),
    );
    let right = set_op_child_group(
        &mut memo,
        400.0,
        Confidence::Exact,
        "right_k",
        set_op_column_stat(-10.0, 70.0, 0.20, 16.0, 30.0, Confidence::Estimated),
    );
    let except = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalExcept(ExceptOp {
            all: false,
            output_columns: vec![stats_output_column(10, "k")],
            child_output_columns: vec![],
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&except, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 500.0);
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    let col = stat_by_name(&stats.column_statistics, "k");
    assert_eq!(col.min_value, -10.0);
    assert_eq!(col.max_value, 100.0);
    assert_eq!(col.nulls_fraction, 0.20);
    assert_eq!(col.row_size(), 16.0);
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 30.0);
    assert_eq!(col.confidence, Confidence::Estimated);
}

fn aggregate_child_stat(ndv: f64) -> ColumnStatistic {
    ColumnStatistic {
        grounded: GroundedColumn {
            ndv: Some(ndv),
            nulls: Some(0.),
            bounds: None,
        },
        min_value: 0.0,
        max_value: 1_000_000.0,
        nulls_fraction: 0.0,
        width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
        ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
    }
}

fn aggregate_ndv_child_group(
    memo: &mut Memo,
    row_count: f64,
    row_count_confidence: Confidence,
) -> usize {
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let id = memo.next_expr_id();
    let group = memo.new_group(MExpr {
        id,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(
        vec![
            stats_output_column(1, "k1"),
            stats_output_column(2, "k2"),
            stats_output_column(3, "k3"),
        ],
        row_count,
    );
    props.row_count_confidence = row_count_confidence;
    for name in ["k1", "k2", "k3"] {
        props
            .column_statistics
            .insert(test_col_id(name), aggregate_child_stat(100.0));
    }
    memo.groups[group].logical_props = Some(props);
    group
}

fn aggregate_group_keys() -> Vec<TypedExpr> {
    vec![col_ref("k1"), col_ref("k2"), col_ref("k3")]
}

fn aggregate_group_key_ids(memo: &mut Memo) -> Vec<ScalarId> {
    intern_exprs(
        &mut memo.scalars,
        &aggregate_group_keys(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

fn aggregate_output_columns() -> Vec<OutputColumn> {
    vec![
        stats_output_column(1, "k1"),
        stats_output_column(2, "k2"),
        stats_output_column(3, "k3"),
    ]
}

fn full_aggregate_output_layout(
    group_by_len: usize,
    output_columns: &[OutputColumn],
) -> AggregateOutputLayout {
    AggregateOutputLayout::new(
        output_columns.iter().take(group_by_len).cloned().collect(),
        output_columns.iter().skip(group_by_len).cloned().collect(),
    )
}

fn aggregate_output_layout() -> AggregateOutputLayout {
    let output_columns = aggregate_output_columns();
    full_aggregate_output_layout(aggregate_group_keys().len(), &output_columns)
}

#[test]
fn logical_aggregate_stats_use_damped_group_ndv_and_child_confidence() {
    use crate::optimizer::operator::{LogicalAggregateOp, Operator};

    let expected = aggregate_expected_three_key_rows();
    assert!(expected < 100.0 * 100.0 * 100.0);

    let mut memo = Memo::new();
    let exact_child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Exact);
    let fallback_child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Fallback);

    let exact_agg = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            aggregate_group_key_ids(&mut memo),
            vec![],
            aggregate_output_layout(),
            aggregate_output_columns(),
        )),
        children: vec![exact_child],
    };
    let fallback_agg = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            aggregate_group_key_ids(&mut memo),
            vec![],
            aggregate_output_layout(),
            aggregate_output_columns(),
        )),
        children: vec![fallback_child],
    };

    let exact_stats = derive_statistics(&exact_agg, &memo, &empty_stats_input());
    assert_row_count_close(exact_stats.output_row_count, expected);
    assert_eq!(exact_stats.grounded_rows, GroundedRows::Known(1_000_000.));
    assert_eq!(exact_stats.row_count_confidence, Confidence::Estimated);

    let fallback_stats = derive_statistics(&fallback_agg, &memo, &empty_stats_input());
    assert_row_count_close(fallback_stats.output_row_count, expected);
    assert_eq!(fallback_stats.row_count_confidence, Confidence::Fallback);
}

#[test]
fn physical_hash_aggregate_stats_use_damped_group_ndv_and_child_confidence() {
    use crate::optimizer::operator::{AggMode, Operator, PhysicalHashAggregateOp};

    let expected = aggregate_expected_three_key_rows();
    assert!(expected < 100.0 * 100.0 * 100.0);

    let mut memo = Memo::new();
    let exact_child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Exact);
    let fallback_child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Fallback);

    let exact_agg = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Single,
            group_by: aggregate_group_key_ids(&mut memo),
            aggregates: vec![],
            output_layout: aggregate_output_layout(),
            output_columns: aggregate_output_columns(),
            state_inputs: vec![],
        }),
        children: vec![exact_child],
    };
    let fallback_agg = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Single,
            group_by: aggregate_group_key_ids(&mut memo),
            aggregates: vec![],
            output_layout: aggregate_output_layout(),
            output_columns: aggregate_output_columns(),
            state_inputs: vec![],
        }),
        children: vec![fallback_child],
    };

    let exact_stats = derive_statistics(&exact_agg, &memo, &empty_stats_input());
    assert_row_count_close(exact_stats.output_row_count, expected);
    assert_eq!(exact_stats.grounded_rows, GroundedRows::Known(1_000_000.));
    assert_eq!(exact_stats.row_count_confidence, Confidence::Estimated);

    let fallback_stats = derive_statistics(&fallback_agg, &memo, &empty_stats_input());
    assert_row_count_close(fallback_stats.output_row_count, expected);
    assert_eq!(fallback_stats.row_count_confidence, Confidence::Fallback);
}

#[test]
fn grouped_aggregate_preserves_group_key_column_statistics() {
    use crate::optimizer::operator::{
        AggMode, LogicalAggregateOp, Operator, PhysicalHashAggregateOp,
    };

    let expected = aggregate_expected_three_key_rows();
    let mut memo = Memo::new();
    let child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Fallback);

    let logical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            aggregate_group_key_ids(&mut memo),
            vec![],
            aggregate_output_layout(),
            aggregate_output_columns(),
        )),
        children: vec![child],
    };
    let physical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Single,
            group_by: aggregate_group_key_ids(&mut memo),
            aggregates: vec![],
            output_layout: aggregate_output_layout(),
            output_columns: aggregate_output_columns(),
            state_inputs: vec![],
        }),
        children: vec![child],
    };

    for stats in [
        derive_statistics(&logical, &memo, &empty_stats_input()),
        derive_statistics(&physical, &memo, &empty_stats_input()),
    ] {
        assert_row_count_close(stats.output_row_count, expected);
        assert_eq!(
            stat_by_name(&stats.column_statistics, "k1").ndv_or_legacy_unknown_sentinel_for_test(),
            100.0
        );
        assert_eq!(
            stat_by_name(&stats.column_statistics, "k2").ndv_or_legacy_unknown_sentinel_for_test(),
            100.0
        );
        assert_eq!(
            stat_by_name(&stats.column_statistics, "k3").ndv_or_legacy_unknown_sentinel_for_test(),
            100.0
        );
    }
}

#[test]
fn aggregate_stats_empty_group_by_keeps_scalar_behavior() {
    use crate::optimizer::operator::{
        AggMode, LogicalAggregateOp, Operator, PhysicalHashAggregateOp,
    };

    let mut memo = Memo::new();
    let child = aggregate_ndv_child_group(&mut memo, 1_000_000.0, Confidence::Fallback);
    let logical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![],
            vec![],
            AggregateOutputLayout::new(vec![stats_output_column(4, "count(*)")], vec![]),
            vec![stats_output_column(4, "count(*)")],
        )),
        children: vec![child],
    };
    let physical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Single,
            group_by: vec![],
            aggregates: vec![],
            output_layout: AggregateOutputLayout::new(
                vec![stats_output_column(4, "count(*)")],
                vec![],
            ),
            output_columns: vec![stats_output_column(4, "count(*)")],
            state_inputs: vec![],
        }),
        children: vec![child],
    };

    let logical_stats = derive_statistics(&logical, &memo, &empty_stats_input());
    assert_eq!(logical_stats.output_row_count, 1.0);
    assert_eq!(logical_stats.row_count_confidence, Confidence::Estimated);
    assert_eq!(logical_stats.row_layout, vec![ColumnId::new_for_test(4)]);
    assert!(
        logical_stats.column_statistics[&ColumnId::new_for_test(4)]
            .ndv_value()
            .is_none()
    );

    let physical_stats = derive_statistics(&physical, &memo, &empty_stats_input());
    assert_eq!(physical_stats.output_row_count, 1.0);
    assert_eq!(physical_stats.row_count_confidence, Confidence::Estimated);
    assert_eq!(physical_stats.row_layout, vec![ColumnId::new_for_test(4)]);
    assert!(
        physical_stats.column_statistics[&ColumnId::new_for_test(4)]
            .ndv_value()
            .is_none()
    );
}

#[test]
fn derive_statistics_is_child_sensitive_across_groups() {
    use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
    use crate::optimizer::operator::{AggMode, Operator, PhysicalHashAggregateOp, ValuesOp};
    use crate::optimizer::statistics::ColumnStatistic;

    fn col_ref(id: u32, name: &str) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(id),
                qualifier: Some("t".to_string()),
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        }
    }
    fn output_column(id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),

            is_internal: false,
        }
    }
    // A leaf group with the given row_count and a single group-by column (id=1).
    fn child_with_stats(memo: &mut Memo, rows: f64, ndv: f64) -> usize {
        let id = memo.next_expr_id();
        let g = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![output_column(1, "k")], rows);
        props.column_statistics.insert(
            ColumnId::new_for_test(1),
            ColumnStatistic {
                min_value: 0.0,
                max_value: rows,
                nulls_fraction: 0.0,
                width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
                ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
            },
        );
        memo.groups[g].logical_props = Some(props);
        g
    }
    fn agg_over(child: usize, memo: &mut Memo) -> MExpr {
        let group_by = intern_exprs(
            &mut memo.scalars,
            &[col_ref(1, "k")],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let output_columns = vec![output_column(1, "k")];
        MExpr {
            id: memo.next_expr_id(), // id is irrelevant to derive_statistics
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by,
                aggregates: vec![],
                output_layout: AggregateOutputLayout::new(output_columns.clone(), vec![]),
                output_columns,
                state_inputs: vec![],
            }),
            children: vec![child],
        }
    }

    let mut memo = Memo::new();
    // big: rows=200, NDV=100 -> agg_group_rows = min(100, 200) = 100.
    let big = child_with_stats(&mut memo, 200.0, 100.0);
    // small: rows=100, NDV=50 -> agg_group_rows = min(50, 100) = 50.
    let small = child_with_stats(&mut memo, 100.0, 50.0);

    let big_stats = derive_statistics(&agg_over(big, &mut memo), &memo, &empty_stats_input());
    let small_stats = derive_statistics(&agg_over(small, &mut memo), &memo, &empty_stats_input());

    // Same op, different children -> different derived statistics. These two
    // aggregates have different children, so they are DIFFERENT memo groups;
    // this asserts derive_statistics is child-sensitive ACROSS groups. It does
    // NOT imply within-group per-expr variation: members of one group are
    // logically equivalent, so the per-group collapsed statistic is correct
    // (search now reads the per-group stat, not a per-expr derivation).
    assert!(
        big_stats.output_row_count > small_stats.output_row_count,
        "per-expr own_stats must differ: big={} small={}",
        big_stats.output_row_count,
        small_stats.output_row_count
    );
    assert_ne!(big_stats.output_row_count, small_stats.output_row_count);
}

fn col_ref(name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn eq_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn selected_comparison(
    operator: novarocks_scalar_types::OperatorFunction,
    left: TypedExpr,
    right: TypedExpr,
) -> TypedExpr {
    use novarocks_functions::FunctionBindingRequest;
    use novarocks_scalar_types::DecimalOverflowPolicy;

    let control = crate::optimizer::test_optimizer_control();
    let policy = crate::constant::test_constant_policy();
    let arguments = [&left, &right]
        .map(|argument| crate::analysis::function_argument(argument, policy, control).unwrap());
    let binding = sql_catalog![Value]
        .resolve_scalar_operator_binding(
            operator,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .expect("installed comparison for exact fixture arguments");
    crate::common::binary_operator::typed_call(
        crate::binding::SqlFunctionBinding::from_plan(
            crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(())),
            binding,
            DecimalOverflowPolicy::OutputNull,
        ),
        vec![left, right],
    )
}

fn and_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
    }
}

fn nested_expr(expr: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: expr.value_type.clone(),

        kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(expr)),
    }
}

fn filter_ndv_child_stat(ndv: f64) -> ColumnStatistic {
    ColumnStatistic {
        grounded: GroundedColumn {
            ndv: (ndv == 1000.).then_some(ndv),
            ..Default::default()
        },
        min_value: 7.0,
        max_value: 77.0,
        nulls_fraction: 0.0,
        width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
        ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
    }
}

fn filter_ndv_child_group(memo: &mut Memo) -> usize {
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![], 1_000.0);
    props.row_count_confidence = Confidence::Exact;
    props
        .column_statistics
        .insert(test_col_id("filter_col"), filter_ndv_child_stat(10.0));
    props
        .column_statistics
        .insert(test_col_id("payload"), filter_ndv_child_stat(1_000.0));
    memo.groups[group].logical_props = Some(props);
    group
}

fn assert_filter_caps_payload_ndv(stats: Statistics) {
    assert!(
        (stats.output_row_count - 100.0).abs() < 0.000_001,
        "expected filter output rows 100, got {}",
        stats.output_row_count
    );
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    let payload = stat_by_name(&stats.column_statistics, "payload");
    assert_eq!(payload.ndv_or_legacy_unknown_sentinel_for_test(), 100.0);
    assert_eq!(payload.grounded.ndv, Some(1000.));
    assert_eq!(payload.min_value, 7.0);
    assert_eq!(payload.max_value, 77.0);
}

#[test]
fn logical_filter_caps_payload_ndv_at_output_rows() {
    use crate::optimizer::operator::{FilterOp, Operator};

    let mut memo = Memo::new();
    let child = filter_ndv_child_group(&mut memo);
    let filter = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalFilter(FilterOp {
            predicate: intern_typed(
                &mut memo.scalars,
                &eq_expr(col_ref("filter_col"), int_lit(7)),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
        }),
        children: vec![child],
    };

    assert_filter_caps_payload_ndv(derive_statistics(&filter, &memo, &empty_stats_input()));
}

#[test]
fn physical_filter_caps_payload_ndv_at_output_rows() {
    use crate::optimizer::operator::{FilterOp, Operator};

    let mut memo = Memo::new();
    let child = filter_ndv_child_group(&mut memo);
    let filter = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalFilter(FilterOp {
            predicate: intern_typed(
                &mut memo.scalars,
                &eq_expr(col_ref("filter_col"), int_lit(7)),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
        }),
        children: vec![child],
    };

    assert_filter_caps_payload_ndv(derive_statistics(&filter, &memo, &empty_stats_input()));
}

#[test]
fn scan_group_stats() {
    let (name, ts) = make_table_stats("orders", 100_000, &[("id", 100_000.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let plan = scan_plan("orders", &["id"]);
    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((props.row_count - 100_000.0).abs() < 1.0);
    assert_eq!(props.output_columns.len(), 1);
    assert_eq!(props.output_columns[0].name, "id");
}

#[test]
fn filter_group_stats() {
    let (name, ts) = make_table_stats("t", 10_000, &[("a", 100.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let scan = scan_plan("t", &["a"]);
    let pred = eq_expr(col_ref("a"), int_lit(42));
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate: pred }),
        vec![scan],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Scan group (0): 10000 rows
    let scan_props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((scan_props.row_count - 10_000.0).abs() < 1.0);

    // Filter group (1): with column stats now flowing through
    // child_statistics, `a = 42` uses real NDV(a)=100 -> selectivity
    // 1/100 = 0.01 -> 10000 * 0.01 = 100 rows.
    let filter_props = memo.groups[1].logical_props.as_ref().unwrap();
    assert!((filter_props.row_count - 100.0).abs() < 1.0);
}

#[test]
fn every_inner_join_operator_gets_the_same_estimate() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{
        JoinDistribution, LogicalJoinOp, Operator, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
        PhysicalNestLoopJoinOp, ValuesOp,
    };

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, stats: &[(&str, f64)]) -> usize {
        let id = memo.next_expr_id();
        let group = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], 1_000.0);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[("l_k1", 100.0), ("l_k2", 100.0)]);
    let right = values_group(&mut memo, &[("r_k1", 100.0), ("r_k2", 100.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Broadcast,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![
                    PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: intern_typed(
                            &mut memo.scalars,
                            &col_ref("l_k1"),
                            crate::optimizer::test_optimizer_control(),
                        )
                        .unwrap(),
                        right: intern_typed(
                            &mut memo.scalars,
                            &col_ref("r_k1"),
                            crate::optimizer::test_optimizer_control(),
                        )
                        .unwrap(),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    },
                    PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: intern_typed(
                            &mut memo.scalars,
                            &col_ref("l_k2"),
                            crate::optimizer::test_optimizer_control(),
                        )
                        .unwrap(),
                        right: intern_typed(
                            &mut memo.scalars,
                            &col_ref("r_k2"),
                            crate::optimizer::test_optimizer_control(),
                        )
                        .unwrap(),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    },
                ],
                residual: None,
            },
        }),
        children: vec![left, right],
    };

    let condition = and_expr(
        eq_expr(col_ref("l_k1"), col_ref("r_k1")),
        eq_expr(col_ref("l_k2"), col_ref("r_k2")),
    );
    let condition = Some(
        intern_typed(
            &mut memo.scalars,
            &condition,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
    );
    let logical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition,
        }),
        children: vec![left, right],
    };
    let nested_loop = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
            member: None,
            join_type: JoinKind::Inner,
            condition,
        }),
        children: vec![left, right],
    };

    // The second key counts with the fourth root of its selectivity.
    for join in [&join, &logical, &nested_loop] {
        let stats = derive_statistics(join, &memo, &empty_stats_input());
        assert!(
            (stats.output_row_count - 10_000.0 * 0.01_f64.powf(0.25)).abs() < 1.0,
            "{:?}: {}",
            join.op,
            stats.output_row_count
        );
        assert_eq!(stats.row_count_confidence, Confidence::Estimated);
        for name in ["l_k1", "l_k2", "r_k1", "r_k2"] {
            assert_eq!(
                stat_by_name(&stats.column_statistics, name).ndv_value(),
                Some(100.0),
                "{:?}: {name}",
                join.op
            );
        }
    }
}

#[test]
fn physical_hash_join_caps_output_ndv_and_merges_key_equivalence() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{
        JoinDistribution, Operator, PhysicalHashJoinEqCondition, PhysicalHashJoinOp, ValuesOp,
    };

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(
        &mut memo,
        100.0,
        &[("l_key", 100.0), ("l_payload", 1_000.0)],
    );
    let right = values_group(&mut memo, 40.0, &[("r_key", 20.0), ("r_payload", 500.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Broadcast,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![PhysicalHashJoinEqCondition {
                    facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                    left: intern_typed(
                        &mut memo.scalars,
                        &col_ref("l_key"),
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap(),
                    right: intern_typed(
                        &mut memo.scalars,
                        &col_ref("r_key"),
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap(),
                    null_safe: false,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }],
                residual: None,
            },
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 40.0);
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_payload")
            .ndv_or_legacy_unknown_sentinel_for_test(),
        40.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_payload")
            .ndv_or_legacy_unknown_sentinel_for_test(),
        40.0
    );
}

#[test]
fn logical_join_stats_use_shared_cardinality_estimator_for_condition() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let id = memo.next_expr_id();
        let group = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 1_000.0, &[("l_key", 100.0)]);
    let right = values_group(&mut memo, 50.0, &[("r_key", 50.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &selected_comparison(
                        novarocks_scalar_types::OperatorFunction::Equal,
                        col_ref("l_key"),
                        col_ref("r_key"),
                    ),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert!(
        (stats.output_row_count - 500.0).abs() < 1.0,
        "expected shared estimator output, got {}",
        stats.output_row_count
    );
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    assert!(has_stat(&stats.column_statistics, "l_key"));
    assert!(has_stat(&stats.column_statistics, "r_key"));
}

#[test]
fn logical_join_condition_merges_key_equivalence_and_caps_payload_ndv() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(
        &mut memo,
        10_000.0,
        &[("l_key", 100.0), ("l_payload", 1_000_000.0)],
    );
    let right = values_group(
        &mut memo,
        4_000.0,
        &[("r_key", 20.0), ("r_payload", 500_000.0)],
    );
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &eq_expr(col_ref("l_key"), col_ref("r_key")),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 400_000.0);
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_payload")
            .ndv_or_legacy_unknown_sentinel_for_test(),
        400_000.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_payload")
            .ndv_or_legacy_unknown_sentinel_for_test(),
        400_000.0
    );
}

#[test]
fn logical_join_applies_only_residual_non_equi_selectivity() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(
        &mut memo,
        1_000.0,
        &[("l_key", 100.0), ("l_payload", 200.0)],
    );
    let right = values_group(&mut memo, 100.0, &[("r_key", 100.0)]);
    let condition = and_expr(
        eq_expr(col_ref("l_key"), col_ref("r_key")),
        eq_expr(col_ref("l_payload"), int_lit(7)),
    );
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &condition,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 5.0);
}

#[test]
fn selected_comparison_keeps_scan_selectivity_and_unknown_join_residual() {
    use novarocks_scalar_types::{FunctionValueType, OperatorFunction};

    let predicate = selected_comparison(
        OperatorFunction::Equal,
        col_ref("l_filter"),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(7)),
            value_type: FunctionValueType::new(DataType::Int32, false),
        },
    );
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let predicate = intern_typed(&mut arena, &predicate, control).unwrap();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let known = HashMap::from([(
        test_col_id("l_filter"),
        ColumnStatistic::for_test_with_ndv(20.0, Confidence::Exact),
    )]);
    assert_eq!(
        estimate_selectivity_scalar(&arena, predicate, &known, &HashMap::new(), &mut work)
            .unwrap()
            .cost,
        0.05
    );
    // A measured quarter must not trigger the unknown residual heuristic.
    let quarter = HashMap::from([(
        test_col_id("l_filter"),
        ColumnStatistic::for_test_with_ndv(4.0, Confidence::Exact),
    )]);
    assert_eq!(
        estimate_join_residual_selectivity_scalar(
            &arena,
            predicate,
            &quarter,
            &HashMap::new(),
            &mut work
        )
        .unwrap()
        .cost,
        0.25
    );
    let unknown = HashMap::from([(test_col_id("l_filter"), ColumnStatistic::unknown())]);
    let join = estimate_join_condition_scalar(
        &arena,
        Some(predicate),
        &unknown,
        &HashMap::new(),
        &mut work,
    )
    .unwrap();
    assert!(join.eq_key_ndvs.is_empty());
    assert_eq!(
        join.residual_selectivity,
        Some((0.5, Confidence::Estimated))
    );
    work.finish().unwrap();
}

#[test]
fn logical_join_reversed_condition_merges_key_equivalence() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 10_000.0, &[("l_key", 100.0)]);
    let right = values_group(&mut memo, 4_000.0, &[("r_key", 20.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &eq_expr(col_ref("r_key"), col_ref("l_key")),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_key").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
}

#[test]
fn logical_join_nested_and_condition_merges_multiple_key_pairs() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 10_000.0, &[("l_k1", 100.0), ("l_k2", 500.0)]);
    let right = values_group(&mut memo, 4_000.0, &[("r_k1", 20.0), ("r_k2", 50.0)]);
    let condition = nested_expr(and_expr(
        nested_expr(selected_comparison(
            novarocks_scalar_types::OperatorFunction::Equal,
            col_ref("l_k1"),
            col_ref("r_k1"),
        )),
        nested_expr(selected_comparison(
            novarocks_scalar_types::OperatorFunction::Identical,
            col_ref("r_k2"),
            col_ref("l_k2"),
        )),
    ));
    let condition = intern_typed(
        &mut memo.scalars,
        &condition,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(condition),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    // The strongest key counts in full and the other one with its fourth root.
    let expected = 10_000.0 * 4_000.0 / 500.0 * 0.01_f64.powf(0.25);
    assert!(
        (stats.output_row_count - expected).abs() < 1.0,
        "{}",
        stats.output_row_count
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_k1").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_k1").ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_k2").ndv_or_legacy_unknown_sentinel_for_test(),
        50.0
    );
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_k2").ndv_or_legacy_unknown_sentinel_for_test(),
        50.0
    );
}

#[test]
fn logical_join_unknown_key_ndv_does_not_collapse_real_side_to_one() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn values_group(memo: &mut Memo, rows: f64, name: &str, stat: ColumnStatistic) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        props.column_statistics.insert(test_col_id(name), stat);
        memo.groups[group].logical_props = Some(props);
        group
    }

    let real_key = ColumnStatistic {
        min_value: 0.0,
        max_value: 1_000.0,
        nulls_fraction: 0.0,
        width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
        ..ColumnStatistic::for_test_with_ndv(100.0, Confidence::Exact)
    };

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 10_000.0, "l_key", real_key);
    let right = values_group(&mut memo, 4_000.0, "r_key", ColumnStatistic::unknown());
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &selected_comparison(
                        novarocks_scalar_types::OperatorFunction::Equal,
                        col_ref("l_key"),
                        col_ref("r_key"),
                    ),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(
        stat_by_name(&stats.column_statistics, "l_key").ndv_or_legacy_unknown_sentinel_for_test(),
        100.0
    );
    // Matched rows hold only values of the counted side.
    assert_eq!(
        stat_by_name(&stats.column_statistics, "r_key").ndv_value(),
        Some(100.0)
    );
}

#[test]
fn p4_self_join_same_name_columns_keep_distinct_statistics() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn col_ref_with_id(column_id: ColumnId) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier: None,
                column: "id".to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, column_id: ColumnId, ndv: f64) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        props.column_statistics.insert(column_id, column_stat(ndv));
        memo.groups[group].logical_props = Some(props);
        group
    }

    let left_id = ColumnId::new_for_test(101);
    let right_id = ColumnId::new_for_test(201);
    let mut memo = Memo::new();
    let left = values_group(&mut memo, 10_000.0, left_id, 100.0);
    let right = values_group(&mut memo, 4_000.0, right_id, 20.0);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &eq_expr(col_ref_with_id(left_id), col_ref_with_id(right_id)),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert_eq!(stats.output_row_count, 400_000.0);
    assert_eq!(
        stats.column_statistics[&left_id].ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
    assert_eq!(
        stats.column_statistics[&right_id].ndv_or_legacy_unknown_sentinel_for_test(),
        20.0
    );
}

#[test]
fn physical_nest_loop_join_stats_use_shared_cardinality_estimator_for_non_equi_semi() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{Operator, PhysicalNestLoopJoinOp, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let id = memo.next_expr_id();
        let group = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 1_000.0, &[("l_filter", 100.0)]);
    let right = values_group(&mut memo, 50.0, &[("r_payload", 50.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
            member: None,
            join_type: JoinKind::LeftSemi,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &eq_expr(col_ref("l_filter"), int_lit(7)),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert!(
        (stats.output_row_count - 10.0).abs() < 1.0,
        "expected shared estimator output, got {}",
        stats.output_row_count
    );
    assert_eq!(stats.row_count_confidence, Confidence::Estimated);
    assert!(has_stat(&stats.column_statistics, "l_filter"));
    assert!(!has_stat(&stats.column_statistics, "r_payload"));
}

#[test]
fn physical_nest_loop_right_anti_keeps_only_right_side_stats() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{Operator, PhysicalNestLoopJoinOp, ValuesOp};

    fn column_stat(ndv: f64) -> ColumnStatistic {
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1_000.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
        }
    }

    fn values_group(memo: &mut Memo, rows: f64, stats: &[(&str, f64)]) -> usize {
        let id = memo.next_expr_id();
        let group = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], rows);
        props.row_count_confidence = Confidence::Exact;
        for &(name, ndv) in stats {
            props
                .column_statistics
                .insert(test_col_id(name), column_stat(ndv));
        }
        memo.groups[group].logical_props = Some(props);
        group
    }

    let mut memo = Memo::new();
    let left = values_group(&mut memo, 1_000.0, &[("l_payload", 100.0)]);
    let right = values_group(&mut memo, 50.0, &[("r_filter", 50.0)]);
    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
            member: None,
            join_type: JoinKind::RightAnti,
            condition: Some(
                intern_typed(
                    &mut memo.scalars,
                    &eq_expr(col_ref("r_filter"), int_lit(7)),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            ),
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    assert!(
        (stats.output_row_count - 20.0).abs() < 1.0,
        "expected right anti output, got {}",
        stats.output_row_count
    );
    assert!(!has_stat(&stats.column_statistics, "l_payload"));
    assert!(has_stat(&stats.column_statistics, "r_filter"));
}

#[test]
fn window_stats_preserve_child_columns_and_mark_window_outputs_fallback() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{Operator, ValuesOp, WindowOp};

    fn window_expr(output_name: &str) -> WindowExpr {
        WindowExpr {
            name: "row_number".to_string(),
            args: vec![],
            distinct: false,
            binding: crate::analysis::test_window_binding(
                "row_number",
                &[],
                DataType::Int64,
                false,
            ),
            function_order_by: vec![],
            aggregate_binding: None,
            partition_by: vec![],
            order_by: vec![],
            window_frame: None,
            result_type: DataType::Int64,
            output_name: output_name.to_string(),
            output_column_id: test_col_id(output_name),
            ignore_nulls: false,
        }
    }

    fn child_group(memo: &mut Memo) -> usize {
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![stats_output_column(1, "base")], 25.0);
        props.row_count_confidence = Confidence::Exact;
        props.column_statistics.insert(
            test_col_id("base"),
            ColumnStatistic {
                min_value: 1.0,
                max_value: 10.0,
                nulls_fraction: 0.0,
                width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
                ..ColumnStatistic::for_test_with_ndv(10.0, Confidence::Exact)
            },
        );
        memo.groups[group].logical_props = Some(props);
        group
    }

    fn assert_window_stats(stats: Statistics) {
        assert_eq!(stats.output_row_count, 25.0);
        assert_eq!(stats.row_count_confidence, Confidence::Exact);
        assert_eq!(
            stat_by_name(&stats.column_statistics, "base")
                .ndv_or_legacy_unknown_sentinel_for_test(),
            10.0
        );
        let row_number = stat_by_name(&stats.column_statistics, "rn");
        assert_eq!(row_number.confidence, Confidence::Fallback);
        assert_eq!(row_number.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    }

    let mut memo = Memo::new();
    let child = child_group(&mut memo);
    let logical_window_exprs = intern_window_exprs(
        &mut memo.scalars,
        &[window_expr("rn")],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let logical_window = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: logical_window_exprs,
            output_columns: vec![stats_output_column(1, "base"), stats_output_column(2, "rn")],
        }),
        children: vec![child],
    };
    assert_window_stats(derive_statistics(
        &logical_window,
        &memo,
        &empty_stats_input(),
    ));

    let physical_window_exprs = intern_window_exprs(
        &mut memo.scalars,
        &[window_expr("rn")],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let physical_window = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: physical_window_exprs,
            output_columns: vec![stats_output_column(1, "base"), stats_output_column(2, "rn")],
        }),
        children: vec![child],
    };
    assert_window_stats(derive_statistics(
        &physical_window,
        &memo,
        &empty_stats_input(),
    ));
}

#[test]
fn join_group_stats() {
    let (ln, lt) = make_table_stats("lineitem", 6_000_000, &[("l_orderkey", 1_500_000.0)]);
    let (on, ot) = make_table_stats("orders", 1_500_000, &[("o_orderkey", 1_500_000.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(ln, lt);
    table_stats.insert(on, ot);

    let left = scan_plan("lineitem", &["l_orderkey"]);
    let right = scan_plan("orders", &["o_orderkey"]);
    let cond = eq_expr(col_ref("l_orderkey"), col_ref("o_orderkey"));

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond),
        }),
        vec![left, right],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Join group should have stats derived.
    let join_props = memo.groups[2].logical_props.as_ref().unwrap();
    assert!(join_props.row_count > 0.0);
    // Output columns should include both sides.
    assert_eq!(join_props.output_columns.len(), 2);
}

#[test]
fn aggregate_group_stats() {
    let (name, ts) = make_table_stats("t", 100_000, &[("status", 5.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let scan = scan_plan("t", &["status"]);
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref("status")],
            aggregates: vec![],
            output_columns: vec![OutputColumn {
                column_id: ColumnId::UNSET,
                name: "status".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![scan],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Agg group: real NDV(status)=5 now flows through child_statistics,
    // so output = min(5, 100000) = 5.
    let agg_props = memo.groups[1].logical_props.as_ref().unwrap();
    assert!((agg_props.row_count - 5.0).abs() < 1.0);
}

#[test]
fn limit_group_stats() {
    let (name, ts) = make_table_stats("t", 100_000, &[("a", 100.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let scan = scan_plan("t", &["a"]);
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Limit(PlanLimitNode {
            requires_order: false,
            limit: Some(10),
            offset: None,
            with_ties: false,
        }),
        vec![scan],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let limit_props = memo.groups[1].logical_props.as_ref().unwrap();
    assert!((limit_props.row_count - 10.0).abs() < 0.01);
}

#[test]
fn cte_consume_propagates_produce_row_count() {
    // Create a plan: CTEAnchor(CTEProduce(Scan), CTEConsume)
    // The CTEConsume should inherit the produce group's row count,
    // not use the old hardcoded 1000.
    let (name, ts) = make_table_stats("orders", 250_000, &[("id", 100_000.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let scan = scan_plan("orders", &["id"]);
    let produce = LogicalPlanNode::new(
        LogicalPlanKind::CTEProduce(PlanCTEProduceNode {
            cte_id: 1,
            output_columns: vec![OutputColumn {
                column_id: ColumnId::UNSET,
                name: "id".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
        }),
        vec![scan],
        None,
    );
    let consume = LogicalPlanNode::new(
        LogicalPlanKind::CTEConsume(PlanCTEConsumeNode {
            cte_id: 1,
            alias: "cte_orders".to_string(),
            output_columns: vec![OutputColumn {
                column_id: ColumnId::UNSET,
                name: "id".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
            producer_column_ids: vec![ColumnId::UNSET],
        }),
        vec![],
        None,
    );
    let anchor = LogicalPlanNode::new(
        LogicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id: 1 }),
        vec![produce, consume],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&anchor, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Group 0: Scan (250000 rows from table stats)
    let scan_props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((scan_props.row_count - 250_000.0).abs() < 1.0);

    // Group 1: CTEProduce (passthrough from scan = 250000)
    let produce_props = memo.groups[1].logical_props.as_ref().unwrap();
    assert!((produce_props.row_count - 250_000.0).abs() < 1.0);

    // Group 2: CTEConsume (should propagate produce group's row count)
    let consume_props = memo.groups[2].logical_props.as_ref().unwrap();
    assert!(
        (consume_props.row_count - 250_000.0).abs() < 1.0,
        "CTEConsume should propagate produce group's row count (250000), got {}",
        consume_props.row_count
    );

    // Group 3: CTEAnchor (passthrough from consumer = 250000)
    let anchor_props = memo.groups[3].logical_props.as_ref().unwrap();
    assert!((anchor_props.row_count - 250_000.0).abs() < 1.0);
}

#[test]
fn cte_consume_remaps_produce_column_statistics_to_consume_columns() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{CTEConsumeOp, Operator, ValuesOp};

    let cte_id: crate::analysis::cte::CteId = 1;
    let mut memo = Memo::new();

    // Producer group: output column id 1 ("customer_id"), NDV 50_000, 100_000 rows.
    let produce_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut produce_props =
        LogicalProperties::new(vec![stats_output_column(1, "customer_id")], 100_000.0);
    produce_props.row_count_confidence = Confidence::Estimated;
    produce_props.column_statistics.insert(
        ColumnId::new_for_test(1),
        set_op_column_stat(0.0, 50_000.0, 0.0, 8.0, 50_000.0, Confidence::Estimated),
    );
    memo.groups[produce_group].logical_props = Some(produce_props);
    memo.cte_produce_groups.insert(cte_id, produce_group);

    // Consume re-exposes the producer column under a DIFFERENT column id (7),
    // exactly as a second `year_total` reference would in tpc-ds q4.
    let consume = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalCTEConsume(CTEConsumeOp {
            cte_id,
            alias: "t_s_firstyear".to_string(),
            output_columns: vec![stats_output_column(7, "customer_id")],
            producer_column_ids: vec![ColumnId::new_for_test(1)],
        }),
        children: vec![],
    };

    let stats = derive_statistics(&consume, &memo, &empty_stats_input());

    assert!(
        (stats.output_row_count - 100_000.0).abs() < 1.0,
        "row count should still propagate from producer, got {}",
        stats.output_row_count
    );

    // The producer NDV must reach the consume keyed by the CONSUME column id (7).
    // Without this, a self-join on the CTE key sees no NDV and the join estimator
    // falls back to a cross-product, exploding cardinality (tpc-ds q4/q11/q31/q74).
    let stat = stats
        .column_statistics
        .get(&ColumnId::new_for_test(7))
        .expect("consume must carry producer column stats remapped to its own column id");
    assert!(
        (stat.ndv_or_legacy_unknown_sentinel_for_test() - 50_000.0).abs() < 1.0,
        "expected propagated NDV 50000, got {}",
        stat.ndv_or_legacy_unknown_sentinel_for_test()
    );
    // The producer-side column id must not leak into the consume's statistics.
    assert!(
        !stats
            .column_statistics
            .contains_key(&ColumnId::new_for_test(1)),
        "producer column id must not leak into consume stats"
    );
}

#[test]
fn pruned_cte_consume_uses_only_the_mapped_producer_statistics() {
    use crate::optimizer::cost::grounded_bytes;
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{CTEConsumeOp, ValuesOp};

    let mut memo = Memo::new();
    let text = OutputColumn {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
        ..stats_output_column(2, "txt")
    };
    let columns = vec![stats_output_column(1, "id"), text.clone()];
    let producer = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: columns.clone(),
        }),
        children: vec![],
    });
    memo.cte_produce_groups.insert(1, producer);
    let mut props = LogicalProperties::new(columns, 200_000.);
    props.grounded_rows = GroundedRows::UpperBound(200_000.);
    props.column_statistics.insert(
        ColumnId::new_for_test(1),
        set_op_column_stat(0., 100., 0., 9., 100., Confidence::Estimated),
    );
    memo.groups[producer].logical_props = Some(props);

    // Another consumer needs id. This one only retained txt.
    let output_id = ColumnId::new_for_test(7);
    let consume = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalCTEConsume(CTEConsumeOp {
            cte_id: 1,
            alias: "q".into(),
            producer_column_ids: vec![text.column_id],
            output_columns: vec![OutputColumn {
                column_id: output_id,
                ..text
            }],
        }),
        children: vec![],
    };
    let sparse = derive_statistics(&consume, &memo, &empty_stats_input());
    assert_eq!(sparse.grounded_rows, GroundedRows::UpperBound(200_000.));
    assert_eq!(sparse.column_statistics[&output_id].ndv_value(), None);
    assert_eq!(grounded_bytes(&sparse), None);

    let props = memo.groups[producer].logical_props.as_mut().unwrap();
    props.column_statistics.insert(
        ColumnId::new_for_test(2),
        ColumnStatistic {
            width: ColumnWidth::Variable {
                non_null_average: 12.,
            },
            reported_width_source: Some(StatsSource::TestFixture),
            ..ColumnStatistic::for_test_with_ndv(42., Confidence::Estimated)
        },
    );
    let reported = derive_statistics(&consume, &memo, &empty_stats_input());
    assert_eq!(
        reported.column_statistics[&output_id].ndv_value(),
        Some(42.)
    );
    assert_eq!(grounded_bytes(&reported), Some(200_000. * 17.));
}

#[test]
fn cte_self_join_on_key_does_not_explode_to_cross_product() {
    // Reproduces the tpc-ds q4/q11/q31/q74 shape: a `year_total`-style CTE
    // consumed twice and self-joined on its grouping key (customer_id).
    // Before producer column stats reached the consume, the join keys had
    // no NDV and the estimator cross-producted the two consumes:
    // 250_000 * 250_000 * 0.25 ~= 1.56e10. With the producer NDV propagated,
    // the equi-join collapses to |L|*|R|/ndv ~= 694k.
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{
        CTEConsumeOp, JoinDistribution, Operator, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
        ValuesOp,
    };

    fn col_ref_id(id: u32, name: &str) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(id),
                qualifier: None,
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        }
    }

    let cte_id: crate::analysis::cte::CteId = 1;
    let mut memo = Memo::new();

    // Producer: 250_000 rows grouped by customer_id (NDV 90_000), id 100.
    let produce_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut produce_props =
        LogicalProperties::new(vec![stats_output_column(100, "customer_id")], 250_000.0);
    produce_props.row_count_confidence = Confidence::Estimated;
    produce_props.column_statistics.insert(
        ColumnId::new_for_test(100),
        set_op_column_stat(0.0, 90_000.0, 0.0, 8.0, 90_000.0, Confidence::Estimated),
    );
    memo.groups[produce_group].logical_props = Some(produce_props);
    memo.cte_produce_groups.insert(cte_id, produce_group);

    // Two consumes re-expose customer_id under distinct ids (701, 801),
    // each derived through the real consume path then stored on its group.
    let mut consume_group = |col_id: u32, alias: &str| -> usize {
        let expr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalCTEConsume(CTEConsumeOp {
                cte_id,
                alias: alias.to_string(),
                output_columns: vec![stats_output_column(col_id, "customer_id")],
                producer_column_ids: vec![ColumnId::new_for_test(100)],
            }),
            children: vec![],
        };
        let derived = derive_statistics(&expr, &memo, &empty_stats_input());
        let group = memo.new_group(expr);
        let mut props = LogicalProperties::new(
            vec![stats_output_column(col_id, "customer_id")],
            derived.output_row_count,
        );
        props.row_count_confidence = derived.row_count_confidence;
        props.column_statistics = derived.column_statistics;
        memo.groups[group].logical_props = Some(props);
        group
    };
    let left = consume_group(701, "t_s_firstyear");
    let right = consume_group(801, "t_s_secyear");

    let join = MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Broadcast,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![PhysicalHashJoinEqCondition {
                    facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                    left: intern_typed(
                        &mut memo.scalars,
                        &col_ref_id(701, "customer_id"),
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap(),
                    right: intern_typed(
                        &mut memo.scalars,
                        &col_ref_id(801, "customer_id"),
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap(),
                    null_safe: false,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }],
                residual: None,
            },
        }),
        children: vec![left, right],
    };

    let stats = derive_statistics(&join, &memo, &empty_stats_input());

    // Bounded: nowhere near the ~1.56e10 cross-product. A loose upper bound
    // keeps the test robust to estimator-constant tuning while still failing
    // hard if the cross-product regression returns.
    assert!(
        stats.output_row_count < 2_000_000.0,
        "CTE self-join on a key must not cross-product; got {}",
        stats.output_row_count
    );
    assert!(
        stats.output_row_count > 100_000.0,
        "equi-join on the CTE key should stay in a sane range, got {}",
        stats.output_row_count
    );
}

#[test]
fn cte_consume_propagates_produce_column_statistics_through_real_pipeline() {
    // End-to-end through logical_plan_to_memo + derive_group_statistics:
    // the producer's column NDV must reach the consume group, so a join on
    // the CTE key sees real key statistics instead of a Fallback NDV. The
    // hand-built unit test exercises the remap directly; this one proves the
    // real conversion + derivation pipeline populates and forwards the stats.
    let (name, ts) = make_table_stats("orders", 250_000, &[("id", 100_000.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    let scan = scan_plan("orders", &["id"]);
    let produce = LogicalPlanNode::new(
        LogicalPlanKind::CTEProduce(PlanCTEProduceNode {
            cte_id: 1,
            output_columns: vec![OutputColumn {
                column_id: test_col_id("id"),
                name: "id".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
        }),
        vec![scan],
        None,
    );
    let consume = LogicalPlanNode::new(
        LogicalPlanKind::CTEConsume(PlanCTEConsumeNode {
            cte_id: 1,
            alias: "cte_orders".to_string(),
            output_columns: vec![OutputColumn {
                column_id: test_col_id("consume_id"),
                name: "id".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
            producer_column_ids: vec![test_col_id("id")],
        }),
        vec![],
        None,
    );
    let anchor = LogicalPlanNode::new(
        LogicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id: 1 }),
        vec![produce, consume],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&anchor, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Group 2: CTEConsume — must now carry the producer's column statistics.
    let consume_props = memo.groups[2].logical_props.as_ref().unwrap();
    assert!((consume_props.row_count - 250_000.0).abs() < 1.0);
    assert!(
        !consume_props.column_statistics.is_empty(),
        "consume must carry producer column statistics through the real pipeline"
    );
    // The scan caps NDV(id) at its row count: min(100_000, 250_000) = 100_000.
    let propagated_ndv = consume_props
        .column_statistics
        .values()
        .map(|s| s.ndv_or_legacy_unknown_sentinel_for_test())
        .fold(0.0_f64, f64::max);
    assert!(
        (propagated_ndv - 100_000.0).abs() < 1.0,
        "consume should see the producer NDV (100000), got {}",
        propagated_ndv
    );
}

#[test]
fn values_group_stats() {
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![vec![], vec![], vec![]],
            columns: vec![OutputColumn {
                column_id: ColumnId::UNSET,
                name: "x".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            }],
        }),
        vec![],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[0].logical_props.as_ref().unwrap();
    assert!((props.row_count - 3.0).abs() < 0.01);
    assert_eq!(props.output_columns.len(), 1);
}

#[test]
fn generate_series_synthesizes_exact_column_statistics() {
    use crate::optimizer::memo::MExpr;
    use crate::optimizer::operator::{GenerateSeriesOp, Operator};

    let col = ColumnId::new_for_test(42);
    let memo = Memo::new();
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalGenerateSeries(GenerateSeriesOp {
            start: 1,
            end: 1000,
            step: 1,
            column_name: "gs".to_string(),
            alias: None,
            output_column_id: col,
        }),
        children: vec![],
    };

    let stats = derive_statistics(&expr, &memo, &empty_stats_input());

    assert!((stats.output_row_count - 1000.0).abs() < 1.0);
    // start=1, end=1000, step=1 -> 1000 distinct values in [1, 1000], all unique.
    let cs = stats
        .column_statistics
        .get(&col)
        .expect("generate_series output column must carry exact statistics");
    assert!(
        (cs.ndv_or_legacy_unknown_sentinel_for_test() - 1000.0).abs() < 1.0,
        "NDV should equal row count, got {}",
        cs.ndv_or_legacy_unknown_sentinel_for_test()
    );
    assert!((cs.min_value - 1.0).abs() < 1e-9, "min should be start");
    assert!((cs.max_value - 1000.0).abs() < 1e-9, "max should be end");
    assert_eq!(cs.confidence, Confidence::Exact);
}

#[test]
fn values_statistics_order_nan_without_losing_finite_extrema() {
    use crate::optimizer::memo::MExpr;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let mut memo = Memo::new();
    let mut column = stats_output_column(7, "v");
    column.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false);
    // This order triggered the sort's total-order assertion when unordered
    // comparisons were treated as equality.
    let rows = [
        3.,
        7.,
        2.,
        3.,
        2.,
        1.,
        1.,
        2.,
        f64::NAN,
        4.,
        6.,
        0.,
        f64::NAN,
        9.,
        8.,
        2.,
        7.,
        4.,
        9.,
        0.,
        7.,
    ]
    .into_iter()
    .map(|x| {
        let expr = TypedExpr {
            kind: ExprKind::Literal(crate::analysis::LiteralValue::Float(x)),
            value_type: column.value_type.clone(),
        };
        intern_exprs(
            &mut memo.scalars,
            &[expr],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
    })
    .collect();
    let values = ValuesOp {
        rows,
        columns: vec![column],
    };
    for op in [
        Operator::LogicalValues(values.clone()),
        Operator::PhysicalValues(values),
    ] {
        let expr = MExpr {
            id: memo.next_expr_id(),
            op,
            children: vec![],
        };
        let stats = derive_statistics(&expr, &memo, &empty_stats_input());
        let cs = &stats.column_statistics[&ColumnId::new_for_test(7)];
        assert_eq!(stats.output_row_count, 21.0);
        assert_eq!((cs.min_value, cs.max_value), (0.0, 9.0));
        // Nine finite values and two NaNs under the existing EPSILON rule.
        assert_eq!(cs.ndv_or_legacy_unknown_sentinel_for_test(), 11.0);
    }
}

#[test]
fn values_synthesizes_exact_column_statistics_from_literals() {
    use crate::optimizer::memo::MExpr;
    use crate::optimizer::operator::{Operator, ValuesOp};

    let col = ColumnId::new_for_test(7);
    let mut memo = Memo::new();
    let rows = vec![
        intern_exprs(
            &mut memo.scalars,
            &[int_lit(1)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
        intern_exprs(
            &mut memo.scalars,
            &[int_lit(2)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
        intern_exprs(
            &mut memo.scalars,
            &[int_lit(3)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap(),
    ];
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows,
            columns: vec![stats_output_column(7, "v")],
        }),
        children: vec![],
    };
    let stats = derive_statistics(&expr, &memo, &empty_stats_input());
    assert!((stats.output_row_count - 3.0).abs() < 1e-9);
    let cs = stats
        .column_statistics
        .get(&col)
        .expect("values column must carry literal-derived statistics");
    assert!(
        (cs.ndv_or_legacy_unknown_sentinel_for_test() - 3.0).abs() < 1e-9,
        "3 distinct literals -> NDV 3, got {}",
        cs.ndv_or_legacy_unknown_sentinel_for_test()
    );
    assert!((cs.min_value - 1.0).abs() < 1e-9);
    assert!((cs.max_value - 3.0).abs() < 1e-9);
    assert_eq!(cs.confidence, Confidence::Exact);
}

#[test]
fn table_function_passes_through_child_column_statistics() {
    use crate::optimizer::memo::{LogicalProperties, MExpr};
    use crate::optimizer::operator::{Operator, TableFunctionOp, ValuesOp};

    let base = ColumnId::new_for_test(3);
    let mut memo = Memo::new();
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![stats_output_column(3, "base")], 1000.0);
    props.row_count_confidence = Confidence::Estimated;
    props.column_statistics.insert(
        base,
        set_op_column_stat(0.0, 50.0, 0.0, 8.0, 50.0, Confidence::Estimated),
    );
    memo.groups[child].logical_props = Some(props);

    let tf = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalTableFunction(TableFunctionOp {
            function_name: "unnest".to_string(),
            args: vec![],
            binding: crate::optimizer::scalar::test_table_binding(
                &ScalarArena::new(),
                "unnest",
                &[],
                &[],
            ),
            output_columns: vec![],
            alias: None,
            ordinality: None,
            is_left_join: true,
        }),
        children: vec![child],
    };
    let stats = derive_statistics(&tf, &memo, &empty_stats_input());
    let cs = stats
        .column_statistics
        .get(&base)
        .expect("table function must pass through child column statistics");
    assert!(
        (cs.ndv_or_legacy_unknown_sentinel_for_test() - 50.0).abs() < 1e-9,
        "child NDV should pass through, got {}",
        cs.ndv_or_legacy_unknown_sentinel_for_test()
    );
}

#[test]
fn project_group_stats_preserve_project_item_output_column_id() {
    let out_id = ColumnId::new_for_test(42);
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(1)),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                },
                output_name: "col1".to_string(),
                output_column_id: out_id,
            }],
            output_qualifier: None,
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![vec![]],
                columns: vec![],
            }),
            vec![],
            None,
        )],
        None,
    );

    let mut memo = Memo::new();
    logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props = memo.groups[1].logical_props.as_ref().unwrap();
    assert_eq!(props.output_columns.len(), 1);
    assert_eq!(props.output_columns[0].column_id, out_id);
}

fn col_stat(min: f64, max: f64, ndv: f64) -> ColumnStatistic {
    ColumnStatistic {
        min_value: min,
        max_value: max,
        nulls_fraction: 0.0,
        width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
        ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Exact)
    }
}

fn between_expr(expr: TypedExpr, low: TypedExpr, high: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_inclusive_range(expr, low, high)
}

#[test]
fn between_uses_range_selectivity() {
    let mut cs = HashMap::new();
    cs.insert(test_col_id("a"), col_stat(0.0, 100.0, 100.0));
    // a BETWEEN 0 AND 50 over [0,100]: ge = clamp((100-0+1)/100) = 0.99,
    // le = (50-0+1)/100 = 0.51, product ≈ 0.5049.
    let pred = between_expr(col_ref("a"), int_lit(0), int_lit(50));
    let sel = estimate_selectivity_for_test(&pred, &cs);
    assert!(sel > 0.45 && sel < 0.56, "between selectivity was {sel}");
}

#[test]
fn not_between_is_complement_of_between() {
    let mut cs = HashMap::new();
    cs.insert(test_col_id("a"), col_stat(0.0, 100.0, 100.0));
    // NOT (a BETWEEN 0 AND 10) over [0,100]:
    //   ge(a >= 0) = clamp((100-0+1)/100) = 0.99
    //   le(a <= 10) = (10-0+1)/100 = 0.11
    //   between sel = 0.99 * 0.11 ≈ 0.109
    //   NOT BETWEEN sel = 1 - 0.109 ≈ 0.891
    // The negated value (~0.89) is clearly distinct from the positive (~0.11),
    // so this test genuinely exercises the negated branch.
    let pred = crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::BooleanNot,
        vec![crate::common::binary_operator::test_inclusive_range(
            col_ref("a"),
            int_lit(0),
            int_lit(10),
        )],
    );
    let sel = estimate_selectivity_for_test(&pred, &cs);
    assert!(
        sel > 0.85 && sel < 0.93,
        "not-between selectivity was {sel}"
    );
}

#[test]
fn derive_group_statistics_skips_already_computed_groups() {
    use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
    use crate::optimizer::operator::{Operator, ValuesOp};

    let mut memo = Memo::new();

    // Group A: simulates a group computed by an earlier derive pass. The
    // sentinel row_count 999_999 is a value the real derivation would never
    // produce for an empty LogicalValues (which derives to 0).
    let group_a = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    memo.groups[group_a].logical_props = Some(LogicalProperties::new(vec![], 999_999.0));

    // Group B: simulates a fresh group minted by implement() — logical_props=None.
    let group_b = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    assert!(memo.groups[group_b].logical_props.is_none());

    derive_group_statistics(
        &mut memo,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // Group A was memoized/skipped — sentinel preserved (NOT recomputed to 0).
    assert_eq!(
        memo.groups[group_a]
            .logical_props
            .as_ref()
            .unwrap()
            .row_count,
        999_999.0,
        "already-computed group must be skipped, not recomputed"
    );
    // Group B (None) must still be derived.
    assert!(
        memo.groups[group_b].logical_props.is_some(),
        "fresh (None) group must still be derived"
    );
}

// -----------------------------------------------------------------------
// pick_group_representative — lexicographic confidence argmax collapse
// -----------------------------------------------------------------------

/// Build a leaf-scan `MExpr` for `table` over a single column `col` by
/// converting a scan plan into a throwaway memo and extracting its sole
/// logical expr. Scans are leaves (`children: vec![]`), so the resulting
/// `MExpr` carries no group references and can be inserted into any group.
fn scan_mexpr(table: &str, col: &str) -> MExpr {
    let mut tmp = Memo::new();
    let g = logical_plan_to_memo_for_test(&scan_plan(table, &[col]), &mut tmp);
    tmp.groups[g].logical_exprs[0].clone()
}

/// A scan of a table registered with table stats derives `Exact`
/// confidence; a scan of an unregistered table derives `Fallback`. This
/// confirms two members of the SAME group can derive DIFFERENT confidences
/// via the real `derive_statistics` (the precondition for the argmax tests).
#[test]
fn pick_representative_argmax_picks_higher_source_confidence_not_first() {
    // Only `with_stats` is registered, so its scan derives Exact; the
    // `no_stats` scan derives Fallback.
    let (name, ts) = make_table_stats("with_stats", 1_000, &[("a", 50.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    // Member at index 0 = Fallback (no stats); member at index 1 = Exact
    // (with stats). Higher confidence is deliberately NOT first, to prove
    // the pick is argmax and not `first()`.
    let mut memo = Memo::new();
    let group = memo.new_group(scan_mexpr("no_stats", "a"));
    memo.push_alternative(group, scan_mexpr("with_stats", "a"));

    // Sanity: confirm the two members really do derive different confidence.
    let m0 = memo.groups[group].logical_exprs[0].clone();
    let m1 = memo.groups[group].logical_exprs[1].clone();
    assert_eq!(
        derive_statistics(&m0, &memo, &query_stats_input_for_test(&table_stats))
            .row_count_confidence,
        Confidence::Fallback,
        "index-0 member (unregistered table) must derive Fallback"
    );
    assert_eq!(
        derive_statistics(&m1, &memo, &query_stats_input_for_test(&table_stats))
            .row_count_confidence,
        Confidence::Exact,
        "index-1 member (registered table) must derive Exact"
    );

    // argmax must pick the Exact member (index 1), not first().
    let (chosen, stats) = pick_group_representative(
        &memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .expect("non-empty group");
    assert_eq!(
        stats.row_count_confidence,
        Confidence::Exact,
        "argmax must pick the higher-confidence (Exact) member"
    );
    assert!(
        (stats.output_row_count - 1_000.0).abs() < 1.0,
        "stats must come from the with_stats scan (1000 rows), got {}",
        stats.output_row_count
    );
    assert!(
        matches!(&chosen.op, Operator::LogicalScan(s) if s.table.name == "with_stats"),
        "chosen member must be the with_stats scan, not first()"
    );

    // The cached logical_props (Site 1) must reflect the same argmax pick.
    derive_group_statistics_for(
        &mut memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let props = memo.groups[group].logical_props.as_ref().unwrap();
    assert_eq!(props.row_count_confidence, Confidence::Exact);
    assert!((props.row_count - 1_000.0).abs() < 1.0);
}

/// An all-equal group (every member same source confidence) must keep the
/// lowest index — `logical_exprs[0]` — exactly reproducing today's
/// `first()` pick (zero-regression baseline).
#[test]
fn pick_representative_all_equal_degenerates_to_first() {
    let (name, ts) = make_table_stats("eq_tbl", 1_000, &[("a", 50.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    // Two scans of the SAME registered table: both Exact → equal key. We
    // distinguish them by column ("a" vs "b") so we can tell which member
    // was picked.
    let mut memo = Memo::new();
    let group = memo.new_group(scan_mexpr("eq_tbl", "a"));
    memo.push_alternative(group, scan_mexpr("eq_tbl", "b"));

    let (chosen, _) = pick_group_representative(
        &memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .expect("non-empty group");
    // Lowest index wins the tie → the "a" scan (logical_exprs[0]).
    assert!(
        matches!(&chosen.op, Operator::LogicalScan(s)
                if s.columns.iter().any(|c| c.name == "a")),
        "all-equal group must keep logical_exprs[0] (the 'a' scan)"
    );
}

/// Member-consistency: after `derive_group_statistics_for`, the cached
/// `logical_props` (both row stats AND column stats) must come from the SAME
/// member the argmax chose — proving Site 1 calls `derive_for_expr` with the
/// chosen member rather than re-picking `first()` via `derive_for_group`.
#[test]
fn pick_representative_member_consistency_props_match_argmax_member() {
    // Distinguishing column stat: the Exact member carries a real NDV for
    // column "a"; the Fallback member carries only `unknown()` stats.
    let (name, ts) = make_table_stats("consistent_tbl", 1_000, &[("a", 50.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    // Index 0 = Fallback (first()); index 1 = Exact (argmax winner).
    let mut memo = Memo::new();
    let group = memo.new_group(scan_mexpr("unregistered_tbl", "a"));
    memo.push_alternative(group, scan_mexpr("consistent_tbl", "a"));

    derive_group_statistics_for(
        &mut memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let props = memo.groups[group].logical_props.as_ref().unwrap();

    // Row-level props come from the argmax (Exact) member.
    assert_eq!(props.row_count_confidence, Confidence::Exact);
    assert!((props.row_count - 1_000.0).abs() < 1.0);

    // Column-level props also come from the argmax member: the Exact scan's
    // column "a" has NDV=50 and Exact confidence. The first() member
    // (unregistered) would have produced only an `unknown()` column stat
    // (NDV not 50, Fallback confidence), so this distinguishes the source.
    let a = stat_by_name(&props.column_statistics, "a");
    assert!(
        (a.ndv_or_legacy_unknown_sentinel_for_test() - 50.0).abs() < 1e-9,
        "column stat NDV must come from the argmax member (50), got {}",
        a.ndv_or_legacy_unknown_sentinel_for_test()
    );
    assert_eq!(
        a.confidence,
        Confidence::Exact,
        "column stat confidence must come from the argmax (Exact) member, not first()"
    );
}

/// FFewerConj sub-tie-break: two tied inner-join members (same children,
/// same source confidence) differing only in the number of join-condition
/// conjuncts — the member with FEWER conjuncts wins.
#[test]
fn pick_representative_ffewerconj_prefers_fewer_join_conjuncts() {
    use crate::analysis::ExprKind;
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::operator::{LogicalJoinOp, ValuesOp};

    let table_stats: HashMap<String, TableStatistics> = HashMap::new();

    let mut memo = Memo::new();

    // Two base leaf children with pre-baked props (so child_statistics reads
    // them and both join members get the SAME derived stats / source
    // confidence).
    let mk_leaf = |memo: &mut Memo| -> GroupId {
        let id = memo.next_expr_id();
        let g = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        let mut props = LogicalProperties::new(vec![], 1_000.0);
        props.row_count_confidence = Confidence::Estimated;
        memo.groups[g].logical_props = Some(props);
        g
    };
    let left = mk_leaf(&mut memo);
    let right = mk_leaf(&mut memo);

    // Build two AND-tree predicates in the memo's scalar arena: one with a
    // single conjunct, one with two. The literals are arbitrary — only the
    // conjunct COUNT matters to FFewerConj.
    let lit = |v: i64| TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::Literal(LiteralValue::Int(v)),
    };
    let one_conjunct = intern_typed(
        &mut memo.scalars,
        &lit(1),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let two_conjuncts = {
        let and = TypedExpr {
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

            kind: ExprKind::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left: novarocks_sql_parser::ast::AstBox::new(lit(1)),
                right: novarocks_sql_parser::ast::AstBox::new(lit(2)),
            },
        };
        intern_typed(
            &mut memo.scalars,
            &and,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
    };

    // Member 0 (first): TWO conjuncts. Member 1: ONE conjunct. Both inner
    // joins over the same children → tied key; FFewerConj must pick the
    // one-conjunct member (index 1), beating first().
    let id0 = memo.next_expr_id();
    let group = memo.new_group(MExpr {
        id: id0,
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(two_conjuncts),
        }),
        children: vec![left, right],
    });
    let id1 = memo.next_expr_id();
    memo.push_alternative(
        group,
        MExpr {
            id: id1,
            op: Operator::LogicalJoin(LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: JoinKind::Inner,
                condition: Some(one_conjunct),
            }),
            children: vec![left, right],
        },
    );

    let (chosen, _) = pick_group_representative(
        &memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .expect("non-empty group");
    match &chosen.op {
        Operator::LogicalJoin(j) => {
            let sid = j.condition.expect("join has a condition");
            let mut conjuncts = Vec::new();
            let mut work = CompileCheckpoints::try_new(
                crate::optimizer::test_optimizer_control(),
                CompilePhase::Validate,
            )
            .unwrap();
            flatten_and_scalar(&memo.scalars, sid, &mut conjuncts, &mut work).unwrap();
            work.finish().unwrap();
            assert_eq!(
                conjuncts.len(),
                1,
                "FFewerConj must pick the fewer-conjunct member (index 1), not first()"
            );
        }
        other => panic!("expected a LogicalJoin, got {other:?}"),
    }
}

/// Documents both the hazard and the fix for the per-group argmax guard.
///
/// **Hazard**: when a strictly-higher-key member is appended to an already-
/// derived group, the bulk `derive_group_statistics` guard SKIPS the group
/// and never sees the new member → the cached `logical_props` stays stale.
///
/// **Fix (eager re-derive)**: calling `derive_group_statistics_for` directly
/// on the group at append time re-runs the argmax over ALL members, picks the
/// higher-key one, and keeps `logical_props` `Some` throughout — satisfying
/// the M1 invariant that `implement()` requires to read child-group column ids.
#[test]
fn eager_rederive_picks_late_higher_confidence_member() {
    // Only "registered_tbl" is in table_stats, so its scan derives Exact.
    // "unregistered_tbl" is absent, so its scan derives Fallback.
    let (name, ts) = make_table_stats("registered_tbl", 2_000, &[("a", 100.0)]);
    let mut table_stats = HashMap::new();
    table_stats.insert(name, ts);

    // ── Step 1: create a group whose ONLY member is Fallback. ──────────
    let mut memo = Memo::new();
    let group = memo.new_group(scan_mexpr("unregistered_tbl", "a"));

    // ── Step 2: derive via the bulk pass (first derivation). ──────────
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // The group now has cached props — single member is Fallback.
    let props = memo.groups[group]
        .logical_props
        .as_ref()
        .expect("bulk pass must have stamped logical_props");
    assert_eq!(
        props.row_count_confidence,
        Confidence::Fallback,
        "initial derivation: only Fallback member present, must cache Fallback"
    );

    // ── Step 3: append a strictly-higher-key member (Exact). ──────────
    // This simulates a future producer (e.g. MV-rewrite) adding a member
    // with a higher source_confidence AFTER the group was already derived.
    memo.push_alternative(group, scan_mexpr("registered_tbl", "a"));

    // ── Step 4: hazard — bulk pass SKIPS the group. ───────────────────
    // The guard sees `logical_props.is_some()` and does not re-run argmax.
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let props_after_bulk = memo.groups[group]
        .logical_props
        .as_ref()
        .expect("logical_props must remain Some (M1 invariant)");
    assert_eq!(
        props_after_bulk.row_count_confidence,
        Confidence::Fallback,
        "hazard: bulk pass guard skipped the group — stale Fallback is still cached \
             even though an Exact member was appended"
    );

    // ── Step 5: fix — eager re-derive via derive_group_statistics_for. ─
    // This is what a real producer MUST call at append time.
    derive_group_statistics_for(
        &mut memo,
        group,
        &query_stats_input_for_test(&table_stats),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let props_after_eager = memo.groups[group]
        .logical_props
        .as_ref()
        .expect("(a) logical_props must remain Some — eager re-derive MUST NOT go to None");
    assert_eq!(
        props_after_eager.row_count_confidence,
        Confidence::Exact,
        "(b) argmax must now select the Exact member appended in step 3"
    );
    assert!(
        (props_after_eager.row_count - 2_000.0).abs() < 1.0,
        "row_count must come from the registered_tbl scan (2000 rows), got {}",
        props_after_eager.row_count
    );
}

mod control;
mod expression_estimate;
mod join_estimate;
mod join_widening;
mod rewritten_join;
mod selectivity_constant;
mod sort_partition_limit;
mod values_constant;

mod grounded;

#[test]
fn selected_scan_only_costs_residual_selectivity_and_keeps_unreported_rows_unknown() {
    use novarocks_connector_types::{
        ConnectorValue, EstimateValue, NullFraction, SelectedColumnStatistics, SelectionEstimate,
        SelectionStatistics,
    };
    let mut input = OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty());
    let mut memo = Memo::new();
    let control = crate::optimizer::test_optimizer_control();
    let predicates = intern_exprs(
        &mut memo.scalars,
        &[
            eq_expr(col_ref("ds"), int_lit(2)),
            crate::common::binary_operator::test_operator(
                BinOp::Gt,
                col_ref("amount"),
                int_lit(10),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
        ],
        control,
    )
    .unwrap();
    let estimate = |rows: Option<f64>| {
        SelectionStatistics::Estimated(
            SelectionEstimate {
                rows: rows.map(|n| EstimateValue::new(n).unwrap()),
                columns: [(
                    "amount".into(),
                    SelectedColumnStatistics {
                        range: Some((ConnectorValue::Integer(1), ConnectorValue::Integer(20))),
                        null_fraction: Some(NullFraction::new(0.).unwrap()),
                        distinct: Some(EstimateValue::new(10.).unwrap()),
                        ..Default::default()
                    },
                )]
                .into(),
                ..Default::default()
            }
            .into(),
        )
    };
    let right = input
        .insert_selection(estimate(Some(100_000_000.)), vec![predicates[0]])
        .unwrap();
    let missing = input.insert_selection(estimate(None), vec![]).unwrap();
    let zero = input.insert_selection(estimate(Some(0.)), vec![]).unwrap();
    let fractional = input.insert_selection(estimate(Some(4.5)), vec![]).unwrap();
    let left = input
        .insert_selection(estimate(Some(10.)), vec![predicates[0]])
        .unwrap();
    let derive = |id, roots: &[ScalarId]| {
        let Operator::LogicalScan(mut scan) =
            bound_scan_opt_expr("orders", &["ds", "amount"], id).op
        else {
            unreachable!()
        };
        scan.predicates = roots.to_vec();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
        let result = derive_scan(&scan, &memo.scalars, &input, &mut work).unwrap();
        work.finish().unwrap();
        assert_eq!(scan.predicates, roots);
        result
    };
    let both = derive(left, &predicates);
    assert_eq!(both.reported_scan_rows, Some(10.));
    assert!(both.output_row_count > 0. && both.output_row_count < 10.);
    assert_eq!(
        both.output_row_count,
        derive(left, &predicates[1..]).output_row_count
    );
    assert_eq!(derive(left, &predicates[..1]).output_row_count, 10.);
    assert_eq!(
        derive(right, &predicates[..1]).output_row_count,
        100_000_000.
    );
    assert_eq!(derive(fractional, &[]).grounded_rows.value(), Some(4.5));
    assert_eq!(derive(zero, &[]).reported_scan_rows, Some(0.));
    let unknown = derive(missing, &[]);
    assert!(!unknown.rows_known());
    assert_eq!(unknown.reported_scan_rows, None);
    assert_eq!(
        unknown.column_statistics[&test_col_id("amount")]
            .grounded
            .bounds,
        Some((1., 20.))
    );
}
