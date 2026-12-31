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

//! Exercise the optimizer cost model on individual operators.

use super::*;
use crate::analysis::JoinKind;
use crate::column_id::ColumnId;
use crate::optimizer::operator::PhysicalHashJoinEqCondition as OptimizerPhysicalHashJoinEqCondition;
use crate::optimizer::operator::*;
use crate::optimizer::property::DistributionSpec;
use crate::optimizer::scalar::{ScalarArena, ScalarNode};
use crate::optimizer::statistics::{ColumnStatistic, Confidence, CostEstimate};

use crate::planner::optimizer_bridge::scalar::intern_typed;

use std::collections::HashMap;

fn stats(rows: f64, avg_size: f64) -> Statistics {
    let mut col = HashMap::new();
    col.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 100.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(avg_size),
            ..ColumnStatistic::for_test_with_ndv(rows, Confidence::Exact)
        },
    );
    Statistics {
        output_row_count: rows,
        row_layout: col.keys().copied().collect(),
        column_statistics: col,
        ..Default::default()
    }
}

fn stats_with_column_widths(rows: f64, widths: &[f64]) -> Statistics {
    let mut col = HashMap::new();
    for (idx, width) in widths.iter().enumerate() {
        col.insert(
            ColumnId::new_for_test(idx as u32 + 1),
            ColumnStatistic {
                min_value: 0.0,
                max_value: 100.0,
                nulls_fraction: 0.0,
                width: crate::optimizer::statistics::ColumnWidth::fixture(*width),
                ..ColumnStatistic::for_test_with_ndv(rows, Confidence::Exact)
            },
        );
    }
    Statistics {
        output_row_count: rows,
        row_layout: col.keys().copied().collect(),
        column_statistics: col,
        ..Default::default()
    }
}

fn output_column(id: u32, name: &str) -> crate::analysis::OutputColumn {
    crate::analysis::OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),

        is_internal: false,
    }
}

fn two_column_scan_op(required_columns: Option<Vec<&str>>) -> Operator {
    let columns = vec![output_column(1, "narrow"), output_column(2, "wide")];
    let required_columns = required_columns.map(|required| {
        required
            .into_iter()
            .map(|name| {
                columns
                    .iter()
                    .find(|column| column.name == name)
                    .expect("test scan column")
                    .column_id
            })
            .collect()
    });
    Operator::PhysicalScan(ScanOp {
        database: String::new(),
        table: crate::planner::table::TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns,
        predicates: vec![],
        required_columns,
        mv_rewritten_from: None,
    })
}

fn scan_op() -> Operator {
    Operator::PhysicalScan(ScanOp {
        database: String::new(),
        table: crate::planner::table::TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    })
}

fn assert_finite_non_negative_dimensions(estimate: &CostEstimate) {
    assert!(estimate.cpu_cost.is_finite() && estimate.cpu_cost >= 0.0);
    assert!(estimate.memory_cost.is_finite() && estimate.memory_cost >= 0.0);
    assert!(estimate.network_cost.is_finite() && estimate.network_cost >= 0.0);
}

#[test]
fn passthrough_project_has_no_materialization_memory_cost() {
    let mut scalars = ScalarArena::new();
    let exprs: Vec<_> = [1, 2, 3]
        .into_iter()
        .map(|id| {
            scalars.intern(
                ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
            )
        })
        .collect();
    let op = Operator::PhysicalProject(ProjectOp {
        items: exprs
            .iter()
            .enumerate()
            .map(|(idx, expr)| ScalarProjectItem {
                expr: *expr,
                output_column_id: ColumnId::new_for_test(idx as u32 + 101),
                output_name: format!("c{idx}"),
                expr_display: None,
            })
            .collect(),
        output_qualifier: None,
    });
    let own = stats_with_column_widths(1_680.0, &[1024.0, 1024.0, 1024.0]);
    let child = stats_with_column_widths(1_680.0, &[1024.0, 1024.0, 1024.0]);
    let child_stats = [&child];
    let alt_kind = PropertyAlternativeKind::Default;
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &own,
        child_stats: &child_stats,
        alt_kind: &alt_kind,
        scalars: Some(&scalars),
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);

    assert_eq!(estimate.memory_cost, 0.0);
    assert!(estimate.cpu_cost > 0.0);
}

fn test_eq_condition(
    arena: &mut ScalarArena,
    left_value: i64,
    right_value: i64,
) -> OptimizerPhysicalHashJoinEqCondition {
    let left = intern_typed(
        arena,
        &crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Int(
                left_value,
            )),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        },
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let right = intern_typed(
        arena,
        &crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Int(
                right_value,
            )),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        },
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    OptimizerPhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        left,
        right,
        null_safe: false,
    }
}

fn join_input<'a>(
    op: &'a Operator,
    own: &'a Statistics,
    child: &'a [&'a Statistics],
    alt: &'a PropertyAlternativeKind,
    o: &'a CostOptions,
) -> CostInput<'a> {
    CostInput {
        op,
        own_stats: own,
        child_stats: child,
        alt_kind: alt,
        scalars: None,
        stats_input: None,
        options: o,
    }
}

#[test]
fn finite_non_negative_cost_saturates_only_positive_overflow() {
    assert_eq!(finite_non_negative_cost(42.0), 42.0);
    assert_eq!(
        finite_non_negative_cost(MAX_FINITE_COST * 10.0),
        MAX_FINITE_COST
    );
    assert_eq!(finite_non_negative_cost(f64::INFINITY), MAX_FINITE_COST);
    assert_eq!(finite_non_negative_cost(0.0), 0.0);
    assert_eq!(finite_non_negative_cost(-1.0), 0.0);
    assert_eq!(finite_non_negative_cost(f64::NEG_INFINITY), 0.0);
    assert_eq!(finite_non_negative_cost(f64::NAN), 0.0);
}

#[test]
fn cost_row_count_saturates_positive_infinity_and_preserves_invalid_fallback() {
    assert_eq!(cost_row_count(&stats(42.0, 8.0)), 42.0);
    assert_eq!(cost_row_count(&stats(f64::MAX, 8.0)), MAX_FINITE_COST);
    assert_eq!(cost_row_count(&stats(f64::INFINITY, 8.0)), MAX_FINITE_COST);
    assert_eq!(cost_row_count(&stats(0.0, 8.0)), 1.0);
    assert_eq!(cost_row_count(&stats(-1.0, 8.0)), 1.0);
    assert_eq!(cost_row_count(&stats(f64::NEG_INFINITY, 8.0)), 1.0);
    assert_eq!(cost_row_count(&stats(f64::NAN, 8.0)), 1.0);
}

#[test]
fn cost_row_width_saturates_positive_infinity_and_preserves_invalid_fallback() {
    assert_eq!(cost_row_width(&stats(1.0, 42.0)), 42.0);
    assert_eq!(cost_row_width(&stats(1.0, f64::MAX)), MAX_FINITE_COST);
    assert_eq!(
        cost_row_width(&stats_with_column_widths(1.0, &[f64::MAX, f64::MAX])),
        MAX_FINITE_COST
    );
    assert_eq!(
        cost_row_width(&stats_with_column_widths(
            1.0,
            &[f64::INFINITY, f64::NEG_INFINITY],
        )),
        MAX_FINITE_COST
    );
    assert_eq!(
        cost_row_width(&stats_with_column_widths(1.0, &[f64::MAX, f64::NAN])),
        MAX_FINITE_COST
    );
    assert_eq!(cost_row_width(&stats(1.0, 0.0)), 8.0);
    assert_eq!(cost_row_width(&stats(1.0, -1.0)), 8.0);
    assert_eq!(cost_row_width(&stats(1.0, f64::NEG_INFINITY)), 8.0);
    assert_eq!(cost_row_width(&stats(1.0, f64::NAN)), 8.0);
}

#[test]
fn estimated_build_hash_table_bytes_inflates_narrow_more_than_wide() {
    let o = CostOptions::default();
    // Narrow: 8B/row, 10M rows => payload 80MB; ht = 80MB/0.75 + 16*10M.
    let narrow = stats(10_000_000.0, 8.0);
    let narrow_ht = estimated_build_hash_table_bytes(&narrow, &o);
    let narrow_payload = safe_compute_size(&narrow);
    let expected_narrow = narrow_payload / 0.75 + 16.0 * 10_000_000.0;
    assert!((narrow_ht - expected_narrow).abs() < 1.0);
    // Index overhead must roughly double the narrow build's footprint.
    assert!(narrow_ht > 2.0 * narrow_payload);

    // Wide: 200B/row, 1M rows => payload 200MB; index ~6% only.
    let wide = stats(1_000_000.0, 200.0);
    let wide_ht = estimated_build_hash_table_bytes(&wide, &o);
    let wide_payload = safe_compute_size(&wide);
    assert!(wide_ht < 1.5 * wide_payload);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn estimated_build_hash_table_bytes_sanitizes_options() {
    let build = stats(100.0, 8.0);
    let payload = safe_compute_size(&build);
    let rows = cost_row_count(&build);

    let mut nan_load_factor = CostOptions::default();
    nan_load_factor.hash_table_load_factor = f64::NAN;
    let nan_bytes = estimated_build_hash_table_bytes(&build, &nan_load_factor);
    let expected_default =
        payload / 0.75 + rows * nan_load_factor.hash_table_per_row_overhead_bytes;
    assert!(nan_bytes.is_finite());
    assert!(nan_bytes > 0.0);
    assert!((nan_bytes - expected_default).abs() < 1e-9);

    for bad_load_factor in [-1.0, 0.0] {
        let mut options = CostOptions::default();
        options.hash_table_load_factor = bad_load_factor;
        let actual = estimated_build_hash_table_bytes(&build, &options);
        let expected = payload / 0.5 + rows * options.hash_table_per_row_overhead_bytes;
        assert!((actual - expected).abs() < 1e-9);
    }

    let mut oversized_load_factor = CostOptions::default();
    oversized_load_factor.hash_table_load_factor = 1.5;
    let oversized_actual = estimated_build_hash_table_bytes(&build, &oversized_load_factor);
    let oversized_expected =
        payload / 1.0 + rows * oversized_load_factor.hash_table_per_row_overhead_bytes;
    assert!((oversized_actual - oversized_expected).abs() < 1e-9);

    let mut negative_overhead = CostOptions::default();
    negative_overhead.hash_table_per_row_overhead_bytes = -16.0;
    let negative_overhead_actual = estimated_build_hash_table_bytes(&build, &negative_overhead);
    let negative_overhead_expected = payload / negative_overhead.hash_table_load_factor;
    assert!((negative_overhead_actual - negative_overhead_expected).abs() < 1e-9);
}

#[test]
fn compute_cost_estimate_returns_dimensions_for_scan() {
    let s = stats(1000.0, 100.0);
    let op = scan_op();
    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &s,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_eq!(estimate.cpu_cost, s.compute_size());
    assert_eq!(estimate.memory_cost, 0.0);
    assert_eq!(estimate.network_cost, 0.0);
}

#[test]
fn scan_cost_charges_scan_predicates() {
    let s = stats(1000.0, 100.0);
    let mut arena = ScalarArena::new();
    let predicate = intern_typed(
        &mut arena,
        &crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Bool(true)),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
        },
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let mut op = scan_op();
    let Operator::PhysicalScan(scan) = &mut op else {
        panic!("expected scan");
    };
    scan.predicates.push(predicate);

    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let no_predicate_op = scan_op();
    let no_predicate_input = CostInput {
        op: &no_predicate_op,
        own_stats: &s,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&arena),
        stats_input: None,
        options: &options,
    };
    let predicate_input = CostInput {
        op: &op,
        own_stats: &s,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&arena),
        stats_input: None,
        options: &options,
    };

    let no_predicate_cost = compute_cost_estimate(&no_predicate_input).cpu_cost;
    let predicate_cost = compute_cost_estimate(&predicate_input).cpu_cost;

    assert!(
        predicate_cost > no_predicate_cost,
        "scan predicates must not be cost-free: predicate_cost={predicate_cost}, no_predicate_cost={no_predicate_cost}"
    );
}

#[test]
fn scan_cost_uses_bound_table_rows_before_pushdown_predicates() {
    let filtered_stats = stats(10.0, 8.0);
    let mut arena = ScalarArena::new();
    let predicate = intern_typed(
        &mut arena,
        &crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Bool(true)),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
        },
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let mut op = two_column_scan_op(Some(vec!["narrow"]));
    let Operator::PhysicalScan(scan) = &mut op else {
        panic!("expected scan");
    };
    scan.stats_ref = Some(crate::optimizer::stats_input::StatsRef::new(3));
    scan.predicates.push(predicate);

    let mut query_stats = crate::optimizer::stats_input::QueryStatsSnapshot::empty();
    query_stats.insert(
        crate::optimizer::stats_input::StatsRef::new(3),
        "db.t",
        crate::optimizer::stats_input::BaseTableStatistics {
            row_count: crate::optimizer::stats_input::StatValue::known(
                1000,
                Confidence::Exact,
                crate::optimizer::stats_input::StatsSource::TestFixture,
            ),
            columns: std::collections::HashMap::from([(
                "narrow".to_string(),
                crate::optimizer::stats_input::BaseColumnStatistics {
                    nulls_fraction: crate::optimizer::stats_input::StatValue::known(
                        0.0,
                        Confidence::Exact,
                        crate::optimizer::stats_input::StatsSource::TestFixture,
                    ),
                    average_row_size: crate::optimizer::stats_input::StatValue::known(
                        2.0,
                        Confidence::Exact,
                        crate::optimizer::stats_input::StatsSource::TestFixture,
                    ),
                    min_value: crate::optimizer::stats_input::StatValue::missing(
                        crate::optimizer::stats_input::StatsMissingReason::ColumnNotReported(
                            "narrow".to_string(),
                        ),
                    ),
                    max_value: crate::optimizer::stats_input::StatValue::missing(
                        crate::optimizer::stats_input::StatsMissingReason::ColumnNotReported(
                            "narrow".to_string(),
                        ),
                    ),
                    ndv: crate::optimizer::stats_input::StatValue::missing(
                        crate::optimizer::stats_input::StatsMissingReason::ColumnNotReported(
                            "narrow".to_string(),
                        ),
                    ),
                },
            )]),
            source: crate::optimizer::stats_input::StatsSource::TestFixture,
        },
    );
    let stats_input =
        crate::optimizer::stats_input::OptimizerStatsInput::from_query_stats(&query_stats);

    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &filtered_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&arena),
        stats_input: Some(&stats_input),
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);

    assert!(
        estimate.cpu_cost >= 2000.0,
        "scan payload must use pre-predicate table rows, not filtered output rows: {estimate:?}"
    );
}

#[test]
fn mv_scan_volume_cost_uses_frozen_physical_bytes_before_projection() {
    use crate::optimizer::stats_input::{OptimizerStatsInput, QueryStatsSnapshot, StatsRef};
    let mut op = two_column_scan_op(Some(vec!["narrow"]));
    let Operator::PhysicalScan(scan) = &mut op else {
        panic!("expected scan");
    };
    let reference = StatsRef::new(3);
    scan.stats_ref = Some(reference);
    let cost = |file_bytes| {
        let mut query_stats = QueryStatsSnapshot::empty();
        query_stats.set_file_bytes(reference, file_bytes);
        let input = OptimizerStatsInput::from_query_stats(&query_stats);
        let statistics = stats(10.0, 8.0);
        compute_cost_estimate(&CostInput {
            op: &op,
            own_stats: &statistics,
            child_stats: &[],
            alt_kind: &PropertyAlternativeKind::Default,
            scalars: None,
            stats_input: Some(&input),
            options: &CostOptions::default(),
        })
        .cpu_cost
    };
    assert!(cost(4_096) > cost(512));
    assert!(cost(0) < cost(512));
}

#[test]
fn filter_cost_uses_input_rows_not_output_rows() {
    let mut arena = ScalarArena::new();
    let predicate = intern_typed(
        &mut arena,
        &crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::Literal(crate::analysis::LiteralValue::Bool(true)),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
        },
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let input_stats = stats(1_000_000.0, 16.0);
    let output_stats = stats(10.0, 16.0);
    let op = Operator::PhysicalFilter(FilterOp { predicate });
    let child_stats = [&input_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &output_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&arena),
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert!(estimate.cpu_cost > output_stats.compute_size());
}

#[test]
fn topn_estimate_is_cheaper_than_full_sort_for_small_limit() {
    let input_stats = stats(10_000_000.0, 50.0);
    let output_stats = stats(100.0, 50.0);
    let sort = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let topn = Operator::PhysicalTopN(TopNOp {
        items: vec![],
        limit: Some(100),
        offset: None,
        phase: TopNPhase::Final,
        is_split: false,
        with_ties: false,
    });
    let options = CostOptions::default();
    let sort_child_stats = [&input_stats];
    let topn_child_stats = [&input_stats];
    let sort_input = CostInput {
        op: &sort,
        own_stats: &input_stats,
        child_stats: &sort_child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };
    let topn_input = CostInput {
        op: &topn,
        own_stats: &output_stats,
        child_stats: &topn_child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let topn_estimate = compute_cost_estimate(&topn_input);
    assert!(topn_estimate.memory_cost > 0.0);
    assert!(
        topn_estimate.total_with_options(&options)
            < compute_cost_estimate(&sort_input).total_with_options(&options)
    );
}

#[test]
fn cost_estimate_dimensions_are_finite_for_invalid_stats() {
    let invalid_stats = stats(f64::NAN, f64::INFINITY);
    let op = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let child_stats = [&invalid_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &invalid_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
}

#[test]
fn sort_cost_estimate_cpu_saturates_for_huge_input_rows() {
    let huge_stats = stats(f64::MAX, 8.0);
    let op = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let child_stats = [&huge_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &huge_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn sort_cost_estimate_cpu_saturates_for_infinite_input_rows() {
    let infinite_stats = stats(f64::INFINITY, 8.0);
    let op = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let child_stats = [&infinite_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &infinite_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn scan_cost_estimate_dimensions_are_finite_for_overflow_size() {
    let overflow_stats = stats(f64::MAX, f64::MAX);
    let op = scan_op();
    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &overflow_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn scan_cost_estimate_saturates_for_overflowed_row_width() {
    let overflow_stats = stats_with_column_widths(10.0, &[f64::MAX, f64::MAX]);
    let op = scan_op();
    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &overflow_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn scan_cost_estimate_saturates_for_infinite_rows() {
    let infinite_stats = stats(f64::INFINITY, 8.0);
    let op = scan_op();
    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &infinite_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn topn_cost_estimate_cpu_saturates_for_infinite_input_rows() {
    let infinite_input_stats = stats(f64::INFINITY, 8.0);
    let output_stats = stats(100.0, 8.0);
    let op = Operator::PhysicalTopN(TopNOp {
        items: vec![],
        limit: None,
        offset: None,
        phase: TopNPhase::Final,
        is_split: false,
        with_ties: false,
    });
    let child_stats = [&infinite_input_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &output_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn fallback_cost_estimate_dimensions_are_finite_for_invalid_child_stats() {
    let invalid_child_stats = stats(f64::NAN, f64::INFINITY);
    let own_stats = stats(10.0, 8.0);
    let op = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let child_stats = [&invalid_child_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &own_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
}

#[test]
fn fallback_cost_estimate_saturates_nan_legacy_cost_with_positive_overflow_signal() {
    let mixed_child_stats = stats_with_column_widths(10.0, &[f64::INFINITY, f64::NEG_INFINITY]);
    let own_stats = stats(10.0, 8.0);
    let op = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let child_stats = [&mixed_child_stats];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &own_stats,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    assert_finite_non_negative_dimensions(&estimate);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn fallback_cost_from_input_preserves_legacy_total() {
    let s = stats(1000.0, 100.0);
    let op = Operator::PhysicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    });
    let child_stats: [&Statistics; 0] = [];
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &s,
        child_stats: &child_stats,
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate_total = compute_cost_estimate(&input).total_with_options(input.options);
    let legacy_total = compute_cost(&op, &s, &[]);
    assert!((estimate_total - legacy_total).abs() < f64::EPSILON);
}

#[test]
fn broadcast_memory_uses_hash_table_times_backends() {
    let probe = stats(1_000_000.0, 64.0);
    let build = stats(10_000.0, 32.0);
    let own = stats(100_000.0, 96.0);
    let op = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Unknown,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![],
            residual: None,
        },
    });
    let options = CostOptions::default();
    let child_stats = [&probe, &build];
    let input = join_input(
        &op,
        &own,
        &child_stats,
        &PropertyAlternativeKind::BroadcastJoin,
        &options,
    );

    let estimate = compute_cost_estimate(&input);
    let hash_table_bytes = estimated_build_hash_table_bytes(&build, &options);
    let backends = normalized_effective_backend_count(options.profile.effective_backend_count);
    assert!((estimate.memory_cost - hash_table_bytes * backends).abs() < f64::EPSILON);
    assert_eq!(estimate.network_cost, 0.);
}

#[test]
fn colocate_memory_uses_build_hash_table_bytes() {
    let probe = stats(1_000_000.0, 64.0);
    let build = stats(10_000.0, 4.0);
    let own = stats(100_000.0, 68.0);
    let op = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Colocate,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![],
            residual: None,
        },
    });
    let options = CostOptions::default();
    let child_stats = [&probe, &build];
    let input = join_input(
        &op,
        &own,
        &child_stats,
        &PropertyAlternativeKind::Default,
        &options,
    );

    let estimate = compute_cost_estimate(&input);
    let hash_table_bytes = estimated_build_hash_table_bytes(&build, &options);

    assert_eq!(estimate.memory_cost, hash_table_bytes);
    assert_eq!(estimate.network_cost, 0.0);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn single_node_broadcast_and_shuffle_network_are_zero() {
    let mut options = CostOptions::default();
    let mut profile = ClusterResourceProfile::default();
    profile.effective_backend_count = 1.0;
    options.apply_profile(profile);

    let probe = stats(1_000_000.0, 64.0);
    let build = stats(10_000.0, 32.0);
    let own = stats(100_000.0, 96.0);
    let op = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Unknown,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![],
            residual: None,
        },
    });
    let child_stats = [&probe, &build];

    let broadcast = compute_cost_estimate(&join_input(
        &op,
        &own,
        &child_stats,
        &PropertyAlternativeKind::BroadcastJoin,
        &options,
    ));
    let shuffle = compute_cost_estimate(&join_input(
        &op,
        &own,
        &child_stats,
        &PropertyAlternativeKind::ShuffleJoin,
        &options,
    ));

    assert_eq!(broadcast.network_cost, 0.0);
    assert_eq!(shuffle.network_cost, 0.0);
    assert!(
        (broadcast.total_with_options(&options) - shuffle.total_with_options(&options)).abs() < 1.0
    );
}

#[test]
fn hash_join_cpu_increases_with_key_count() {
    let probe = stats(10_000.0, 16.0);
    let build = stats(5_000.0, 16.0);
    let own = stats(1_000.0, 32.0);
    let mut scalars = ScalarArena::new();
    let first_key = test_eq_condition(&mut scalars, 1, 11);
    let second_key = test_eq_condition(&mut scalars, 2, 12);
    let third_key = test_eq_condition(&mut scalars, 3, 13);
    let single_key = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Colocate,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![first_key.clone()],
            residual: None,
        },
    });
    let multi_key = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Colocate,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![first_key, second_key, third_key],
            residual: None,
        },
    });
    let options = CostOptions::default();

    let single_input = CostInput {
        op: &single_key,
        own_stats: &own,
        child_stats: &[&probe, &build],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&scalars),
        stats_input: None,
        options: &options,
    };
    let multi_input = CostInput {
        op: &multi_key,
        own_stats: &own,
        child_stats: &[&probe, &build],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&scalars),
        stats_input: None,
        options: &options,
    };

    assert!(
        compute_cost_estimate(&multi_input).cpu_cost
            > compute_cost_estimate(&single_input).cpu_cost
    );
}

#[test]
fn hash_join_cpu_includes_output_size() {
    let probe = stats(10_000.0, 16.0);
    let build = stats(5_000.0, 16.0);
    let low_output = stats(10.0, 8.0);
    let high_output = stats(100_000.0, 128.0);
    let mut scalars = ScalarArena::new();
    let op = Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
        distribution: JoinDistribution::Colocate,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            keys: vec![test_eq_condition(&mut scalars, 1, 11)],
            residual: None,
        },
    });
    let options = CostOptions::default();

    let low_input = CostInput {
        op: &op,
        own_stats: &low_output,
        child_stats: &[&probe, &build],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&scalars),
        stats_input: None,
        options: &options,
    };
    let high_input = CostInput {
        op: &op,
        own_stats: &high_output,
        child_stats: &[&probe, &build],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: Some(&scalars),
        stats_input: None,
        options: &options,
    };

    assert!(
        compute_cost_estimate(&high_input).cpu_cost > compute_cost_estimate(&low_input).cpu_cost
    );
}

#[test]
fn nested_loop_join_memory_uses_build_side_size() {
    let left = stats(10_000.0, 8.0);
    let build = stats(50_000.0, 256.0);
    let own = stats(1.0, 8.0);
    let op = Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
        member: None,
        join_type: JoinKind::Inner,
        condition: None,
    });
    let options = CostOptions::default();
    let input = CostInput {
        op: &op,
        own_stats: &own,
        child_stats: &[&left, &build],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &options,
    };

    let estimate = compute_cost_estimate(&input);
    let expected_memory = build.compute_size();
    assert!((estimate.memory_cost - expected_memory).abs() <= f64::EPSILON);
    assert!(estimate.memory_cost > own.compute_size() * 0.05);
}

#[test]
fn cost_options_weights_drive_total_cost() {
    let options = CostOptions {
        cpu_weight: 1.0,
        memory_weight: 10.0,
        network_weight: 100.0,
        ..Default::default()
    };
    let estimate = CostEstimate {
        cpu_cost: 1.0,
        memory_cost: 2.0,
        network_cost: 3.0,
        ..Default::default()
    };

    assert_eq!(estimate.total_with_options(&options), 321.0);
}

#[test]
fn cost_options_clamp_invalid_weights() {
    let options = CostOptions {
        cpu_weight: 0.0,
        memory_weight: -1.0,
        network_weight: f64::NAN,
        ..Default::default()
    };
    let estimate = CostEstimate {
        cpu_cost: 1.0,
        memory_cost: 2.0,
        network_cost: 3.0,
        ..Default::default()
    };

    let total = estimate.total_with_options(&options);
    assert!(total.is_finite());
    assert_eq!(total, 0.0);
}

#[test]
fn weighted_total_is_linear_over_sanitized_cost_addition() {
    let options = CostOptions::default();
    let a = CostEstimate {
        cpu_cost: 10.0,
        memory_cost: f64::NAN,
        network_cost: 4.0,
        ..Default::default()
    };
    let b = CostEstimate {
        cpu_cost: 3.0,
        memory_cost: 7.0,
        network_cost: -1.0,
        ..Default::default()
    };

    let sum_total = a.add_sanitized(&b).total_with_options(&options);
    let separate_total = a.total_with_options(&options) + b.total_with_options(&options);

    assert!((sum_total - separate_total).abs() <= f64::EPSILON);
}

#[test]
fn scan_cost_equals_data_size() {
    let s = stats(1000.0, 100.0);
    let op = Operator::PhysicalScan(ScanOp {
        database: String::new(),
        table: crate::planner::table::TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    });
    let cost = compute_cost(&op, &s, &[]);
    assert!((cost - 100_000.0).abs() < 1.0);
}

#[test]
fn scan_cost_uses_required_columns_when_pruned() {
    let s = stats_with_column_widths(1000.0, &[4.0, 128.0]);
    let op = two_column_scan_op(Some(vec!["narrow"]));

    let legacy_cost = compute_cost(&op, &s, &[]);
    let input = CostInput {
        op: &op,
        own_stats: &s,
        child_stats: &[],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &CostOptions::default(),
    };
    let estimate = compute_cost_estimate(&input);

    assert_eq!(legacy_cost, 4_000.0);
    assert_eq!(estimate.cpu_cost, 4_000.0);
}

#[test]
fn scan_cost_with_required_columns_saturates_infinite_rows() {
    let s = stats_with_column_widths(f64::INFINITY, &[4.0, 128.0]);
    let op = two_column_scan_op(Some(vec!["narrow"]));

    let legacy_cost = compute_cost(&op, &s, &[]);
    let input = CostInput {
        op: &op,
        own_stats: &s,
        child_stats: &[],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: None,
        options: &CostOptions::default(),
    };
    let estimate = compute_cost_estimate(&input);

    assert_eq!(legacy_cost, MAX_FINITE_COST);
    assert_eq!(estimate.cpu_cost, MAX_FINITE_COST);
}

#[test]
fn local_agg_cheaper_than_single() {
    let input = stats(100_000.0, 50.0);
    let own = stats(100.0, 50.0);

    let single = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let local = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Local,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });

    let cs = [&input];
    assert!(compute_cost(&single, &own, &cs) > compute_cost(&local, &own, &cs));
}

#[test]
fn split_agg_total_cost_can_win_or_lose_after_exchange_cost() {
    use crate::optimizer::property::DistributionSpec;

    let single = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let local = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Local,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let global = Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
        mode: AggMode::Global,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    });
    let gather = Operator::PhysicalDistribution(PhysicalDistributionOp {
        spec: DistributionSpec::Gather,
    });

    let large_input = stats(1_000_000.0, 100.0);
    let reduced_rows = stats(100.0, 16.0);
    let final_rows = stats(100.0, 16.0);
    let single_large_cost = compute_cost(&single, &final_rows, &[&large_input]);
    let split_large_cost = compute_cost(&local, &reduced_rows, &[&large_input])
        + compute_cost(&gather, &reduced_rows, &[])
        + compute_cost(&global, &final_rows, &[&reduced_rows]);
    assert!(split_large_cost < single_large_cost);

    let small_input = stats(10.0, 8.0);
    let unreduced_rows = stats(10.0, 8.0);
    let single_small_cost = compute_cost(&single, &unreduced_rows, &[&small_input]);
    let split_small_cost = compute_cost(&local, &unreduced_rows, &[&small_input])
        + compute_cost(&gather, &unreduced_rows, &[])
        + compute_cost(&global, &unreduced_rows, &[&unreduced_rows]);
    assert!(single_small_cost < split_small_cost);
}

#[test]
fn sort_cost_nlogn() {
    let s = stats(1024.0, 10.0);
    let op = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let cost = compute_cost(&op, &s, &[]);
    // 1024 * log2(1024) = 1024 * 10 = 10240
    assert!((cost - 10_240.0).abs() < 1.0);
}

#[test]
fn logical_ops_have_zero_cost() {
    let s = stats(1000.0, 100.0);
    let op = Operator::LogicalScan(ScanOp {
        database: String::new(),
        table: crate::planner::table::TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    });
    assert!((compute_cost(&op, &s, &[]) - 0.0).abs() < f64::EPSILON);
}

#[test]
fn limit_is_nearly_free() {
    let s = stats(1_000_000.0, 100.0);
    let op = Operator::PhysicalLimit(LimitOp {
        requires_order: false,
        limit: Some(10),
        offset: None,
        with_ties: false,
    });
    assert!(compute_cost(&op, &s, &[]) < 1.0);
}

#[test]
fn distribution_has_network_multiplier() {
    let s = stats(1000.0, 100.0);
    let op = Operator::PhysicalDistribution(PhysicalDistributionOp {
        spec: crate::optimizer::property::DistributionSpec::Any,
    });
    let cost = compute_cost(&op, &s, &[]);
    let expected = DISTRIBUTION_STARTUP_COST * 0.5 + 160_000.0;
    assert!((cost - expected).abs() < 1.0);
}

#[test]
fn top_n_cheaper_than_sort_for_small_limit() {
    // Input of 10M rows; TopN's own_stats is the limited output (k=100 rows),
    // while its child's output (the scan) has 10M rows.
    let input = stats(10_000_000.0, 50.0);
    let own = stats(100.0, 50.0);
    let sort = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let top_n = Operator::PhysicalTopN(TopNOp {
        items: vec![],
        limit: Some(100),
        offset: None,
        phase: TopNPhase::Final,
        is_split: false,
        with_ties: false,
    });
    let cost_sort = compute_cost(&sort, &input, &[]);
    let cost_top_n = compute_cost(&top_n, &own, &[&input]);
    // Expected ratio ~ log2(100)/log2(10M) ≈ 0.286.
    assert!(
        cost_top_n < cost_sort * 0.5,
        "expected TOP-N strictly cheaper than Sort; got top_n={} sort={}",
        cost_top_n,
        cost_sort
    );
}

#[test]
fn top_n_falls_back_to_sort_cost_when_limit_exceeds_rows() {
    // When limit >> input rows, TopN's k clamps to input rows, and cost
    // equals Sort's cost (both are n * log2(n)).
    let input = stats(100.0, 10.0);
    let own = stats(100.0, 10.0); // unlimited output (limit exceeds input)
    let sort = Operator::PhysicalSort(SortOp {
        items: vec![],
        analytic_partition_exprs: Vec::new(),
        partition_limit: None,
        topn_type: None,
    });
    let top_n = Operator::PhysicalTopN(TopNOp {
        items: vec![],
        limit: Some(10_000),
        offset: None,
        phase: TopNPhase::Final,
        is_split: false,
        with_ties: false,
    });
    let cost_sort = compute_cost(&sort, &input, &[]);
    let cost_top_n = compute_cost(&top_n, &own, &[&input]);
    assert!((cost_top_n - cost_sort).abs() < 1.0);
}

#[test]
fn top_n_with_offset_and_limit_sums_both() {
    // limit=50 + offset=50 => k=100. Same cost as limit=100, offset=None.
    let input = stats(10_000.0, 10.0);
    let own = stats(100.0, 10.0);
    let top_n = Operator::PhysicalTopN(TopNOp {
        items: vec![],
        limit: Some(50),
        offset: Some(50),
        phase: TopNPhase::Final,
        is_split: false,
        with_ties: false,
    });
    let cost = compute_cost(&top_n, &own, &[&input]);
    // input_rows=10_000, k=100, cost = 10_000 * log2(100) ≈ 66_438.56
    let expected = 10_000.0 * (100f64).log2();
    assert!(
        (cost - expected).abs() < 1.0,
        "got {}, expected {}",
        cost,
        expected
    );
}

#[test]
fn cluster_resource_profile_defaults_match_ci_baseline() {
    let opts = CostOptions::default();
    assert_eq!(opts.profile.effective_backend_count, 3.0);
    assert_eq!(opts.backend_factor, 3.0);
    assert_eq!(
        opts.profile.query_mem_limit_bytes,
        2.0 * 1024.0 * 1024.0 * 1024.0
    );
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn apply_profile_syncs_backend_factor_projection() {
    let mut opts = CostOptions::default();
    let mut profile = ClusterResourceProfile::default();
    profile.effective_backend_count = 16.0;
    opts.apply_profile(profile);
    assert_eq!(opts.profile.effective_backend_count, 16.0);
    assert_eq!(opts.backend_factor, 16.0);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn apply_profile_clamps_backend_factor_to_one() {
    for backend_count in [0.0, 0.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -2.0] {
        let mut opts = CostOptions::default();
        let mut profile = ClusterResourceProfile::default();
        profile.effective_backend_count = backend_count;

        opts.apply_profile(profile);

        assert_eq!(opts.profile.effective_backend_count, 1.0);
        assert_eq!(opts.backend_factor, 1.0);
    }
}

fn hash_cost_op(residual: bool) -> Operator {
    let key = test_eq_condition(&mut ScalarArena::new(), 1, 2);
    Operator::PhysicalHashJoin(PhysicalHashJoinOp {
        join_type: JoinKind::Inner,
        build_side: HashJoinBuildSide::Right,
        distribution: JoinDistribution::Unknown,
        condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
            residual: residual.then_some(key.left),
            keys: vec![key],
        },
    })
}

#[test]
fn hash_join_costs_copies_and_only_exchanges_charge_transport() {
    use PropertyAlternativeKind::{BroadcastJoin, ShuffleJoin};
    let probe = stats(1_000_000., 9.);
    let build = stats(100_000., 9.);
    let own = stats(1_000_000., 18.);
    let hash = DistributionSpec::shuffle_join([ColumnId::new_for_test(1)]);
    for (n, expected) in [(1., 24_978_608.), (3., 38_978_608.), (16., 129_978_608.)] {
        let mut options = CostOptions::default();
        options.apply_profile(ClusterResourceProfile {
            effective_backend_count: n,
            ..Default::default()
        });
        let join = |kind, residual| {
            compute_cost_estimate(&join_input(
                &hash_cost_op(residual),
                &own,
                &[&probe, &build],
                &kind,
                &options,
            ))
        };
        let exchange = |target, stats| estimate_distribution_cost_estimate(target, stats, &options);
        let bc = join(BroadcastJoin, false);
        let sh = join(ShuffleJoin, false);
        for (kind, cost, copies) in [(BroadcastJoin, &bc, n), (ShuffleJoin, &sh, 1.)] {
            assert_eq!(cost.cpu_cost, 19_000_000. + copies * 100_000.);
            assert_eq!(cost.memory_cost, copies * 2_800_000.);
            assert_eq!(cost.network_cost, 0.);
            assert_eq!(join(kind, true).cpu_cost - cost.cpu_cost, 19_100_000.);
        }
        let replicated = exchange(&DistributionSpec::Broadcast, &build);
        let partitioned = exchange(&hash, &build).add_sanitized(&exchange(&hash, &probe));
        assert_eq!(
            exchange(&DistributionSpec::Gather, &build).network_cost,
            900_000.
        );
        assert_eq!(
            (
                replicated.cpu_cost,
                replicated.memory_cost,
                replicated.network_cost
            ),
            (16_777_216., 45_000., 900_000. * n)
        );
        assert_eq!(
            (
                partitioned.cpu_cost,
                partitioned.memory_cost,
                partitioned.network_cost
            ),
            (33_554_432., 495_000., 9_900_000.)
        );
        assert_eq!(
            bc.add_sanitized(&replicated).total_with_options(&options),
            expected
        );
        assert_eq!(
            sh.add_sanitized(&partitioned).total_with_options(&options),
            47_767_216.
        );
    }
}

#[test]
fn hash_table_memory_follows_the_build_side_and_its_copies() {
    use PropertyAlternativeKind::{BroadcastJoin, ShuffleJoin};
    // Eight payload bytes per row at a load factor of 0.75, and 16 of overhead.
    let table = |rows: f64| rows * (8. / 0.75 + 16.);
    let (large, small) = (stats(10_000_000., 8.), stats(1_000_000., 8.));
    let own = stats(1_000_000., 8.);
    let mut options = CostOptions::default();
    options.apply_profile(ClusterResourceProfile {
        effective_backend_count: 3.,
        ..Default::default()
    });
    for (side, build_rows) in [
        (HashJoinBuildSide::Left, 10_000_000.),
        (HashJoinBuildSide::Right, 1_000_000.),
    ] {
        let mut op = hash_cost_op(false);
        let Operator::PhysicalHashJoin(join) = &mut op else {
            unreachable!()
        };
        join.join_type = JoinKind::LeftSemi;
        join.build_side = side;
        for (kind, copies) in [(ShuffleJoin, 1.), (BroadcastJoin, 3.)] {
            let cost =
                compute_cost_estimate(&join_input(&op, &own, &[&large, &small], &kind, &options));
            let expected = copies * table(build_rows);
            assert!(
                (cost.memory_cost - expected).abs() < 1.,
                "{side:?} {kind:?}: {} against {expected}",
                cost.memory_cost
            );
            // Every row is hashed once, and each further copy hashes the build again.
            assert_eq!(
                cost.cpu_cost,
                11_000_000. + (copies - 1.) * build_rows + 8_000_000.
            );
        }
    }
}

#[test]
fn q9_shape_broadcast_total_below_shuffle_total() {
    let mut options = CostOptions {
        memory_weight: 0.15,
        ..Default::default()
    };
    options.apply_profile(ClusterResourceProfile {
        effective_backend_count: 10.,
        ..Default::default()
    });
    let probe = stats(15_837_500., 80.);
    let build = stats(3_000_000., 32.);
    let own = stats(4_000_000., 80.);
    let join = |kind| {
        compute_cost_estimate(&join_input(
            &hash_cost_op(false),
            &own,
            &[&probe, &build],
            &kind,
            &options,
        ))
    };
    let exchange = |target, stats| estimate_distribution_cost_estimate(target, stats, &options);
    let hash = DistributionSpec::shuffle_join([ColumnId::new_for_test(1)]);
    let bc = join(PropertyAlternativeKind::BroadcastJoin)
        .add_sanitized(&exchange(&DistributionSpec::Broadcast, &build));
    let sh = join(PropertyAlternativeKind::ShuffleJoin)
        .add_sanitized(&exchange(&hash, &probe))
        .add_sanitized(&exchange(&hash, &build));
    assert!(bc.total_with_options(&options) < sh.total_with_options(&options));
}

#[test]
fn build_sizes_keep_filter_cost_separate_from_grounded_rows() {
    use crate::optimizer::statistics::GroundedRows;
    for (rows, grounded, cost_bytes, expected) in [
        (10_800_000., 12_000_000., 97_200_000., 108_000_000.),
        (2e9, 2e9, 18e9, 18e9),
        (20_000., 20_000., 180_000., 180_000.),
        (16e6 * 5. / 6., 16e6 * 5. / 6., 120e6, 120e6),
    ] {
        let mut build = stats_with_column_widths(rows, &[9.]);
        build.grounded_rows = GroundedRows::known(grounded);
        assert!((safe_compute_size(&build) - cost_bytes).abs() < 1e-6);
        assert!((grounded_bytes(&build).unwrap() - expected).abs() < 1e-6);
    }
}

/// Every dedicated formula, plus operators that share the generic one.
fn costed_operators() -> Vec<(&'static str, Operator, usize, bool)> {
    let predicate = ScalarArena::new().intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(1)),
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Boolean, false),
    );
    let mut filtered_scan = scan_op();
    let Operator::PhysicalScan(scan) = &mut filtered_scan else {
        unreachable!()
    };
    scan.predicates = vec![predicate];
    let aggregate = |mode| {
        Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode,
            group_by: vec![],
            aggregates: vec![],
            output_layout: AggregateOutputLayout::new(vec![], vec![]),
            output_columns: vec![],
            state_inputs: vec![],
        })
    };
    let distribution = |spec| Operator::PhysicalDistribution(PhysicalDistributionOp { spec });
    let limit = LimitOp {
        requires_order: false,
        limit: Some(5),
        offset: None,
        with_ties: false,
    };
    let topn = |limit| {
        Operator::PhysicalTopN(TopNOp {
            items: vec![],
            limit,
            offset: None,
            phase: TopNPhase::Final,
            is_split: false,
            with_ties: false,
        })
    };
    let dedicated = [
        ("scan", scan_op(), 0),
        ("filtered scan", filtered_scan, 0),
        (
            "filter",
            Operator::PhysicalFilter(FilterOp { predicate }),
            1,
        ),
        (
            "project",
            Operator::PhysicalProject(ProjectOp {
                items: vec![],
                output_qualifier: None,
            }),
            1,
        ),
        (
            "sort",
            Operator::PhysicalSort(SortOp {
                items: vec![],
                analytic_partition_exprs: vec![],
                partition_limit: None,
                topn_type: None,
            }),
            1,
        ),
        ("topn", topn(Some(5)), 1),
        ("unlimited topn", topn(None), 1),
        ("limit", Operator::PhysicalLimit(limit), 1),
        ("hash join", hash_cost_op(false), 2),
        ("hash join with residual", hash_cost_op(true), 2),
        (
            "nested loop join",
            Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                member: None,
                join_type: JoinKind::Inner,
                condition: None,
            }),
            2,
        ),
        ("single aggregate", aggregate(AggMode::Single), 1),
        ("local aggregate", aggregate(AggMode::Local), 1),
        ("global aggregate", aggregate(AggMode::Global), 1),
        ("gather", distribution(DistributionSpec::Gather), 1),
        ("broadcast", distribution(DistributionSpec::Broadcast), 1),
    ];
    let generic = [
        (
            "values",
            Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            0,
        ),
        (
            "window",
            Operator::PhysicalWindow(WindowOp {
                planning: Default::default(),
                owns_sort: false,
                window_exprs: vec![],
                output_columns: vec![],
            }),
            1,
        ),
        (
            "union",
            Operator::PhysicalUnion(UnionOp {
                all: true,
                output_columns: vec![],
                child_output_columns: vec![],
            }),
            2,
        ),
        (
            "cte anchor",
            Operator::PhysicalCTEAnchor(CTEAnchorOp { cte_id: 1 }),
            2,
        ),
    ];
    dedicated
        .into_iter()
        .map(|(name, op, inputs)| (name, op, inputs, true))
        .chain(
            generic
                .into_iter()
                .map(|(name, op, inputs)| (name, op, inputs, false)),
        )
        .collect()
}

/// A formula that starts to read another row count, without declaring it,
/// would print a placeholder as if it were an estimate.
#[test]
fn a_cost_is_unknown_exactly_when_a_row_count_it_reads_has_no_base() {
    let options = CostOptions::default();
    let dimensions = |cost: &CostEstimate| {
        [
            (cost.cpu_cost, cost.known.cpu),
            (cost.memory_cost, cost.known.memory),
            (cost.network_cost, cost.known.network),
        ]
    };
    for (name, op, inputs, exact) in costed_operators() {
        for alternative in [
            PropertyAlternativeKind::ShuffleJoin,
            PropertyAlternativeKind::BroadcastJoin,
        ] {
            let evaluate = |statistics: &[Statistics]| {
                let inputs = statistics[1..].iter().collect::<Vec<_>>();
                dimensions(&compute_cost_estimate(&join_input(
                    &op,
                    &statistics[0],
                    &inputs,
                    &alternative,
                    &options,
                )))
            };
            // The operator's own output first, then its inputs.
            let base = [1_000.0, 2_000.0, 3_000.0][..=inputs]
                .iter()
                .map(|rows| stats(*rows, 9.0))
                .collect::<Vec<_>>();
            let expected = evaluate(&base);
            assert!(expected.iter().all(|(_, known)| *known), "{name}");
            for changed in 0..base.len() {
                let mut grown = base.clone();
                grown[changed] = stats(base[changed].output_row_count * 7.0, 9.0);
                let grown = evaluate(&grown);
                let mut missing = base.clone();
                missing[changed].grounded_rows =
                    crate::optimizer::statistics::GroundedRows::MissingBase;
                let missing = evaluate(&missing);
                for (dimension, (before, _)) in expected.iter().enumerate() {
                    let read = grown[dimension].0 != *before;
                    assert_eq!(missing[dimension].0, *before, "{name} keeps its numbers");
                    assert!(
                        !(read && missing[dimension].1),
                        "{name}: dimension {dimension} reads row count {changed}"
                    );
                    assert!(
                        !exact || read || missing[dimension].1,
                        "{name}: dimension {dimension} does not read row count {changed}"
                    );
                }
            }
        }
    }
}

#[test]
fn frozen_file_bytes_ground_a_scan_without_a_row_count() {
    use crate::optimizer::stats_input::{OptimizerStatsInput, QueryStatsSnapshot, StatsRef};
    let mut op = two_column_scan_op(None);
    let Operator::PhysicalScan(scan) = &mut op else {
        unreachable!()
    };
    scan.stats_ref = Some(StatsRef::new(3));
    let mut query_stats = QueryStatsSnapshot::empty();
    query_stats.set_file_bytes(StatsRef::new(3), 4_096);
    let input = OptimizerStatsInput::from_query_stats(&query_stats);
    let mut own = stats(10.0, 8.0);
    own.grounded_rows = crate::optimizer::statistics::GroundedRows::MissingBase;
    let estimate = compute_cost_estimate(&CostInput {
        op: &op,
        own_stats: &own,
        child_stats: &[],
        alt_kind: &PropertyAlternativeKind::Default,
        scalars: None,
        stats_input: Some(&input),
        options: &CostOptions::default(),
    });
    assert_eq!(estimate.cpu_cost, 4_096.0);
    assert!(estimate.known.cpu);
}

#[test]
fn paired_and_implicit_sender_price_the_same_executable_stages() {
    let base = stats(10000., 8.);
    let candidates = stats(21., 8.);
    let result = stats(5., 8.);
    let options = CostOptions::default();
    let estimate = |op: TopNOp, child: &Statistics, own: &Statistics| {
        distributed_topn_cost(
            &CostInput {
                op: &Operator::PhysicalTopN(op.clone()),
                own_stats: own,
                child_stats: &[child],
                alt_kind: &PropertyAlternativeKind::Default,
                scalars: None,
                stats_input: None,
                options: &options,
            },
            &op,
            Some(3.),
        )
    };
    let mut request = TopNOp {
        with_ties: false,
        items: vec![],
        limit: Some(5),
        offset: Some(2),
        phase: TopNPhase::Final,
        is_split: false,
    };
    let unsplit = estimate(request.clone(), &base, &result);
    let sender = estimate(
        TopNOp {
            with_ties: false,
            items: vec![],
            limit: Some(7),
            offset: Some(0),
            phase: TopNPhase::Partial,
            is_split: false,
        },
        &base,
        &candidates,
    );
    request.is_split = true;
    let merge = estimate(request, &candidates, &result);
    let explicit = sender.add_sanitized(&merge);
    assert_eq!(merge.cpu_cost, 3. + 7. * 3_f64.log2() + 5. * 0.001);
    assert_eq!(merge.memory_cost, 3. * 8. + 21. * 8. * 0.05);
    assert_eq!(sender.memory_cost, 21. * 8.);
    assert_eq!(unsplit.cpu_cost, explicit.cpu_cost);
    assert_eq!(unsplit.memory_cost, explicit.memory_cost);
    assert_eq!(unsplit.network_cost, 21. * 8.);
    assert_eq!(unsplit.network_cost, explicit.network_cost);
    assert_eq!(sender.network_cost, 0.);
}
