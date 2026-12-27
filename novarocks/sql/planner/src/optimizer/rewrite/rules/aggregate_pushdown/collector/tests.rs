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

//! Check which grouping keys and calls qualify for aggregate pushdown.

use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::analysis::{ExprKind, JoinKind, OutputColumn};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    AggStage, AggregateOutputLayout, FilterOp, LogicalAggregateOp, LogicalJoinOp, Operator,
    ProjectOp, ScalarAggregateSpec, ScalarProjectItem,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;

use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::DataType;

fn make_arena() -> ScalarArena {
    ScalarArena::new()
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

fn hidden_aggregate_layout(
    group_by_typed: &[crate::analysis::TypedExpr],
    agg_specs: &[ScalarAggregateSpec],
) -> AggregateOutputLayout {
    let group_key_columns = group_by_typed
        .iter()
        .enumerate()
        .map(|(idx, expr)| {
            let (column_id, name) = match &expr.kind {
                ExprKind::ColumnRef {
                    column_id, column, ..
                } => (*column_id, column.clone()),
                _ => (
                    ColumnId::new_for_test(8000 + idx as u32),
                    format!("group_{idx}"),
                ),
            };
            OutputColumn {
                column_id,
                name,
                value_type: expr.value_type.clone(),

                is_internal: false,
            }
        })
        .collect();
    let aggregate_columns = agg_specs
        .iter()
        .map(|spec| OutputColumn {
            column_id: spec.output_column_id,
            name: spec.name.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        })
        .collect();
    AggregateOutputLayout::new(group_key_columns, aggregate_columns)
}

/// Compute a stable non-zero test column ID from a (qualifier, name) pair.
/// Uses a FNV-like hash to avoid the ColumnId::UNSET sentinel (0).
fn test_col_id(qualifier: Option<&str>, name: &str) -> ColumnId {
    let mut hash: u32 = 2166136261;
    for b in qualifier
        .unwrap_or("")
        .bytes()
        .chain(std::iter::once(b'.'))
        .chain(name.bytes())
    {
        hash ^= b as u32;
        hash = hash.wrapping_mul(16777619);
    }
    // Ensure non-zero (UNSET is 0).
    let id = if hash == 0 { 1 } else { hash };
    ColumnId::new_for_test(id)
}

fn col_ref_typed(name: &str, ty: DataType) -> crate::analysis::TypedExpr {
    crate::analysis::TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(None, name),
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
    }
}

fn qualified_col_ref_typed(
    qualifier: &str,
    name: &str,
    ty: DataType,
) -> crate::analysis::TypedExpr {
    crate::analysis::TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(Some(qualifier), name),
            qualifier: Some(qualifier.into()),
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
    }
}

fn make_agg(
    group_by_typed: Vec<crate::analysis::TypedExpr>,
    agg_specs: Vec<ScalarAggregateSpec>,
    is_split: bool,
    arena: &mut ScalarArena,
) -> LogicalAggregateOp {
    let output_layout = hidden_aggregate_layout(&group_by_typed, &agg_specs);
    let group_by = group_by_typed
        .iter()
        .map(|e| {
            intern_typed(
                arena,
                e,
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap()
        })
        .collect();
    LogicalAggregateOp::staged(
        AggStage::Single,
        group_by,
        agg_specs.clone(),
        output_layout,
        vec![],
        vec![None; agg_specs.len()],
        is_split,
    )
}

fn sum_spec(col: &str, arena: &mut ScalarArena) -> ScalarAggregateSpec {
    let arg = col_ref_typed(col, DataType::Int64);
    ScalarAggregateSpec {
        output_column_id: test_col_id(None, &format!("sum({col})")),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![
                intern_typed(
                    arena,
                    &arg,
                    crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
                )
                .unwrap(),
            ],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    }
}

fn scan_opt(cols: &[(&str, DataType)]) -> OptExpr {
    scan_opt_with_alias(None, cols)
}

fn scan_opt_with_alias(alias: Option<&str>, cols: &[(&str, DataType)]) -> OptExpr {
    use crate::optimizer::operator::ScanOp;
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: alias.map(str::to_string),
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(n, ty)| OutputColumn {
                // Use the same stable ID that col_ref_typed would assign so
                // the collector can match group_by ColumnIds to scan columns.
                column_id: test_col_id(alias, n),
                name: (*n).into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(ty.clone(), false),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn join_opt(
    join_type: JoinKind,
    condition: Option<crate::analysis::TypedExpr>,
    left: OptExpr,
    right: OptExpr,
    arena: &mut ScalarArena,
) -> OptExpr {
    let cond_id = condition.as_ref().map(|c| {
        intern_typed(
            arena,
            c,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap()
    });
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type,
            condition: cond_id,
        }),
        vec![left, right],
    )
}

fn agg_opt(
    input: OptExpr,
    group_by_typed: Vec<crate::analysis::TypedExpr>,
    agg_specs: Vec<ScalarAggregateSpec>,
    arena: &mut ScalarArena,
) -> OptExpr {
    let output_layout = hidden_aggregate_layout(&group_by_typed, &agg_specs);
    let group_by = group_by_typed
        .iter()
        .map(|e| {
            intern_typed(
                arena,
                e,
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap()
        })
        .collect();
    let state_inputs = vec![None; agg_specs.len()];
    OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::staged(
            AggStage::Single,
            group_by,
            agg_specs,
            output_layout,
            vec![],
            state_inputs,
            false,
        )),
        vec![input],
    )
}

fn eq_typed(a: &str, b: &str) -> crate::analysis::TypedExpr {
    use crate::analysis::BinOp;
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        col_ref_typed(a, DataType::Int64),
        col_ref_typed(b, DataType::Int64),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn collect_test_push_plan(
    agg_plan: &OptExpr,
    arena: &ScalarArena,
) -> Option<super::super::context::PushPlan> {
    let Operator::LogicalAggregate(agg) = &agg_plan.op else {
        panic!("expected Aggregate test plan");
    };
    collect_push_plan(agg, agg_plan.unary_input(), arena)
}

#[test]
fn rejects_empty_groupby() {
    let mut arena = make_arena();
    let agg = make_agg(vec![], vec![sum_spec("v", &mut arena)], false, &mut arena);
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_distinct_aggregate() {
    let mut arena = make_arena();
    let mut spec = sum_spec("v", &mut arena);
    spec.distinct = true;
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_order_sensitive_aggregate() {
    let mut arena = make_arena();
    let mut spec = sum_spec("v", &mut arena);
    spec.source.rewrite_channels(|_, order_by| {
        order_by.push(crate::optimizer::scalar::SortKey {
            expr: intern_typed(
                &mut arena,
                &col_ref_typed("v", DataType::Int64),
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap(),
            asc: true,
            nulls_first: false,
            display: None,
        })
    });
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_count_star() {
    let mut arena = make_arena();
    let count_star = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9001),
        name: "count".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[], false),
        ),
    };
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![count_star],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_avg_function() {
    let mut arena = make_arena();
    let avg_arg = intern_typed(
        &mut arena,
        &col_ref_typed("v", DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let avg = ScalarAggregateSpec {
        output_column_id: test_col_id(None, "avg(v)"),
        name: "avg".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![avg_arg],
            vec![],
            crate::functions::test_resolved_aggregate("avg", &[DataType::Int64], false),
        ),
    };
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![avg],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_aggregate_expr_not_columnref() {
    let mut arena = make_arena();
    use crate::analysis::BinOp;
    let non_col = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col_ref_typed("a", DataType::Int64),
        col_ref_typed("b", DataType::Int64),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let arg_id = intern_typed(
        &mut arena,
        &non_col,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let spec = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9002),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![arg_id],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    };
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_nondeterministic_arg() {
    let mut arena = make_arena();
    let rand_expr = crate::analysis::TypedExpr {
        kind: ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "rand",
                &[],
                DataType::Float64,
                false,
                crate::functions::FunctionVolatility::Volatile,
            ),
            volatility: crate::functions::FunctionVolatility::Volatile,
            name: "rand".into(),
            args: (vec![]).into(),
            distinct: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
    };
    let arg_id = intern_typed(
        &mut arena,
        &rand_expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let spec = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9003),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![arg_id],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Float64], false),
        ),
    };
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        false,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn rejects_already_pushed_aggregate() {
    let mut arena = make_arena();
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![sum_spec("v", &mut arena)],
        true,
        &mut arena,
    );
    assert!(entry_safety_check(&agg, &arena).is_none());
}

#[test]
fn accepts_inner_join_candidate() {
    let mut arena = make_arena();
    let agg = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![sum_spec("v", &mut arena)],
        false,
        &mut arena,
    );
    let ctx = entry_safety_check(&agg, &arena).expect("should pass entry checks");
    assert_eq!(ctx.original_groupby.len(), 1);
    assert_eq!(ctx.original_aggregates.len(), 1);
    assert!(ctx.required_column_refs.contains(&(None, "k".to_string())));
    assert!(ctx.required_column_refs.contains(&(None, "v".to_string())));
}

#[test]
fn rejects_when_input_is_scan_directly() {
    let mut arena = make_arena();
    let scan = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        scan,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_when_input_is_filter_above_join() {
    let mut arena = make_arena();
    let scan_a = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let scan_b = scan_opt(&[("k", DataType::Int64)]);
    let join = join_opt(
        JoinKind::Inner,
        Some(col_ref_typed("k", DataType::Boolean)),
        scan_a,
        scan_b,
        &mut arena,
    );
    let filter_pred = intern_typed(
        &mut arena,
        &col_ref_typed("k", DataType::Boolean),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp {
            predicate: filter_pred,
        }),
        vec![join],
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        filter,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_when_input_is_project_above_join() {
    let mut arena = make_arena();
    let scan_a = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let scan_b = scan_opt(&[("k", DataType::Int64)]);
    let join = join_opt(
        JoinKind::Inner,
        Some(col_ref_typed("k", DataType::Boolean)),
        scan_a,
        scan_b,
        &mut arena,
    );
    let proj_expr = intern_typed(
        &mut arena,
        &col_ref_typed("k", DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                expr: proj_expr,
                output_name: "k".into(),
                output_column_id: ColumnId::UNSET,
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        vec![join],
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        project,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn pushes_sum_under_inner_join_to_left() {
    let mut arena = make_arena();
    let a = scan_opt(&[("lk", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("rk", DataType::Int64)]);
    let join = join_opt(
        JoinKind::Inner,
        Some(eq_typed("lk", "rk")),
        a,
        b,
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("lk", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    let plan = collect_test_push_plan(&agg, &arena).expect("should push to left");
    assert_eq!(plan.side, super::super::context::Side::Left);
    assert!(matches!(&plan.target_subtree.op, Operator::LogicalScan(_)));
}

#[test]
fn adds_side_bound_join_key_to_extra_partial_groupby() {
    let mut arena = make_arena();
    let cs = scan_opt_with_alias(
        Some("cs"),
        &[
            ("cs_call_center_sk", DataType::Int64),
            ("cs_sold_date_sk", DataType::Int64),
            ("cs_sales_price", DataType::Int64),
        ],
    );
    let d = scan_opt_with_alias(Some("d"), &[("d_date_sk", DataType::Int64)]);

    use crate::analysis::BinOp;
    let cond = crate::common::binary_operator::test_operator(
        BinOp::Eq,
        qualified_col_ref_typed("cs", "cs_sold_date_sk", DataType::Int64),
        qualified_col_ref_typed("d", "d_date_sk", DataType::Int64),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let join = join_opt(JoinKind::Inner, Some(cond), cs, d, &mut arena);
    let sum_arg = intern_typed(
        &mut arena,
        &qualified_col_ref_typed("cs", "cs_sales_price", DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let agg = agg_opt(
        join,
        vec![qualified_col_ref_typed(
            "cs",
            "cs_call_center_sk",
            DataType::Int64,
        )],
        vec![ScalarAggregateSpec {
            output_column_id: test_col_id(Some("cs"), "sum(cs_sales_price)"),
            name: "sum".into(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![sum_arg],
                vec![],
                crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
            ),
        }],
        &mut arena,
    );

    let plan = collect_test_push_plan(&agg, &arena).expect("should push to catalog_sales");
    assert_eq!(plan.side, super::super::context::Side::Left);
    assert!(plan.partial_groupby.iter().any(|id| {
        let expr = materialize(&arena, *id, crate::optimizer::test_optimizer_control()).unwrap();
        matches!(&expr.kind, ExprKind::ColumnRef { column, .. } if column == "cs_call_center_sk")
    }));
    assert!(plan.partial_extra_groupby.iter().any(|id| {
        let expr = materialize(&arena, *id, crate::optimizer::test_optimizer_control()).unwrap();
        matches!(&expr.kind, ExprKind::ColumnRef { column, column_id, .. }
                if column == "cs_sold_date_sk"
                    && *column_id == test_col_id(Some("cs"), "cs_sold_date_sk"))
    }));
}

#[test]
fn orients_reversed_join_key_to_target_side() {
    let mut arena = make_arena();
    let a = scan_opt(&[("lk", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("rk", DataType::Int64)]);
    let join = join_opt(
        JoinKind::Inner,
        Some(eq_typed("rk", "lk")),
        a,
        b,
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("lk", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    let plan = collect_test_push_plan(&agg, &arena).expect("should push to left");
    // group columns should contain lk but not rk
    let has_lk = plan.partial_groupby.iter().any(|id| {
        let e = materialize(&arena, *id, crate::optimizer::test_optimizer_control()).unwrap();
        matches!(&e.kind, ExprKind::ColumnRef { column, .. } if column == "lk")
    });
    let has_rk = plan.partial_groupby.iter().any(|id| {
        let e = materialize(&arena, *id, crate::optimizer::test_optimizer_control()).unwrap();
        matches!(&e.kind, ExprKind::ColumnRef { column, .. } if column == "rk")
    });
    assert!(has_lk);
    assert!(!has_rk);
}

#[test]
fn rejects_outer_join_amplifier_side() {
    let mut arena = make_arena();
    let a = scan_opt(&[("lk", DataType::Int64)]);
    let b = scan_opt(&[("rk", DataType::Int64), ("v", DataType::Int64)]);
    let join = join_opt(
        JoinKind::LeftOuter,
        Some(eq_typed("lk", "rk")),
        a,
        b,
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("rk", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn accepts_left_outer_when_agg_on_preserved_left() {
    let mut arena = make_arena();
    let a = scan_opt(&[("lk", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("rk", DataType::Int64)]);
    let join = join_opt(
        JoinKind::LeftOuter,
        Some(eq_typed("rk", "lk")),
        a,
        b,
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("lk", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    let plan = collect_test_push_plan(&agg, &arena).expect("push to preserved left");
    assert!(matches!(&plan.target_subtree.op, Operator::LogicalScan(_)));
}

#[test]
fn rejects_cross_join() {
    let mut arena = make_arena();
    let a = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("x", DataType::Int64)]);
    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![a, b],
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_aggregate_columns_across_sides() {
    let mut arena = make_arena();
    let a = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("k", DataType::Int64), ("w", DataType::Int64)]);
    let join = join_opt(JoinKind::Inner, Some(eq_typed("k", "k")), a, b, &mut arena);
    let spec_v = sum_spec("v", &mut arena);
    let spec_w = sum_spec("w", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec_v, spec_w],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_qualified_required_columns_split_across_same_named_sides() {
    let mut arena = make_arena();
    let a = scan_opt_with_alias(
        Some("l"),
        &[
            ("c0", DataType::Int64),
            ("c1", DataType::Utf8),
            ("c2", DataType::Utf8),
            ("c3", DataType::Int64),
        ],
    );
    let b = scan_opt_with_alias(
        Some("r"),
        &[
            ("c0", DataType::Int64),
            ("c1", DataType::Utf8),
            ("c2", DataType::Utf8),
            ("c3", DataType::Int64),
        ],
    );

    use crate::analysis::BinOp;
    let cond = crate::analysis::TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_operator(
                    BinOp::Eq,
                    qualified_col_ref_typed("l", "c0", DataType::Int64),
                    qualified_col_ref_typed("r", "c0", DataType::Int64),
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
            ),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_operator(
                    BinOp::Eq,
                    qualified_col_ref_typed("l", "c1", DataType::Utf8),
                    qualified_col_ref_typed("r", "c1", DataType::Utf8),
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
            ),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let join = join_opt(JoinKind::Inner, Some(cond), a, b, &mut arena);

    let count_arg = intern_typed(
        &mut arena,
        &qualified_col_ref_typed("l", "c0", DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let count_spec = ScalarAggregateSpec {
        output_column_id: test_col_id(Some("l"), "count(c0)"),
        name: "count".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![count_arg],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false),
        ),
    };

    let agg = agg_opt(
        join,
        vec![
            qualified_col_ref_typed("l", "c0", DataType::Int64),
            qualified_col_ref_typed("r", "c1", DataType::Utf8),
            qualified_col_ref_typed("r", "c2", DataType::Utf8),
            qualified_col_ref_typed("r", "c3", DataType::Int64),
        ],
        vec![count_spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_semi_anti_join() {
    let mut arena = make_arena();
    let a = scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt(&[("k", DataType::Int64)]);
    let join = join_opt(
        JoinKind::LeftSemi,
        Some(eq_typed("k", "k")),
        a,
        b,
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        join,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}

#[test]
fn rejects_nested_join_on_target_side() {
    let mut arena = make_arena();
    let inner_join = join_opt(
        JoinKind::Inner,
        Some(eq_typed("k", "k")),
        scan_opt(&[("k", DataType::Int64), ("v", DataType::Int64)]),
        scan_opt(&[("k", DataType::Int64)]),
        &mut arena,
    );
    let outer_join = join_opt(
        JoinKind::Inner,
        Some(eq_typed("k", "k")),
        inner_join,
        scan_opt(&[("k", DataType::Int64)]),
        &mut arena,
    );
    let spec = sum_spec("v", &mut arena);
    let agg = agg_opt(
        outer_join,
        vec![col_ref_typed("k", DataType::Int64)],
        vec![spec],
        &mut arena,
    );
    assert!(collect_test_push_plan(&agg, &arena).is_none());
}
