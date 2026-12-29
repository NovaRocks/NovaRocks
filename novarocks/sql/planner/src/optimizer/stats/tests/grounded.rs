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

use super::*;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};
use novarocks_sql_parser::ast::AstBox;

fn non_null_table(name: &str, n: u64, columns: &[(&str, f64)]) -> (String, TableStatistics) {
    let mut table = make_table_stats(name, n, columns);
    for stat in table.1.column_stats.values_mut() {
        stat.nulls_fraction = 0.;
    }
    table
}

fn col(name: &str) -> TypedExpr {
    let mut expr = col_ref(name);
    expr.value_type = FunctionValueType::new(
        match name {
            "x" => DataType::Float64,
            "txt" => DataType::Utf8,
            _ => DataType::Int64,
        },
        true,
    );
    expr
}

fn scan(name: &str, cols: &[&str]) -> LogicalPlanNode {
    let mut plan = scan_plan(name, cols);
    let LogicalPlanKind::Scan(s) = &mut plan.kind else {
        unreachable!()
    };
    for (c, def) in s.columns.iter_mut().zip(&mut s.table.columns) {
        c.value_type = col(&c.name).value_type;
        def.data_type = c.value_type.data_type().clone();
        def.nullable = true;
    }
    plan
}

fn filter(child: LogicalPlanNode, predicate: TypedExpr) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![child],
        None,
    )
}

fn join(
    left: LogicalPlanNode,
    right: LogicalPlanNode,
    join_type: JoinKind,
    op: BinOp,
) -> LogicalPlanNode {
    let condition = crate::common::binary_operator::test_operator(
        op,
        col("l_key"),
        col("r_key"),
        DecimalOverflowPolicy::OutputNull,
    );
    LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type,
            condition: Some(condition),
        }),
        vec![left, right],
        None,
    )
}

fn group(child: LogicalPlanNode, names: &[&str]) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: names.iter().map(|n| col(n)).collect(),
            aggregates: vec![],
            already_pushed: false,
            output_columns: names
                .iter()
                .map(|n| OutputColumn {
                    column_id: test_col_id(n),
                    name: n.to_string(),
                    value_type: col(n).value_type,
                    is_internal: false,
                })
                .collect(),
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![child],
        None,
    )
}

fn derive<const N: usize>(
    plan: LogicalPlanNode,
    tables: [(String, TableStatistics); N],
) -> Statistics {
    let mut memo = Memo::new();
    let root = logical_plan_to_memo_for_test(&plan, &mut memo);
    derive_group_statistics(
        &mut memo,
        &query_stats_input_for_test(&HashMap::from(tables)),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    child_statistics(&memo, &[root], 0)
}

fn rows(stats: &Statistics) -> Option<f64> {
    stats.grounded_rows.value()
}

#[test]
fn nullable_identical_keys_cannot_price_null_matches() {
    let mut a = non_null_table("a", 10_000, &[("l_key", 5000.)]);
    let mut b = non_null_table("b", 10_000, &[("r_key", 5000.)]);
    a.1.column_stats.get_mut("l_key").unwrap().nulls_fraction = 0.5;
    b.1.column_stats.get_mut("r_key").unwrap().nulls_fraction = 0.5;
    let plan = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key"]),
        JoinKind::Inner,
        BinOp::EqForNull,
    );
    assert_eq!(rows(&derive(plan, [a, b])), None);
}

#[test]
fn outer_padding_invalidates_base_null_fraction() {
    let plan = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key", "v"]),
        JoinKind::LeftOuter,
        BinOp::Eq,
    );
    let pred = TypedExpr {
        kind: ExprKind::IsNull {
            expr: AstBox::new(col("v")),
            negated: false,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    };
    let stats = derive(
        filter(plan, pred),
        [
            non_null_table("a", 20_000_000, &[("l_key", 20_000_000.)]),
            non_null_table("b", 1000, &[("r_key", 1000.), ("v", 10.)]),
        ],
    );
    assert_eq!(rows(&stats), Some(20_000_000.));
}

#[test]
fn rounded_cast_cannot_use_source_bounds() {
    let mut a = non_null_table("a", 20_000_000, &[("x", 1.)]);
    let stat = a.1.column_stats.get_mut("x").unwrap();
    stat.min_value = 1.1;
    stat.max_value = 1.2;
    stat.ndv = Default::default();
    let cast = TypedExpr {
        kind: ExprKind::Cast {
            expr: AstBox::new(col("x")),
            target: DataType::Int64,
            cast_mode: None,
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: FunctionValueType::new(DataType::Int64, true),
    };
    let stats = derive(filter(scan("a", &["x"]), eq_expr(cast, int_lit(1))), [a]);
    assert_eq!(rows(&stats), Some(20_000_000.));
}

#[test]
fn filtered_keys_have_one_distinct_value_each() {
    let side = |table, key| filter(scan(table, &[key]), eq_expr(col(key), int_lit(7)));
    let stats = derive(
        join(
            side("a", "l_key"),
            side("b", "r_key"),
            JoinKind::Inner,
            BinOp::Eq,
        ),
        [
            non_null_table("a", 20_000_000, &[("l_key", 1000.)]),
            non_null_table("b", 1_000_000, &[("r_key", 1000.)]),
        ],
    );
    assert_eq!(rows(&stats), Some(20_000_000.));
}

#[test]
fn negated_equality_cannot_shrink_the_only_value() {
    let mut a = non_null_table("a", 20_000_000, &[("flag", 1.)]);
    a.1.column_stats.get_mut("flag").unwrap().max_value = 0.;
    let pred = crate::common::binary_operator::test_operator(
        BinOp::Ne,
        col("flag"),
        int_lit(1),
        DecimalOverflowPolicy::OutputNull,
    );
    let stats = derive(filter(scan("a", &["flag"]), pred), [a]);
    assert_eq!(rows(&stats), Some(20_000_000.));
}

#[test]
fn distinct_text_does_not_retain_the_base_null_fraction() {
    let mut a = non_null_table("a", 10_000_000, &[("txt", 100_000.)]);
    a.1.column_stats.get_mut("txt").unwrap().nulls_fraction = 0.99;
    let stats = derive(group(scan("a", &["txt"]), &["txt"]), [a]);
    assert_eq!(stats.avg_row_size(), 2165.);
    assert_eq!(rows(&stats), Some(100_001.));
}

fn project(child: LogicalPlanNode, items: &[(&str, TypedExpr)]) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: items
                .iter()
                .map(|(name, expr)| ProjectItem {
                    expr: expr.clone(),
                    output_name: name.to_string(),
                    output_column_id: test_col_id(name),
                })
                .collect(),
            output_qualifier: None,
        }),
        vec![child],
        None,
    )
}

fn unknown(name: &str) -> TypedExpr {
    let add = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col(name),
        int_lit(2),
        DecimalOverflowPolicy::OutputNull,
    );
    eq_expr(add, int_lit(3))
}

fn check(stats: Statistics, n: f64, width: f64) {
    assert_eq!(stats.grounded_rows, GroundedRows::Known(n));
    assert_eq!(stats.avg_row_size(), width);
}

#[test]
fn filters_use_only_applicable_conjuncts_at_every_position() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction::BooleanNot;
    let a = eq_expr(col("a"), int_lit(1));
    let b = eq_expr(col("b"), int_lit(1));
    let both = and_expr(a.clone(), b.clone());
    let mut inside = scan("t", &["a", "b"]);
    let LogicalPlanKind::Scan(s) = &mut inside.kind else {
        unreachable!()
    };
    s.predicates = vec![a.clone()];
    let mut all = inside.clone();
    let LogicalPlanKind::Scan(s) = &mut all.kind else {
        unreachable!()
    };
    s.predicates.push(b.clone());
    let base = scan("t", &["a", "b"]);
    let renamed = project(base.clone(), &[("k1", col("a")), ("k2", col("b"))]);
    let tables = || [non_null_table("t", 64_000_000, &[("a", 4.), ("b", 4.)])];
    for plan in [
        all,
        filter(inside, b.clone()),
        filter(base.clone(), both.clone()),
        filter(filter(base.clone(), a.clone()), both),
        filter(
            renamed,
            and_expr(
                eq_expr(col("k1"), int_lit(1)),
                eq_expr(col("k2"), int_lit(1)),
            ),
        ),
    ] {
        check(derive(plan, tables()), 8_000_000., 18.);
    }
    let partial = and_expr(a.clone(), unknown("b"));
    let mut either = partial.clone();
    let ExprKind::BooleanConnective { op, .. } = &mut either.kind else {
        unreachable!()
    };
    *op = crate::common::BooleanOp::Or;
    check(
        derive(filter(base.clone(), partial.clone()), tables()),
        16_000_000.,
        18.,
    );
    for predicate in [either, test_predicate(BooleanNot, vec![partial])] {
        check(
            derive(filter(base.clone(), predicate), tables()),
            64_000_000.,
            18.,
        );
    }
    check(
        derive(
            filter(scan("u", &["b"]), unknown("b")),
            [non_null_table("u", 1_000_000, &[("b", 5.)])],
        ),
        1_000_000.,
        9.,
    );
}

#[test]
fn grouping_uses_original_ndv_and_undamped_products() {
    let lit = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String("x".into())),
        value_type: FunctionValueType::new(DataType::Utf8, false),
    };
    let plan = group(
        filter(scan("t", &["k", "txt"]), eq_expr(col("txt"), lit)),
        &["k"],
    );
    let mut t = non_null_table("t", 20_000_000, &[("k", 20_000_000.), ("txt", 10.)]);
    let txt = t.1.column_stats.get_mut("txt").unwrap();
    txt.min_value = f64::NEG_INFINITY;
    txt.max_value = f64::INFINITY;
    check(derive(plan.clone(), [t.clone()]), 2_000_000., 9.);
    t.1.column_stats.get_mut("txt").unwrap().ndv = Default::default();
    check(derive(plan, [t]), 20_000_000., 9.);
    let outer = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key"]),
        JoinKind::LeftOuter,
        BinOp::Eq,
    );
    check(
        derive(
            group(outer, &["l_key"]),
            [
                non_null_table("a", 20_000_000, &[("l_key", 20_000_000.)]),
                non_null_table("b", 100, &[("r_key", 100.)]),
            ],
        ),
        20_000_000.,
        9.,
    );
    let mut a = non_null_table("a", 200_000_000, &[("a", 100_000.), ("b", 1000.)]);
    for stat in a.1.column_stats.values_mut() {
        stat.nulls_fraction = 0.;
    }
    check(
        derive(group(scan("a", &["a", "b"]), &["a", "b"]), [a]),
        100_000_000.,
        18.,
    );
}

#[test]
fn bounds_disprove_matches_but_do_not_supply_ndv() {
    let mut t = non_null_table("t", 1_000_000, &[("g", 2.)]);
    t.1.column_stats.get_mut("g").unwrap().ndv = Default::default();
    for (value, expected) in [(0, 1_000_000.), (2_000_000, 1.)] {
        check(
            derive(
                filter(scan("t", &["g"]), eq_expr(col("g"), int_lit(value))),
                [t.clone()],
            ),
            expected,
            9.,
        );
    }
}

#[test]
fn scan_display_retains_real_zero_one_and_missing_counts_before_the_cost_floor() {
    use crate::optimizer::statistics::{CostEstimate, SelectedEstimate};
    let cost = CostEstimate {
        cpu_cost: 12.25,
        ..Default::default()
    };
    for count in [0, 1] {
        let stats = derive(
            scan("a", &["a"]),
            [non_null_table("a", count, &[("a", 1.)])],
        );
        let selected = SelectedEstimate::freeze(&stats, &cost, true);
        assert_eq!(stats.output_row_count, 1.);
        assert_eq!(stats.reported_scan_rows, Some(count as f64));
        assert_eq!(selected.rows, Some(count as f64));
        assert_eq!(selected.bytes, Some(count as f64 * stats.avg_row_size()));
        assert_eq!(selected.cost.cpu_cost, 12.25);
    }
    let missing = derive(scan("a", &["a"]), []);
    let selected = SelectedEstimate::freeze(&missing, &cost, true);
    assert_eq!(missing.reported_scan_rows, None);
    assert_eq!((selected.rows, selected.bytes), (None, None));
}

#[test]
fn missing_row_counts_survive_aliases_and_limits_bound_unknown_inputs() {
    let alias = project(scan("a", &["a"]), &[("k", col("a"))]);
    assert_eq!(
        derive(alias.clone(), []).grounded_rows,
        GroundedRows::MissingBase
    );
    let limited = |input, limit, offset| {
        LogicalPlanNode::new(
            LogicalPlanKind::Limit(PlanLimitNode {
                requires_order: false,
                limit,
                offset,
                with_ties: false,
            }),
            vec![input],
            None,
        )
    };
    let filtered = project(
        filter(scan("a", &["a"]), eq_expr(col("a"), int_lit(1))),
        &[("k", col("a"))],
    );
    for n in [100, 200_000] {
        for input in [alias.clone(), filtered.clone()] {
            let stats = derive(limited(input, Some(n), Some(7)), []);
            assert_eq!(stats.output_row_count, n as f64);
            assert_eq!(stats.grounded_rows, GroundedRows::UpperBound(n as f64));
            assert_eq!(
                crate::optimizer::cost::grounded_bytes(&stats),
                Some(n as f64 * 9.)
            );
        }
    }
    let offset = derive(limited(alias.clone(), None, Some(7)), []);
    assert!(!offset.rows_known());
    assert_eq!(crate::optimizer::cost::grounded_bytes(&offset), None);
    let small = derive(
        limited(alias, Some(200_000), None),
        [non_null_table("a", 7, &[])],
    );
    assert_eq!(small.output_row_count, 7.);
    check(small, 7., 9.);
    let input = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key"]),
        JoinKind::Inner,
        BinOp::Eq,
    );
    assert_eq!(
        derive(
            input,
            [non_null_table("a", 100, &[]), non_null_table("b", 100, &[])]
        )
        .grounded_rows,
        GroundedRows::Unbounded
    );
}

#[test]
fn an_outer_limit_cannot_price_unknown_text_after_an_unestimated_join() {
    let limit = |input, count| {
        LogicalPlanNode::new(
            LogicalPlanKind::Limit(PlanLimitNode {
                requires_order: false,
                limit: Some(count),
                offset: None,
                with_ties: false,
            }),
            vec![input],
            None,
        )
    };
    let input = join(
        limit(scan("a", &["l_key", "txt"]), 100),
        limit(scan("b", &["r_key"]), 100),
        JoinKind::Inner,
        BinOp::Eq,
    );
    let bounded = |name| limit(project(input.clone(), &[(name, col(name))]), 10);
    let text = derive(bounded("txt"), []);
    assert_eq!(text.grounded_rows, GroundedRows::UpperBound(10.));
    assert_eq!(crate::optimizer::cost::grounded_bytes(&text), None);
    let key = derive(bounded("l_key"), []);
    assert_eq!(crate::optimizer::cost::grounded_bytes(&key), Some(90.));
}

#[test]
fn losing_a_bound_keeps_its_missing_base_in_either_input_order() {
    let bound = GroundedRows::UpperBound(100.);
    let unknown = GroundedRows::Unbounded;
    for (left, right) in [(bound, unknown), (unknown, bound)] {
        let sum = left.combine(right, |l, r| l + r);
        assert_eq!(sum, GroundedRows::MissingBase);
        assert_eq!(sum.limited(10.), GroundedRows::UpperBound(10.));
    }
    assert_eq!(bound.map(|_| f64::INFINITY), GroundedRows::MissingBase);
    assert_eq!(unknown.limited(10.), GroundedRows::Known(10.));
}

#[test]
fn intersect_preserves_the_missing_input_even_when_the_reported_side_is_smaller() {
    let mut memo = Memo::new();
    let a = set_op_child_group_without_column_stat(&mut memo, 100., Confidence::Estimated, "v");
    let b = set_op_child_group_without_column_stat(&mut memo, 10., Confidence::Estimated, "v");
    memo.groups[a].logical_props.as_mut().unwrap().grounded_rows = GroundedRows::UpperBound(100.);
    for (other, bound) in [
        (GroundedRows::Known(10.), 10.),
        (GroundedRows::Unbounded, 100.),
    ] {
        memo.groups[b].logical_props.as_mut().unwrap().grounded_rows = other;
        for inputs in [[a, b], [b, a]] {
            let stats = derive_set_op_statistics(
                &memo,
                &inputs,
                &[stats_output_column(10, "v")],
                SetOpKind::Intersect,
            );
            assert_eq!(stats.grounded_rows, GroundedRows::UpperBound(bound));
        }
    }
}

#[test]
fn a_row_bound_alone_cannot_supply_variable_bytes_or_distribution_facts() {
    let input = project(scan("a", &["txt"]), &[("txt", col("txt"))]);
    let stats = derive(
        LogicalPlanNode::new(
            LogicalPlanKind::Limit(PlanLimitNode {
                requires_order: false,
                limit: Some(200_000),
                offset: None,
                with_ties: false,
            }),
            vec![input],
            None,
        ),
        [],
    );
    assert_eq!(rows(&stats), Some(200_000.));
    assert_eq!(stats.output_row_count, 200_000.);
    assert_eq!(crate::optimizer::cost::grounded_bytes(&stats), None);
    let txt = &stats.column_statistics[&stats.row_layout[0]];
    assert_eq!(txt.trusted_ndv_value(), None);
    assert_eq!(txt.grounded.ndv, None);
    assert_eq!(txt.reported_width_source, None);
}

#[test]
fn null_safe_key_with_one_null_free_input_is_usable() {
    let mut a = non_null_table("a", 10_000, &[("l_key", 5_000.)]);
    a.1.column_stats.get_mut("l_key").unwrap().nulls_fraction = 0.;
    let mut b = non_null_table("b", 10_000, &[("r_key", 5_000.)]);
    b.1.column_stats.get_mut("r_key").unwrap().nulls_fraction = 0.5;
    let j = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key"]),
        JoinKind::Inner,
        BinOp::EqForNull,
    );
    check(
        derive(project(j, &[("k", col("l_key"))]), [a, b]),
        10_000.,
        9.,
    );
}

#[test]
fn repeated_not_in_candidates_cannot_remove_all_rows() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction::{BooleanNot, InList};
    let list = test_predicate(
        InList,
        vec![col("k"), int_lit(1), int_lit(1), int_lit(1), int_lit(1)],
    );
    check(
        derive(
            filter(scan("t", &["k"]), test_predicate(BooleanNot, vec![list])),
            [non_null_table("t", 20_000_000, &[("k", 4.)])],
        ),
        20_000_000.,
        9.,
    );
}

#[test]
fn layout_counts_read_columns_and_duplicate_positions() {
    let mut input = scan("t", &["k", "txt"]);
    let LogicalPlanKind::Scan(s) = &mut input.kind else {
        unreachable!()
    };
    s.required_columns = Some(vec![test_col_id("k")]);
    let table = non_null_table("t", 100, &[("k", 100.), ("txt", 100.)]);
    check(derive(input.clone(), [table.clone()]), 100., 9.);
    let twice = project(input, &[("k", col("k")), ("k", col("k"))]);
    check(derive(twice, [table]), 100., 18.);
}

#[test]
fn set_operations_keep_only_applicable_facts() {
    let mut memo = Memo::new();
    let mut side = |rows, ndv, nulls| {
        let mut stat = set_op_column_stat(0., ndv, nulls, 9., ndv, Confidence::Exact);
        stat.grounded = GroundedColumn {
            ndv: Some(ndv),
            bounds: Some((0., ndv)),
            nulls: Some(nulls),
        };
        set_op_child_group(&mut memo, rows, Confidence::Exact, "v", stat)
    };
    let inputs = [side(100., 30., 0.), side(10., 1., 1.)];
    let cols = [stats_output_column(10, "k")];
    let derive = |kind| derive_set_op_statistics(&memo, &inputs, &cols, kind);
    let union = derive(SetOpKind::Union { all: true });
    let stat = stat_by_name(&union.column_statistics, "k");
    assert_eq!(union.grounded_rows, GroundedRows::Known(110.));
    assert_eq!(stat.grounded.ndv, Some(31.));
    assert_eq!(stat.grounded.bounds, Some((0., 30.)));
    assert_eq!(stat.grounded.nulls, Some(10. / 110.));
    assert_eq!(stat.nulls_fraction, 10. / 110.);
    for (kind, n, ndv) in [
        (SetOpKind::Intersect, 10., 1.),
        (SetOpKind::Except, 100., 30.),
    ] {
        let stats = derive(kind);
        let facts = stat_by_name(&stats.column_statistics, "k").grounded;
        assert_eq!(stats.grounded_rows, GroundedRows::Known(n));
        assert_eq!(facts.ndv, Some(ndv));
        assert_eq!(facts.nulls, Some(0.));
    }
}

#[test]
fn outer_padding_and_lossy_cast_remain_unusable_through_renaming() {
    let plan = join(
        scan("a", &["l_key"]),
        scan("b", &["r_key", "v"]),
        JoinKind::LeftOuter,
        BinOp::Eq,
    );
    let null_test = |name| TypedExpr {
        kind: ExprKind::IsNull {
            expr: AstBox::new(col(name)),
            negated: false,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    };
    let plan = filter(project(plan, &[("k", col("v"))]), null_test("k"));
    check(
        derive(
            plan,
            [
                non_null_table("a", 20_000_000, &[("l_key", 20_000_000.)]),
                non_null_table("b", 1000, &[("r_key", 1000.), ("v", 10.)]),
            ],
        ),
        20_000_000.,
        9.,
    );
    for cast_mode in [None, Some(novarocks_scalar_types::TrinoCastMode::Try)] {
        let cast = TypedExpr {
            kind: ExprKind::Cast {
                expr: AstBox::new(col("x")),
                target: DataType::Int64,
                cast_mode,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            },
            value_type: FunctionValueType::new(DataType::Int64, true),
        };
        let plan = project(
            project(scan("a", &["x"]), &[("k", cast)]),
            &[("k1", col("k"))],
        );
        let stats = derive(plan, [non_null_table("a", 100, &[("x", 10.)])]);
        let facts = stat_by_name(&stats.column_statistics, "k1").grounded;
        assert!(facts.ndv.is_none() && facts.bounds.is_none() && facts.nulls.is_none());
    }
}

#[test]
fn topn_discards_null_distribution_and_keeps_the_payload_width() {
    use crate::optimizer::operator::TopNOp;
    let mut t = non_null_table("t", 10_000_000, &[("txt", 100_000.)]);
    t.1.column_stats.get_mut("txt").unwrap().nulls_fraction = 0.99;
    let child = derive(scan("t", &["txt"]), [t]);
    let mut arena = ScalarArena::new();
    let expr = intern_typed(
        &mut arena,
        &col("txt"),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let result = topn_statistics(
        &arena,
        child,
        &TopNOp {
            items: vec![crate::optimizer::scalar::SortKey {
                expr,
                asc: true,
                nulls_first: false,
                display: None,
            }],
            limit: Some(1000),
            offset: None,
            phase: Default::default(),
            is_split: false,
            with_ties: false,
        },
        None,
    );
    assert!(
        stat_by_name(&result.column_statistics, "txt")
            .grounded
            .nulls
            .is_none()
    );
    check(result, 1000., 2165.);
}

#[test]
fn projected_expression_width_does_not_supply_a_join_distribution_estimate() {
    let expression = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col("source"),
        int_lit(0),
        DecimalOverflowPolicy::OutputNull,
    );
    let right = project(scan("b", &["source"]), &[("r_key", expression)]);
    let stats = derive(
        join(scan("a", &["l_key"]), right, JoinKind::Inner, BinOp::Eq),
        [
            non_null_table("a", 1_000_000, &[("l_key", 1_000_000.)]),
            non_null_table("b", 50_000_000, &[("source", 50_000_000.)]),
        ],
    );
    assert_eq!(stats.avg_row_size(), 18.);
    // The cost estimate stands in the smaller unfiltered input for the count.
    assert_eq!(stats.output_row_count, 50_000_000.);
    assert_eq!(stats.grounded_rows, GroundedRows::Unbounded);
}

#[test]
fn repeated_sets_and_ranges_replay_original_facts_across_memo_groups() {
    use crate::common::binary_operator::{test_operator, test_predicate};
    use novarocks_scalar_types::OperatorFunction::InList;
    let values = |xs: &[i64]| {
        test_predicate(
            InList,
            std::iter::once(col("k"))
                .chain(xs.iter().copied().map(int_lit))
                .collect(),
        )
    };
    let limit = test_operator(
        BinOp::Le,
        col("k"),
        int_lit(2),
        DecimalOverflowPolicy::OutputNull,
    );
    for (xs, expected) in [
        (&[1, 2, 3, 4][..], 20_000_000.),
        (&[1, 2, 3], 15_000_000.),
        (&[1, 2, 1], 10_000_000.),
        (&[1, 1], 5_000_000.),
    ] {
        let predicate = values(xs);
        let stats = derive(
            filter(filter(scan("t", &["k"]), predicate.clone()), predicate),
            [non_null_table("t", 20_000_000, &[("k", 4.)])],
        );
        assert_eq!(stats.output_row_count, expected);
        assert_eq!(rows(&stats), Some(expected));
    }
    let pair = values(&[1, 2]);
    for (first, second) in [(pair.clone(), limit.clone()), (limit, pair)] {
        let plan = filter(filter(scan("t", &["k"]), first), second);
        let tables = || [non_null_table("t", 20_000_000, &[("k", 4.)])];
        let stats = derive(plan.clone(), tables());
        let c = &stats.column_statistics[&stats.row_layout[0]];
        assert_eq!(c.trusted_ndv_value(), Some(2.));
        assert_eq!(c.grounded.bounds, Some((1., 2.)));
        let stats = derive(filter(plan, values(&[2, 3])), tables());
        assert_eq!(rows(&stats), Some(5_000_000.));
        assert_eq!(stats.output_row_count, 5_000_000.);
        assert_eq!(
            stats.column_statistics[&stats.row_layout[0]]
                .grounded
                .bounds,
            Some((2., 2.))
        );
    }
}

#[test]
fn unsupported_cross_column_conjunct_does_not_connect_grounded_groups() {
    let compare = |op, l, r| {
        crate::common::binary_operator::test_operator(op, l, r, DecimalOverflowPolicy::OutputNull)
    };
    let extra = compare(
        BinOp::Gt,
        compare(BinOp::Add, col("a"), col("b")),
        int_lit(0),
    );
    let eq = and_expr(eq_expr(col("a"), int_lit(1)), eq_expr(col("b"), int_lit(1)));
    for pred in [eq.clone(), and_expr(extra, eq)] {
        let stats = derive(
            filter(scan("t", &["a", "b"]), pred),
            [non_null_table("t", 64_000_000, &[("a", 4.), ("b", 4.)])],
        );
        assert_eq!(rows(&stats), Some(8_000_000.));
        assert_eq!(
            crate::optimizer::cost::grounded_bytes(&stats),
            Some(144_000_000.)
        );
    }
}

#[test]
fn a_multi_value_filter_does_not_supply_a_missing_join_denominator() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction::InList;
    let mut left = non_null_table("a", 100, &[("l_key", 1.)]);
    left.1.column_stats.get_mut("l_key").unwrap().ndv = Default::default();
    let plan = filter(
        scan("a", &["l_key"]),
        test_predicate(InList, vec![col("l_key"), int_lit(1), int_lit(2)]),
    );
    let stats = derive(
        join(plan, scan("b", &["r_key"]), JoinKind::Inner, BinOp::Eq),
        [left, non_null_table("b", 100, &[("r_key", 1.)])],
    );
    assert_eq!(stats.grounded_rows, GroundedRows::Unbounded);
}

#[test]
fn between_and_its_complement_use_the_same_interval_on_scan_and_filter() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction::BooleanNot;

    let between = |end| between_expr(col("k"), int_lit(0), int_lit(end));
    for (predicate, expected, grounded) in [
        (between(50), 50., 50.),
        (test_predicate(BooleanNot, vec![between(10)]), 90., 100.),
    ] {
        let base = scan("t", &["k"]);
        let mut pushed = base.clone();
        let LogicalPlanKind::Scan(s) = &mut pushed.kind else {
            unreachable!()
        };
        s.predicates.push(predicate.clone());
        for plan in [pushed, filter(base, predicate)] {
            let stats = derive(plan, [non_null_table("t", 100, &[("k", 100.)])]);
            assert_eq!(stats.output_row_count, expected);
            assert_eq!(rows(&stats), Some(grounded));
        }
    }
}

#[test]
fn calendar_join_uses_the_filtered_key_count_against_the_fact_ndv() {
    let calendar = filter(
        scan("dates", &["r_key", "yr"]),
        eq_expr(col("yr"), int_lit(2001)),
    );
    let dates = non_null_table("dates", 73_049, &[("r_key", 73_049.), ("yr", 201.)]);
    let stats = derive(
        join(
            scan("sales", &["l_key"]),
            calendar,
            JoinKind::Inner,
            BinOp::Eq,
        ),
        [
            non_null_table("sales", 1_823_000, &[("l_key", 1_823.)]),
            dates,
        ],
    );
    let expected = 1_823_000. * (73_049. / 201.) / 1_823.;
    assert!((rows(&stats).unwrap() - expected).abs() < 1e-6);
    assert!((stats.output_row_count - expected).abs() < 1e-6);
}
