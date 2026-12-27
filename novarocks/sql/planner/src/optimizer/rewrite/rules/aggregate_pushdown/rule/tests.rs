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

//! Check the tree shapes admitted by the aggregate pushdown rule.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    AggStage, AggregateOutputLayout, LogicalAggregateOp, Operator, ScanOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::stats_input::OptimizerStatsInput;
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use std::collections::HashMap;

fn set_empty_stats_input(ctx: &mut RewriteContext) {
    ctx.set_query_stats_input(OptimizerStatsInput::from_test_table_statistics(
        &HashMap::new(),
    ));
}

fn dummy_scan(name: &str, cols: &[&str]) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: TableDef {
            name: name.into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: cols
            .iter()
            .map(|n| OutputColumn {
                column_id: ColumnId::UNSET,
                name: (*n).into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn dummy_aggregate() -> OptExpr {
    let scan = dummy_scan("t", &["id"]);
    OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::staged(
            AggStage::Single,
            vec![],
            vec![],
            AggregateOutputLayout::new(vec![], vec![]),
            vec![],
            vec![],
            false,
        )),
        vec![scan],
    )
}

#[test]
fn pattern_matches_only_aggregate_roots() {
    use crate::optimizer::rewrite::tree_binder::bind_tree;

    let rule = AggregatePushdownRule;
    assert!(
        bind_tree(
            &rule.pattern(),
            &dummy_aggregate(),
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(
        bind_tree(
            &rule.pattern(),
            &dummy_scan("t", &["id"]),
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn stub_returns_none() {
    use crate::optimizer::scalar::ScalarArena;
    use std::cell::RefCell;
    use std::rc::Rc;
    let rule = AggregatePushdownRule;
    let plan = dummy_aggregate();
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    set_empty_stats_input(&mut ctx);
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    assert!(
        crate::optimizer::rewrite::tree_binder::bind_tree(
            &rule.pattern(),
            &plan,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(matches!(
        rule.apply(plan, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn idempotent_does_not_repush_already_pushed_plan() {
    use crate::analysis::{BinOp, ExprKind, JoinKind};
    use crate::optimizer::operator::{LogicalJoinOp, ScalarAggregateSpec};
    use crate::optimizer::scalar::ScalarArena;

    use crate::planner::optimizer_bridge::scalar::intern_typed;
    use std::cell::RefCell;
    use std::rc::Rc;

    fn col_typed(name: &str) -> crate::analysis::TypedExpr {
        // Use a stable non-UNSET ColumnId derived from the name bytes (FNV-1a).
        let mut h: u32 = 2166136261;
        for b in name.bytes() {
            h ^= b as u32;
            h = h.wrapping_mul(16777619);
        }
        let col_id = ColumnId::new_for_test((h % 10000) + 1);
        crate::analysis::TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: col_id,
                qualifier: None,
                column: name.into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        }
    }

    let mut arena = ScalarArena::new();

    let gb_typed = col_typed("k");
    let ExprKind::ColumnRef {
        column_id: gb_output_id,
        ..
    } = &gb_typed.kind
    else {
        unreachable!("col_typed must build a ColumnRef");
    };
    let gb_output_id = *gb_output_id;
    let gb_id = intern_typed(
        &mut arena,
        &gb_typed,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sum_arg = intern_typed(
        &mut arena,
        &col_typed("v"),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sum_spec = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9001),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![sum_arg],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    };
    let output_layout = AggregateOutputLayout::new(
        vec![OutputColumn {
            column_id: gb_output_id,
            name: "k".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
        vec![OutputColumn {
            column_id: sum_spec.output_column_id,
            name: "sum".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
    );

    let cond_typed = crate::common::binary_operator::test_operator(
        BinOp::Eq,
        col_typed("k"),
        col_typed("k"),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let cond_id = intern_typed(
        &mut arena,
        &cond_typed,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond_id),
        }),
        vec![dummy_scan("a", &["k", "v"]), dummy_scan("b", &["k"])],
    );

    // Build a plan with is_split = true. The rule must reject.
    let plan = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::staged(
            AggStage::Single,
            vec![gb_id],
            vec![sum_spec],
            output_layout,
            vec![],
            vec![None],
            true, // is_split = true: already pushed, must not repush
        )),
        vec![join],
    );

    let rule = AggregatePushdownRule;
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    set_empty_stats_input(&mut ctx);
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));

    assert!(
        matches!(
            rule.apply(plan, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ),
        "must not re-fire on is_split=true"
    );
}
