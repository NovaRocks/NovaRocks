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

//! Inspect the chosen join input and the retained outer TopN.

use super::*;
use crate::column_id::ColumnId;
use crate::common::BinOp;
use crate::common::OutputColumn;
use crate::optimizer::binder::bind;
use crate::optimizer::memo::LogicalProperties;
use crate::optimizer::operator::{ProjectOp, ScalarProjectItem, ValuesOp};
use crate::optimizer::property::PhysicalPropertySet;
use crate::optimizer::scalar::{ColumnDisplay, ScalarNode, SortKey as ScalarSortKey};
use crate::optimizer::stats_input::{OptimizerStatsInput, QueryStatsSnapshot};
use arrow::datatypes::DataType;
use std::time::{Duration, Instant};

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn values_group(memo: &mut Memo, column_ids: &[u32]) -> GroupId {
    let columns = column_ids
        .iter()
        .map(|id| output_column(*id, &format!("c{id}")))
        .collect::<Vec<_>>();
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[group].logical_props = Some(LogicalProperties::new(columns, 0.0));
    group
}

fn join_group(memo: &mut Memo, kind: JoinKind, left: GroupId, right: GroupId) -> GroupId {
    join_group_with_condition(memo, kind, left, right, None)
}

fn join_group_with_condition(
    memo: &mut Memo,
    kind: JoinKind,
    left: GroupId,
    right: GroupId,
    condition: Option<crate::optimizer::scalar::ScalarId>,
) -> GroupId {
    let output_columns = memo.groups[left]
        .logical_props
        .as_ref()
        .into_iter()
        .flat_map(|props| props.output_columns.iter().cloned())
        .chain(
            memo.groups[right]
                .logical_props
                .as_ref()
                .into_iter()
                .flat_map(|props| props.output_columns.iter().cloned()),
        )
        .collect();
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: kind,
            condition,
        }),
        children: vec![left, right],
    });
    memo.groups[group].logical_props = Some(LogicalProperties::new(output_columns, 0.0));
    group
}

fn eq_condition(memo: &mut Memo, left: u32, right: u32) -> crate::optimizer::scalar::ScalarId {
    let left = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(left)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let right = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(right)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    memo.scalars.test_intern_operator(
        BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn sort_key(memo: &mut Memo, id: u32) -> ScalarSortKey {
    let expr = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    ScalarSortKey {
        expr,
        asc: true,
        nulls_first: false,
        display: None,
    }
}

fn binary_sort_key(memo: &mut Memo, left: u32, right: u32) -> ScalarSortKey {
    let left = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(left)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let right = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(right)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let expr = memo.scalars.test_intern_operator(
        BinOp::Add,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    ScalarSortKey {
        expr,
        asc: true,
        nulls_first: false,
        display: None,
    }
}

fn project_passthrough_group(
    memo: &mut Memo,
    child: GroupId,
    mappings: &[(u32, u32, &str)],
) -> GroupId {
    let items = mappings
        .iter()
        .map(|(input_id, output_id, name)| {
            let expr = memo.scalars.intern(
                ScalarNode::ColumnRef(ColumnId(*input_id)),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            );
            ScalarProjectItem {
                expr,
                output_name: (*name).to_string(),
                output_column_id: ColumnId(*output_id),
                expr_display: Some(ColumnDisplay {
                    qualifier: None,
                    column: (*name).to_string(),
                }),
            }
        })
        .collect();
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![child],
    })
}

fn has_physical_hash_join_with_pushed_preserved_topn(memo: &Memo) -> bool {
    memo.groups.iter().any(|group| {
        group.physical_exprs.iter().any(|expr| {
            let Operator::PhysicalHashJoin(join) = &expr.op else {
                return false;
            };
            let Some(idx) = preserved_child_index(join.join_type) else {
                return false;
            };
            expr.children.get(idx).is_some_and(|child| {
                memo.groups[*child]
                    .logical_exprs
                    .iter()
                    .any(|child_expr| matches!(child_expr.op, Operator::LogicalTopN(_)))
            })
        })
    })
}

fn topn_with_key(
    memo: &mut Memo,
    item: ScalarSortKey,
    limit: Option<i64>,
    offset: Option<i64>,
    phase: TopNPhase,
    is_split: bool,
    child: GroupId,
) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalTopN(TopNOp {
            items: vec![item],
            limit,
            offset,
            phase,
            is_split,
            with_ties: false,
        }),
        children: vec![child],
    }
}

fn topn_group(
    memo: &mut Memo,
    item: ScalarSortKey,
    limit: Option<i64>,
    offset: Option<i64>,
    phase: TopNPhase,
    is_split: bool,
    child: GroupId,
) -> GroupId {
    let expr = topn_with_key(memo, item, limit, offset, phase, is_split, child);
    memo.new_group(expr)
}

fn assert_rewrite_pushes_preserved_side(
    memo: &Memo,
    rewrite: &NewExpr,
    preserved_original: GroupId,
    null_producing_original: GroupId,
    preserved_idx: usize,
) {
    match &rewrite.op {
        Operator::LogicalTopN(topn) => {
            assert_eq!(topn.limit, Some(10));
            assert_eq!(topn.offset, Some(0));
            assert_eq!(topn.phase, TopNPhase::Final);
            assert!(!topn.is_split);
        }
        other => panic!("expected final LogicalTopN, got {other:?}"),
    }
    assert_eq!(rewrite.children.len(), 1);
    let pushed_join_group = rewrite.children[0];
    let pushed_join = memo.groups[pushed_join_group]
        .logical_exprs
        .iter()
        .find(|expr| matches!(expr.op, Operator::LogicalJoin(_)))
        .expect("rewrite should create a pushed join group");
    let pushed_preserved_group = pushed_join.children[preserved_idx];
    let other_idx = 1 - preserved_idx;
    assert_eq!(pushed_join.children[other_idx], null_producing_original);

    let pushed_topn = memo.groups[pushed_preserved_group]
        .logical_exprs
        .iter()
        .find(|expr| matches!(expr.op, Operator::LogicalTopN(_)))
        .expect("preserved side should be replaced with a pushed LogicalTopN");
    assert_eq!(pushed_topn.children, vec![preserved_original]);
    match &pushed_topn.op {
        Operator::LogicalTopN(topn) => {
            assert_eq!(topn.limit, Some(10));
            assert_eq!(topn.offset, Some(0));
            assert!(matches!(topn.phase, TopNPhase::Local { .. }));
            assert!(!topn.is_split);
        }
        other => panic!("expected pushed LogicalTopN, got {other:?}"),
    }
}

#[test]
fn left_outer_pushes_topn_to_left_preserved_side() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let item = sort_key(&mut memo, 1);
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let out = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1);
    assert_rewrite_pushes_preserved_side(&memo, &out[0], left, right, 0);
}

#[test]
fn right_outer_fails_closed_until_stream_projection_is_executable() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let join = join_group(&mut memo, JoinKind::RightOuter, left, right);
    let item = sort_key(&mut memo, 2);
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let out = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "right outer TopN pushdown must remain disabled until the preserved-side sort alias is executable across stream boundaries"
    );
}

#[test]
fn commuted_left_outer_alternative_does_not_reenable_right_outer_pushdown() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let join = join_group(&mut memo, JoinKind::RightOuter, left, right);
    let commuted_id = memo.next_expr_id();
    memo.groups[join].logical_exprs.push(MExpr {
        id: commuted_id,
        op: Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: None,
        }),
        children: vec![right, left],
    });
    let item = sort_key(&mut memo, 2);
    let topn_group = topn_group(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );
    let bindings = bind(
        &PushTopNThroughJoin.pattern(),
        &memo,
        topn_group,
        0,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(bindings.len(), 2);

    let rewrites = bindings
        .iter()
        .flat_map(|binding| {
            PushTopNThroughJoin
                .apply_bound(
                    binding,
                    &mut memo,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();

    assert!(
        rewrites.is_empty(),
        "the commuted LEFT OUTER alternative must not bypass the original RIGHT OUTER fail-closed guard"
    );
}

#[test]
fn rejects_inner_full_semi_anti_cross_joins() {
    for kind in [
        JoinKind::Inner,
        JoinKind::FullOuter,
        JoinKind::Cross,
        JoinKind::LeftSemi,
        JoinKind::RightSemi,
        JoinKind::LeftAnti,
        JoinKind::RightAnti,
        JoinKind::NullAwareLeftAnti,
    ] {
        let mut memo = Memo::new();
        let left = values_group(&mut memo, &[1]);
        let right = values_group(&mut memo, &[2]);
        let join = join_group(&mut memo, kind, left, right);
        let item = sort_key(&mut memo, 1);
        let topn = topn_with_key(
            &mut memo,
            item,
            Some(10),
            Some(0),
            TopNPhase::Final,
            false,
            join,
        );

        let out = PushTopNThroughJoin
            .apply(
                &topn,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();

        assert!(out.is_empty(), "{kind:?} must not push TopN through Join");
    }
}

#[test]
fn rejects_sort_key_from_null_producing_side() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let item = sort_key(&mut memo, 2);
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let out = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(out.is_empty());
}

#[test]
fn rejects_sort_key_spanning_both_sides() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let item = binary_sort_key(&mut memo, 1, 2);
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let out = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(out.is_empty());
}

#[test]
fn rejects_missing_limit_offset_or_split_topn() {
    let cases = [
        (None, Some(0), TopNPhase::Final, false),
        (Some(10), Some(1), TopNPhase::Final, false),
        (Some(10), Some(0), TopNPhase::Partial, false),
        (Some(10), Some(0), TopNPhase::Final, true),
    ];
    for (limit, offset, phase, is_split) in cases {
        let mut memo = Memo::new();
        let left = values_group(&mut memo, &[1]);
        let right = values_group(&mut memo, &[2]);
        let join = join_group(&mut memo, JoinKind::LeftOuter, left, right);
        let item = sort_key(&mut memo, 1);
        let topn = topn_with_key(&mut memo, item, limit, offset, phase, is_split, join);

        let out = PushTopNThroughJoin
            .apply(
                &topn,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();

        assert!(out.is_empty());
    }
}

#[test]
fn idempotency_guard_rejects_already_pushed_preserved_side_topn() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let join = join_group(&mut memo, JoinKind::LeftOuter, left, right);
    let item = sort_key(&mut memo, 1);
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let first = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(first.len(), 1);
    let first = first.into_iter().next().unwrap();
    let pushed_root = MExpr {
        id: memo.next_expr_id(),
        op: first.op,
        children: first.children,
    };

    let second = PushTopNThroughJoin
        .apply(
            &pushed_root,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(second.is_empty());
}

#[test]
fn stamps_props_when_reusing_existing_pushed_topn_group() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let item = sort_key(&mut memo, 1);
    let existing_pushed_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalTopN(TopNOp {
            items: vec![item.clone()],
            limit: Some(10),
            offset: Some(0),
            phase: TopNPhase::Local {
                required: ColumnIdSet::single(ColumnId(1)),
            },
            is_split: false,
            with_ties: false,
        }),
        children: vec![left],
    });
    assert!(memo.groups[existing_pushed_group].logical_props.is_none());
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let topn = topn_with_key(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );

    let out = PushTopNThroughJoin
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1);
    assert!(
        memo.groups[existing_pushed_group].logical_props.is_some(),
        "reused pushed TopN group must be stamped before implement()"
    );
    assert_rewrite_pushes_preserved_side(&memo, &out[0], left, right, 0);
}

#[test]
fn apply_bound_pushes_left_outer_topn() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let join = join_group(&mut memo, JoinKind::LeftOuter, left, right);
    let item = sort_key(&mut memo, 1);
    let topn_group = topn_group(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        join,
    );
    let bindings = bind(
        &PushTopNThroughJoin.pattern(),
        &memo,
        topn_group,
        0,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(bindings.len(), 1);

    let out = PushTopNThroughJoin
        .apply_bound(
            &bindings[0],
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1);
    assert_rewrite_pushes_preserved_side(&memo, &out[0], left, right, 0);
}

#[test]
fn explore_finds_join_pushdown_after_project_pushdown() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let join = join_group(&mut memo, JoinKind::LeftOuter, left, right);
    let project =
        project_passthrough_group(&mut memo, join, &[(1, 10, "score"), (2, 20, "payload")]);
    let item = sort_key(&mut memo, 10);
    let _root = topn_group(
        &mut memo,
        item,
        Some(10),
        Some(0),
        TopNPhase::Final,
        false,
        project,
    );

    crate::optimizer::explore(
        &mut memo,
        &crate::optimizer::cascades_rules::all_transformation_rules(),
        &crate::optimizer::options::OptimizerOptions::default_settings(),
        &crate::optimizer::OptimizerControl {
            request: crate::optimizer::test_optimizer_control(),
            deadline: Instant::now() + Duration::from_secs(5),
        },
        &crate::compiler::rule_statistics::RuleRecorder::default(),
    )
    .expect("explore should finish");

    let pushed = memo.groups.iter().any(|group| {
        group.logical_exprs.iter().any(|expr| {
            matches!(expr.op, Operator::LogicalJoin(_))
                && expr.children.first().is_some_and(|child| {
                    memo.groups[*child].logical_exprs.iter().any(|child_expr| {
                        matches!(child_expr.op, Operator::LogicalTopN(_))
                            && child_expr.children == vec![left]
                    })
                })
                && expr.children.get(1) == Some(&right)
        })
    });

    assert!(
        pushed,
        "explore should chain Project pushdown into Join preserved-side TopN pushdown"
    );
}

#[test]
fn project_then_join_pushdown_stays_hash_join_implementable() {
    let mut memo = Memo::new();
    memo.topn_workers = Some(3.);
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    memo.groups[left].logical_props = Some(LogicalProperties::new(
        vec![output_column(1, "score")],
        100_000.0,
    ));
    memo.groups[right].logical_props = Some(LogicalProperties::new(
        vec![output_column(2, "payload")],
        1_000.0,
    ));
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let project =
        project_passthrough_group(&mut memo, join, &[(1, 10, "score"), (2, 20, "payload")]);
    let item = sort_key(&mut memo, 10);
    let root = topn_group(
        &mut memo,
        item,
        Some(1),
        Some(0),
        TopNPhase::Final,
        false,
        project,
    );
    let options = crate::optimizer::options::OptimizerOptions::default_settings();
    let stats_input = OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty());

    crate::optimizer::explore(
        &mut memo,
        &crate::optimizer::cascades_rules::all_transformation_rules(),
        &options,
        &crate::optimizer::OptimizerControl {
            request: crate::optimizer::test_optimizer_control(),
            deadline: Instant::now() + Duration::from_secs(5),
        },
        &crate::compiler::rule_statistics::RuleRecorder::default(),
    )
    .expect("explore should finish");
    crate::optimizer::implement(
        &mut memo,
        &crate::optimizer::cascades_rules::all_implementation_rules(),
        &options,
        crate::optimizer::test_optimizer_control(),
        &crate::compiler::rule_statistics::RuleRecorder::default(),
    )
    .expect("implementation should finish");
    assert!(
        has_physical_hash_join_with_pushed_preserved_topn(&memo),
        "pushed join must stay hash-join implementable before post-explore stats derivation"
    );
    let local = memo
        .groups
        .iter()
        .find(|g| {
            g.logical_exprs.iter().any(|expr| {
                expr.children == [left]
                    && matches!(
                        &expr.op,
                        Operator::LogicalTopN(TopNOp {
                            phase: TopNPhase::Local { .. },
                            ..
                        })
                    )
            })
        })
        .unwrap()
        .logical_props
        .as_ref()
        .unwrap();
    assert_eq!(local.row_count, 3.);
    assert_eq!(
        local.grounded_rows,
        memo.groups[left]
            .logical_props
            .as_ref()
            .unwrap()
            .grounded_rows
    );
    crate::optimizer::stats::derive_group_statistics(
        &mut memo,
        &stats_input,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let required = PhysicalPropertySet::gather();
    let mut ctx = crate::optimizer::search::SearchContext::new_with_options_for_test(
        stats_input,
        options.cost_options.clone(),
    );
    let total_cost = ctx
        .optimize_group(&memo, root, &required)
        .expect("search should finish");
    assert!(
        total_cost.is_finite(),
        "search should keep a feasible plan after adding the pushed join alternative"
    );
}

fn checked_decimal_join_condition(
    memo: &mut Memo,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
) -> crate::optimizer::scalar::ScalarId {
    let equality = eq_condition(memo, 1, 2);
    let source = memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let cast = memo.scalars.intern(
        ScalarNode::Cast {
            cast_mode: Some(match policy {
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull => {
                    novarocks_scalar_types::TrinoCastMode::Try
                }
                novarocks_scalar_types::DecimalOverflowPolicy::ReportError => {
                    novarocks_scalar_types::TrinoCastMode::Explicit
                }
            }),
            child: source,
            target: DataType::Decimal128(2, 0),
            decimal_overflow_policy: policy,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(2, 0), true),
    );
    let checked = memo.scalars.intern(
        ScalarNode::IsNull {
            child: cast,
            negated: true,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );
    memo.scalars.intern(
        ScalarNode::BooleanConnective {
            left: equality,
            op: crate::common::BooleanOp::And,
            right: checked,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    )
}

#[test]
fn throwing_outer_join_condition_prevents_topn_input_reduction() {
    use novarocks_scalar_types::DecimalOverflowPolicy as Policy;
    for policy in [Policy::OutputNull, Policy::ReportError] {
        let mut memo = Memo::new();
        let left = values_group(&mut memo, &[1]);
        let right = values_group(&mut memo, &[2]);
        let condition = checked_decimal_join_condition(&mut memo, policy);
        let join =
            join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
        let item = sort_key(&mut memo, 1);
        let topn = topn_with_key(
            &mut memo,
            item,
            Some(10),
            Some(0),
            TopNPhase::Final,
            false,
            join,
        );
        let groups_before = memo.groups.len();
        let out = PushTopNThroughJoin
            .apply(
                &topn,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        if policy == Policy::ReportError {
            assert!(out.is_empty());
            assert_eq!(
                memo.groups.len(),
                groups_before,
                "rejected rule must not add pruned groups"
            );
        } else {
            assert_eq!(out.len(), 1);
            assert_rewrite_pushes_preserved_side(&memo, &out[0], left, right, 0);
        }
    }
}

#[test]
fn bound_outer_join_rule_preserves_throwing_condition_domain() {
    use novarocks_scalar_types::DecimalOverflowPolicy as Policy;
    for policy in [Policy::OutputNull, Policy::ReportError] {
        let mut memo = Memo::new();
        let left = values_group(&mut memo, &[1]);
        let right = values_group(&mut memo, &[2]);
        let condition = checked_decimal_join_condition(&mut memo, policy);
        let join =
            join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
        let item = sort_key(&mut memo, 1);
        let topn = topn_group(
            &mut memo,
            item,
            Some(10),
            Some(0),
            TopNPhase::Final,
            false,
            join,
        );
        let bindings = bind(
            &PushTopNThroughJoin.pattern(),
            &memo,
            topn,
            0,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(bindings.len(), 1);
        let groups_before = memo.groups.len();
        let out = PushTopNThroughJoin
            .apply_bound(
                &bindings[0],
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        if policy == Policy::ReportError {
            assert!(out.is_empty());
            assert_eq!(memo.groups.len(), groups_before);
        } else {
            assert_eq!(out.len(), 1);
            assert_rewrite_pushes_preserved_side(&memo, &out[0], left, right, 0);
        }
    }
}

#[test]
fn local_topn_tracks_an_on_alias_to_a_throwing_projection() {
    use crate::optimizer::cascades_rules::topn_compactness::PushTopNThroughProject;
    for required_by_join in [true, false] {
        let mut memo = Memo::new();
        let source = values_group(&mut memo, &[1, 3]);
        let projection =
            project_passthrough_group(&mut memo, source, &[(1, 10, "score"), (3, 30, "division")]);
        let numerator = sort_key(&mut memo, 1).expr;
        let divisor = sort_key(&mut memo, 3).expr;
        let division = memo.scalars.test_intern_operator(
            BinOp::Div,
            numerator,
            divisor,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        assert!(!memo.scalars.effects(division).can_share());
        let Operator::LogicalProject(project) = &mut memo.groups[projection].logical_exprs[0].op
        else {
            unreachable!()
        };
        project.items[1].expr = division;
        memo.groups[projection].logical_props = Some(LogicalProperties::new(
            vec![output_column(10, "score"), output_column(30, "division")],
            100.,
        ));
        let alias =
            project_passthrough_group(&mut memo, projection, &[(10, 11, "s"), (30, 31, "j")]);
        memo.groups[alias].logical_props = Some(LogicalProperties::new(
            vec![output_column(11, "s"), output_column(31, "j")],
            100.,
        ));
        let right = values_group(&mut memo, &[2]);
        let condition = eq_condition(&mut memo, if required_by_join { 31 } else { 11 }, 2);
        let join = join_group_with_condition(
            &mut memo,
            JoinKind::LeftOuter,
            alias,
            right,
            Some(condition),
        );
        let key = sort_key(&mut memo, 11);
        let request = topn_with_key(
            &mut memo,
            key,
            Some(2),
            Some(0),
            TopNPhase::Local {
                required: Default::default(),
            },
            false,
            join,
        );
        let control = crate::compiler::SqlCompileControl::unbounded();
        let pushed = PushTopNThroughJoin
            .apply(&request, &mut memo, &control)
            .unwrap();
        let joined = &memo.groups[pushed[0].children[0]].logical_exprs[0];
        let local = memo.groups[joined.children[0]].logical_exprs[0].clone();
        let first = PushTopNThroughProject
            .apply(&local, &mut memo, &control)
            .unwrap();
        let remapped = memo.groups[first[0].children[0]].logical_exprs[0].clone();
        let Operator::LogicalTopN(mapped) = &remapped.op else {
            panic!("missing local reduction")
        };
        assert_eq!(
            mapped.required_inputs(),
            ColumnIdSet::single(ColumnId(if required_by_join { 30 } else { 10 }))
        );
        let second = PushTopNThroughProject
            .apply(&remapped, &mut memo, &control)
            .unwrap();
        assert_eq!(second.is_empty(), required_by_join);
    }
}

#[test]
fn offset_union_candidates_can_continue_through_a_project_and_left_join() {
    use crate::optimizer::operator::UnionOp;
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1]);
    let right = values_group(&mut memo, &[2]);
    let condition = eq_condition(&mut memo, 1, 2);
    let join =
        join_group_with_condition(&mut memo, JoinKind::LeftOuter, left, right, Some(condition));
    let project = project_passthrough_group(&mut memo, join, &[(1, 10, "score")]);
    let other = values_group(&mut memo, &[20]);
    let union = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![output_column(30, "score")],
            child_output_columns: vec![
                vec![output_column(10, "score")],
                vec![output_column(20, "c20")],
            ],
        }),
        children: vec![project, other],
    });
    let item = sort_key(&mut memo, 30);
    let root = topn_group(
        &mut memo,
        item,
        Some(2),
        Some(1),
        TopNPhase::Final,
        false,
        union,
    );
    let control = crate::optimizer::test_optimizer_control();
    let input = OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty());
    crate::optimizer::stats::derive_group_statistics(&mut memo, &input, control).unwrap();
    let rules = crate::optimizer::cascades_rules::all_transformation_rules();
    let options = crate::optimizer::options::OptimizerOptions::default_settings();
    let recorder = crate::compiler::rule_statistics::RuleRecorder::default();
    crate::optimizer::explore(&mut memo, &rules, &options, control, &recorder).unwrap();
    let size = memo.groups.len();
    crate::optimizer::explore(&mut memo, &rules, &options, control, &recorder).unwrap();
    assert_eq!(memo.groups.len(), size);
    let root_forms = &memo.groups[root].logical_exprs;
    assert!(root_forms.iter().any(|expr| expr.children == [union]));
    assert!(root_forms.iter().any(|expr| {
        let Operator::LogicalTopN(op) = &expr.op else {
            return false;
        };
        op.phase == TopNPhase::Final
            && op.offset == Some(1)
            && !op.is_split
            && expr.children != [union]
    }));
    let expected = TopNPhase::Local {
        required: ColumnIdSet::single(ColumnId(1)),
    };
    assert!(
        memo.groups
            .iter()
            .flat_map(|group| &group.logical_exprs)
            .any(|expr| {
                let Operator::LogicalTopN(op) = &expr.op else {
                    return false;
                };
                expr.children == [left]
                    && op.limit == Some(3)
                    && op.offset == Some(0)
                    && op.phase == expected
            })
    );
}
