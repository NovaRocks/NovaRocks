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

//! Compare nested TopN windows before merging their limits and offsets.

use super::*;
use crate::analysis::{ExprKind, LiteralValue, ProjectItem, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::memo::{LogicalProperties, MExpr};
use crate::optimizer::operator::{ProjectOp, ScanOp, SortOp, TopNOp, TopNPhase, UnionOp, ValuesOp};
use crate::optimizer::rule::NewExpr;
use crate::planner::optimizer_bridge::scalar::{
    intern_exprs, intern_project_items, intern_sort_items, materialize_sort_key,
};
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;

fn col(id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: format!("c{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn sort_item(id: u32) -> SortItem {
    SortItem {
        expr: col(id),
        asc: true,
        nulls_first: false,
    }
}

fn literal_expr(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn scan_group(memo: &mut Memo) -> usize {
    let scan = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: "db".to_string(),
            table: TableDef {
                name: "t".to_string(),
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
        }),
        children: vec![],
    };
    let group = memo.new_group(scan);
    memo.groups[group].logical_props = Some(LogicalProperties::new(
        vec![output_column(1, "c1"), output_column(2, "c2")],
        0.0,
    ));
    group
}

fn output_column(id: u32, name: &str) -> crate::analysis::OutputColumn {
    output_column_with(id, name, DataType::Int64, true)
}

fn output_column_with(
    id: u32,
    name: &str,
    data_type: DataType,
    nullable: bool,
) -> crate::analysis::OutputColumn {
    crate::analysis::OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),

        is_internal: false,
    }
}

fn values_group(memo: &mut Memo, column_ids: &[u32]) -> usize {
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

fn union_group(memo: &mut Memo, all: bool, inputs: Vec<usize>) -> usize {
    union_group_with_outputs(memo, all, inputs, vec![output_column(1, "c1")])
}

fn union_group_with_outputs(
    memo: &mut Memo,
    all: bool,
    inputs: Vec<usize>,
    output_columns: Vec<crate::analysis::OutputColumn>,
) -> usize {
    let child_output_columns = inputs
        .iter()
        .map(|_| output_columns.clone())
        .collect::<Vec<_>>();
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all,
            output_columns,
            child_output_columns,
        }),
        children: inputs,
    })
}

fn topn_with_item(
    memo: &mut Memo,
    item: SortItem,
    limit: i64,
    offset: i64,
    phase: TopNPhase,
    is_split: bool,
    child_group: usize,
) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalTopN(TopNOp {
            items: intern_sort_items(
                &mut memo.scalars,
                &[item],
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            limit: Some(limit),
            offset: Some(offset),
            phase,
            is_split,
            with_ties: false,
        }),
        children: vec![child_group],
    }
}

fn topn(
    memo: &mut Memo,
    limit: i64,
    offset: i64,
    phase: TopNPhase,
    is_split: bool,
    child_group: usize,
) -> MExpr {
    topn_with_item(
        memo,
        sort_item(1),
        limit,
        offset,
        phase,
        is_split,
        child_group,
    )
}

fn topn_group(
    memo: &mut Memo,
    limit: i64,
    offset: i64,
    phase: TopNPhase,
    is_split: bool,
    child_group: usize,
) -> usize {
    let expr = topn(memo, limit, offset, phase, is_split, child_group);
    memo.new_group(expr)
}

fn topn_with_item_group(
    memo: &mut Memo,
    item: SortItem,
    limit: i64,
    offset: i64,
    phase: TopNPhase,
    is_split: bool,
    child_group: usize,
) -> usize {
    let expr = topn_with_item(memo, item, limit, offset, phase, is_split, child_group);
    memo.new_group(expr)
}

fn sort_with_items(memo: &mut Memo, items: Vec<SortItem>, child_group: usize) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: intern_sort_items(
                &mut memo.scalars,
                &items,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            analytic_partition_exprs: Vec::new(),
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![child_group],
    }
}

fn sort_group_with_items(memo: &mut Memo, items: Vec<SortItem>, child_group: usize) -> usize {
    let expr = sort_with_items(memo, items, child_group);
    memo.new_group(expr)
}

fn project_with_items(memo: &mut Memo, items: Vec<ProjectItem>, child_group: usize) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalProject(ProjectOp {
            items: intern_project_items(
                &mut memo.scalars,
                &items,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            output_qualifier: None,
        }),
        children: vec![child_group],
    }
}

fn project_group_with_items(memo: &mut Memo, items: Vec<ProjectItem>, child_group: usize) -> usize {
    let expr = project_with_items(memo, items, child_group);
    memo.new_group(expr)
}

fn project_item(expr: TypedExpr, output_id: u32, output_name: &str) -> ProjectItem {
    ProjectItem {
        expr,
        output_name: output_name.to_string(),
        output_column_id: ColumnId(output_id),
    }
}

fn project_pushdown_rule() -> Box<dyn Rule> {
    rule_by_name("PushTopNThroughProject")
}

fn rule_by_name(name: &str) -> Box<dyn Rule> {
    crate::optimizer::cascades_rules::all_transformation_rules()
        .into_iter()
        .find(|rule| rule.name() == name)
        .unwrap_or_else(|| panic!("{name} should be registered"))
}

fn add_new_expr_to_group(memo: &mut Memo, group_id: usize, new_expr: NewExpr) {
    memo.push_alternative(
        group_id,
        MExpr {
            id: memo.next_expr_id(),
            op: new_expr.op,
            children: new_expr.children,
        },
    );
}

fn assert_single_branch_topn(
    memo: &Memo,
    branch_group: usize,
    expected_child_group: usize,
    expected_limit: i64,
    expected_offset: i64,
    expected_sort_column_id: u32,
) {
    let branch_expr = memo.groups[branch_group]
        .logical_exprs
        .iter()
        .find(|expr| matches!(expr.op, Operator::LogicalTopN(_)))
        .expect("branch group should contain pushed LogicalTopN");
    assert_eq!(
        branch_expr.children,
        vec![expected_child_group],
        "branch TopN should point at the original UNION branch"
    );
    match &branch_expr.op {
        Operator::LogicalTopN(branch_topn) => {
            assert!(matches!(branch_topn.phase, TopNPhase::Local { .. }));
            assert_eq!(branch_topn.limit, Some(expected_limit));
            assert_eq!(branch_topn.offset, Some(expected_offset));
            assert_eq!(branch_topn.items.len(), 1);
            let item = materialize_sort_key(
                &memo.scalars,
                &branch_topn.items[0],
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            match &item.expr.kind {
                ExprKind::ColumnRef { column_id, .. } => {
                    assert_eq!(*column_id, ColumnId(expected_sort_column_id));
                }
                other => panic!("expected branch TopN ColumnRef sort item, got {other:?}"),
            }
        }
        other => panic!("expected branch LogicalTopN, got {other:?}"),
    }
}

fn analytic_sort_with_items(memo: &mut Memo, items: Vec<SortItem>, child_group: usize) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: intern_sort_items(
                &mut memo.scalars,
                &items,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            analytic_partition_exprs: intern_exprs(
                &mut memo.scalars,
                &[col(2)],
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap(),
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![child_group],
    }
}

fn analytic_sort_group_with_items(
    memo: &mut Memo,
    items: Vec<SortItem>,
    child_group: usize,
) -> usize {
    let expr = analytic_sort_with_items(memo, items, child_group);
    memo.new_group(expr)
}

fn partition_topn_sort(memo: &mut Memo, items: Vec<SortItem>, child_group: usize) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: intern_sort_items(
                &mut memo.scalars,
                &items,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            analytic_partition_exprs: intern_exprs(
                &mut memo.scalars,
                &[col(2)],
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap(),
            partition_limit: Some(2),
            topn_type: Some(crate::common::SqlTopNType::Rank),
        }),
        children: vec![child_group],
    }
}

fn partition_topn_sort_group(memo: &mut Memo, items: Vec<SortItem>, child_group: usize) -> usize {
    let expr = partition_topn_sort(memo, items, child_group);
    memo.new_group(expr)
}

#[test]
fn merges_consecutive_topn_when_inner_window_covers_outer() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 20, 0, TopNPhase::Final, false, scan_group);
    let outer = topn(&mut memo, 5, 10, TopNPhase::Final, false, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "expected one merged TopN alternative");
    match &out[0].op {
        Operator::LogicalTopN(topn) => {
            assert_eq!(topn.limit, Some(5));
            assert_eq!(topn.offset, Some(10));
            assert_eq!(topn.phase, TopNPhase::Final);
            assert!(!topn.is_split);
        }
        other => panic!("expected LogicalTopN, got {other:?}"),
    }
    assert_eq!(
        out[0].children,
        vec![scan_group],
        "merged TopN should bypass the inner TopN"
    );
}

#[test]
fn an_outer_topn_with_ties_merges_only_an_inner_topn_with_ties() {
    fn keep_ties(op: &mut Operator, with_ties: bool) {
        let Operator::LogicalTopN(topn) = op else {
            panic!("expected LogicalTopN, got {op:?}");
        };
        topn.with_ties = with_ties;
    }
    for (inner_ties, outer_ties, merges) in [
        (false, false, true),
        (true, false, true),
        (true, true, true),
        // The inner cut may have dropped rows equal to the outer boundary.
        (false, true, false),
    ] {
        let mut memo = Memo::new();
        let scan_group = scan_group(&mut memo);
        let inner_group = topn_group(&mut memo, 5, 0, TopNPhase::Final, false, scan_group);
        keep_ties(
            &mut memo.groups[inner_group].logical_exprs[0].op,
            inner_ties,
        );
        let mut outer = topn(&mut memo, 5, 0, TopNPhase::Final, false, inner_group);
        keep_ties(&mut outer.op, outer_ties);

        let out = MergeConsecutiveTopN
            .apply(
                &outer,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert_eq!(out.len(), usize::from(merges), "{inner_ties} {outer_ties}");
        if let [merged] = out.as_slice() {
            assert!(matches!(
                &merged.op,
                Operator::LogicalTopN(topn) if topn.with_ties == outer_ties
            ));
        }
    }
}

#[test]
fn does_not_merge_when_inner_window_is_too_small() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 12, 0, TopNPhase::Final, false, scan_group);
    let outer = topn(&mut memo, 5, 10, TopNPhase::Final, false, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "inner TopN that ends before the outer window must not be removed"
    );
}

#[test]
fn does_not_merge_when_inner_offset_is_non_zero() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 20, 3, TopNPhase::Final, false, scan_group);
    let outer = topn(&mut memo, 5, 10, TopNPhase::Final, false, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "inner offset must be preserved instead of dropping the inner TopN"
    );
}

#[test]
fn does_not_merge_split_final_over_partial_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 20, 0, TopNPhase::Partial, false, scan_group);
    let outer = topn(&mut memo, 5, 0, TopNPhase::Final, true, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "split final TopN must keep its partial TopN child"
    );
}

#[test]
fn does_not_merge_unsplit_final_over_partial_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 20, 0, TopNPhase::Partial, false, scan_group);
    let outer = topn(&mut memo, 5, 0, TopNPhase::Final, false, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "unsplit final TopN must not merge over partial TopN"
    );
}

#[test]
fn merges_when_child_equivalence_classes_prove_sort_keys_equivalent() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let mut props = LogicalProperties::new(vec![], 100.0);
    props
        .equivalence_classes
        .merge_pair(ColumnId(1), ColumnId(2));
    memo.groups[scan_group].logical_props = Some(props);
    let inner_group = topn_with_item_group(
        &mut memo,
        sort_item(2),
        20,
        0,
        TopNPhase::Final,
        false,
        scan_group,
    );
    let outer = topn(&mut memo, 5, 0, TopNPhase::Final, false, inner_group);

    let out = MergeConsecutiveTopN
        .apply(
            &outer,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "equivalent sort keys should allow merge");
    assert_eq!(out[0].children, vec![scan_group]);
}

#[test]
fn removes_plain_sort_under_matching_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let sort_group = sort_group_with_items(&mut memo, vec![sort_item(1)], scan_group);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, sort_group);

    let out = RemoveRedundantSortUnderTopN
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "matching plain Sort should be elided");
    match &out[0].op {
        Operator::LogicalTopN(rewritten) => {
            assert_eq!(rewritten.limit, Some(10));
            assert_eq!(rewritten.offset, Some(0));
            assert_eq!(rewritten.phase, TopNPhase::Final);
            assert!(!rewritten.is_split);
        }
        other => panic!("expected LogicalTopN, got {other:?}"),
    }
    assert_eq!(
        out[0].children,
        vec![scan_group],
        "rewritten TopN should bypass the redundant Sort"
    );
}

#[test]
fn does_not_remove_analytic_partition_sort_under_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let sort_group = analytic_sort_group_with_items(&mut memo, vec![sort_item(1)], scan_group);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, sort_group);

    let out = RemoveRedundantSortUnderTopN
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "analytic partition sort carries distribution semantics and must not be elided"
    );
}

#[test]
fn does_not_remove_partition_topn_sort_under_topn() {
    // Regression: a Sort with partition_limit=Some(k) / topn_type=Some(Rank) is a
    // partition-topn Sort set by RankingWindowPredicatePushdown.
    // RemoveRedundantSortUnderTopN is already guarded by
    //   `if !sort.analytic_partition_exprs.is_empty() { continue; }`
    // (topn_compactness.rs line 235), which fires here because such a Sort always
    // has non-empty analytic_partition_exprs.  This test locks that invariant
    // explicitly: the partition_limit / topn_type fields must survive untouched.
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let sort_group = partition_topn_sort_group(&mut memo, vec![sort_item(1)], scan_group);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, sort_group);

    let out = RemoveRedundantSortUnderTopN
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "partition-topn Sort (partition_limit.is_some()) must not be elided by RemoveRedundantSortUnderTopN"
    );
    // Confirm the Sort operator in the memo still carries partition_limit/topn_type.
    let sort_expr = &memo.groups[sort_group].logical_exprs[0];
    match &sort_expr.op {
        Operator::LogicalSort(s) => {
            assert_eq!(
                s.partition_limit,
                Some(2),
                "partition_limit must be preserved"
            );
            assert!(s.topn_type.is_some(), "topn_type must be preserved");
        }
        other => panic!("expected LogicalSort in sort_group, got {other:?}"),
    }
}

#[test]
fn does_not_remove_sort_when_ordering_does_not_cover_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let sort_group = sort_group_with_items(&mut memo, vec![sort_item(2)], scan_group);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, sort_group);

    let out = RemoveRedundantSortUnderTopN
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "Sort ordering must cover TopN ordering before the Sort can be elided"
    );
}

#[test]
fn project_pushdown_rejects_an_alias_with_different_nullability() {
    let mut memo = Memo::new();
    let scan = scan_group(&mut memo);
    let project =
        project_group_with_items(&mut memo, vec![project_item(col(1), 10, "alias")], scan);
    let mut item = sort_item(10);
    item.expr.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false);
    let request = topn_with_item(&mut memo, item, 2, 0, TopNPhase::Final, false, project);
    let out = project_pushdown_rule()
        .apply(
            &request,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(out.is_empty());
}

#[test]
fn project_pushdown_remaps_column_ref_sort_keys() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let project_items = vec![
        project_item(col(1), 10, "alias_c1"),
        project_item(col(2), 20, "alias_c2"),
    ];
    let project_group = project_group_with_items(&mut memo, project_items.clone(), scan_group);
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        7,
        2,
        TopNPhase::Final,
        false,
        project_group,
    );

    let out = project_pushdown_rule()
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "project alias should allow TopN pushdown");
    match &out[0].op {
        Operator::LogicalProject(project) => {
            assert_eq!(project.items.len(), project_items.len());
            assert_eq!(project.items[0].output_column_id, ColumnId(10));
        }
        other => panic!("expected LogicalProject, got {other:?}"),
    }
    let pushed_group = out[0].children[0];
    let pushed_expr = memo.groups[pushed_group]
        .logical_exprs
        .first()
        .expect("pushed TopN group should contain a logical expression");
    assert_eq!(
        pushed_expr.children,
        vec![scan_group],
        "pushed TopN should point at the original Project child"
    );
    match &pushed_expr.op {
        Operator::LogicalTopN(pushed) => {
            assert_eq!(pushed.limit, Some(7));
            assert_eq!(pushed.offset, Some(2));
            assert_eq!(pushed.phase, TopNPhase::Final);
            assert!(!pushed.is_split);
            assert_eq!(pushed.items.len(), 1);
            let item = materialize_sort_key(
                &memo.scalars,
                &pushed.items[0],
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            match &item.expr.kind {
                ExprKind::ColumnRef { column_id, .. } => {
                    assert_eq!(*column_id, ColumnId(1));
                }
                other => panic!("expected remapped ColumnRef sort key, got {other:?}"),
            }
        }
        other => panic!("expected pushed LogicalTopN, got {other:?}"),
    }
}

#[test]
fn project_pushdown_reuses_existing_pushed_topn_group() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(col(1), 10, "alias_c1")],
        scan_group,
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        7,
        0,
        TopNPhase::Final,
        false,
        project_group,
    );
    let rule = project_pushdown_rule();

    let first = rule
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(first.len(), 1, "first apply should push TopN");
    let first_pushed_group = first[0].children[0];
    let group_count_after_first = memo.groups.len();

    let second = rule
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(
        second.len(),
        1,
        "second apply should still return the candidate"
    );
    assert_eq!(
        second[0].children[0], first_pushed_group,
        "second apply should reuse the existing pushed TopN group"
    );
    assert_eq!(
        memo.groups.len(),
        group_count_after_first,
        "second apply must not create another equivalent pushed TopN group"
    );
}

#[test]
fn project_pushdown_merge_survives_physical_implementation_dedup() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let inner_group = topn_group(&mut memo, 3, 0, TopNPhase::Final, false, scan_group);
    memo.groups[inner_group].logical_props = memo.groups[scan_group].logical_props.clone();
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(col(1), 10, "alias_c1")],
        inner_group,
    );
    let outer_group = topn_with_item_group(
        &mut memo,
        sort_item(10),
        2,
        0,
        TopNPhase::Final,
        false,
        project_group,
    );

    let outer_expr = memo.groups[outer_group].logical_exprs[0].clone();
    let pushed = project_pushdown_rule()
        .apply(
            &outer_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(
        pushed.len(),
        1,
        "project pushdown should expose nested TopN"
    );
    let pushed_group = pushed[0].children[0];
    add_new_expr_to_group(&mut memo, outer_group, pushed.into_iter().next().unwrap());

    let pushed_expr = memo.groups[pushed_group].logical_exprs[0].clone();
    let merged = MergeConsecutiveTopN
        .apply(
            &pushed_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(merged.len(), 1, "exposed adjacent TopNs should merge");
    add_new_expr_to_group(&mut memo, pushed_group, merged.into_iter().next().unwrap());

    crate::optimizer::implement(
        &mut memo,
        &crate::optimizer::cascades_rules::all_implementation_rules(),
        &crate::optimizer::options::OptimizerOptions::default_settings(),
        crate::optimizer::test_optimizer_control(),
        &crate::compiler::rule_statistics::RuleRecorder::default(),
    )
    .expect("implementation should finish");

    assert!(
        memo.groups[pushed_group]
            .physical_exprs
            .iter()
            .any(|expr| matches!(expr.op, Operator::PhysicalTopN(_))
                && expr.children == vec![scan_group]),
        "implementation must keep the merged TopN alternative that bypasses the inner TopN"
    );
}

#[test]
fn project_pushdown_rejects_computed_sort_keys() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(literal_expr(42), 10, "computed")],
        scan_group,
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        7,
        0,
        TopNPhase::Final,
        false,
        project_group,
    );

    let out = project_pushdown_rule()
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "computed Project expressions must fail closed"
    );
}

#[test]
fn project_pushdown_rejects_source_slot_missing_from_child() {
    let mut memo = Memo::new();
    let child_group = values_group(&mut memo, &[30]);
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(col(29), 29, "merged_key")],
        child_group,
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(29),
        7,
        0,
        TopNPhase::Final,
        false,
        project_group,
    );

    let out = project_pushdown_rule()
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "TopN must not move below a Project when its source slot is not produced by the child"
    );
}

#[test]
fn project_pushdown_fails_closed_for_partial_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(col(1), 10, "alias_c1")],
        scan_group,
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        7,
        0,
        TopNPhase::Partial,
        false,
        project_group,
    );

    let out = project_pushdown_rule()
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "Project pushdown must not move PARTIAL TopN away from split-final shape"
    );
}

#[test]
fn project_pushdown_fails_closed_for_split_final_topn() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let project_group = project_group_with_items(
        &mut memo,
        vec![project_item(col(1), 10, "alias_c1")],
        scan_group,
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        7,
        0,
        TopNPhase::Final,
        true,
        project_group,
    );

    let out = project_pushdown_rule()
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "Project pushdown must not wrap an already split-final TopN"
    );
}

#[test]
fn scan_pushdown_fails_closed_with_default_capability() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, scan_group);

    let out = PushTopNIntoScan
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "default scan capability must not produce TopN pushdown candidates"
    );
}

#[test]
fn setop_pushdown_fails_closed_for_union_distinct() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, false, vec![left_group, right_group]);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, union_group);

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "set-op TopN pushdown must fail closed for UNION DISTINCT"
    );
}

#[test]
fn setop_pushdown_adds_branch_topn_for_union_all_and_keeps_final_topn() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, false, union_group);
    let rule = rule_by_name("PushTopNThroughSetOp");

    let first = rule
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(first.len(), 1, "UNION ALL should allow branch pruning");
    match &first[0].op {
        Operator::LogicalTopN(final_topn) => {
            assert_eq!(final_topn.limit, Some(10));
            assert_eq!(final_topn.offset, Some(0));
        }
        other => panic!("expected final LogicalTopN, got {other:?}"),
    }
    assert_eq!(
        first[0].children.len(),
        1,
        "final TopN must have the pushed UNION as its child"
    );
    let pushed_union_group = first[0].children[0];
    assert_ne!(
        pushed_union_group, union_group,
        "final TopN should wrap the pushed UNION, not the original UNION"
    );
    let pushed_union_expr = memo.groups[pushed_union_group]
        .logical_exprs
        .first()
        .expect("pushed union group should contain a logical expression");
    match &pushed_union_expr.op {
        Operator::LogicalUnion(pushed_union) => {
            assert!(pushed_union.all, "pushed UNION must preserve UNION ALL");
        }
        other => panic!("expected pushed LogicalUnion, got {other:?}"),
    }
    assert_eq!(
        pushed_union_expr.children.len(),
        2,
        "pushed UNION should keep both branches"
    );
    assert_single_branch_topn(&memo, pushed_union_expr.children[0], left_group, 10, 0, 1);
    assert_single_branch_topn(&memo, pushed_union_expr.children[1], right_group, 10, 0, 1);

    let group_count_after_first = memo.groups.len();
    let second = rule
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(
        second.len(),
        1,
        "repeated apply should still produce one candidate"
    );
    assert_eq!(
        second[0].children[0], pushed_union_group,
        "repeated apply should reuse the pushed UNION group"
    );
    assert_eq!(
        memo.groups.len(),
        group_count_after_first,
        "repeated apply must not create duplicate branch TopN or UNION groups"
    );
}

#[test]
fn setop_pushdown_uses_branch_window_for_offset() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn(&mut memo, 2, 3, TopNPhase::Final, false, union_group);

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "UNION ALL should allow offset-safe pruning");
    match &out[0].op {
        Operator::LogicalTopN(final_topn) => {
            assert_eq!(final_topn.limit, Some(2));
            assert_eq!(final_topn.offset, Some(3));
        }
        other => panic!("expected final LogicalTopN, got {other:?}"),
    }
    let pushed_union_group = out[0].children[0];
    let pushed_union_expr = memo.groups[pushed_union_group]
        .logical_exprs
        .first()
        .expect("pushed union group should contain a logical expression");
    assert_single_branch_topn(&memo, pushed_union_expr.children[0], left_group, 5, 0, 1);
    assert_single_branch_topn(&memo, pushed_union_expr.children[1], right_group, 5, 0, 1);
}

#[test]
fn setop_pushdown_preserves_permuted_keys_and_tie_breakers_per_branch() {
    let mut memo = Memo::new();
    let left = values_group(&mut memo, &[1, 2]);
    let right = values_group(&mut memo, &[4, 3]);
    let union = union_group_with_outputs(
        &mut memo,
        true,
        vec![left, right],
        vec![output_column(10, "score"), output_column(11, "id")],
    );
    let mut topn = topn_with_item(
        &mut memo,
        sort_item(10),
        2,
        1,
        TopNPhase::Final,
        false,
        union,
    );
    let Operator::LogicalTopN(request) = &mut topn.op else {
        unreachable!()
    };
    // Equal scores need the same second key on each side, even when
    // the right projection reads its source columns in reverse order.
    request.items = intern_sort_items(
        &mut memo.scalars,
        &[
            SortItem {
                asc: false,
                ..sort_item(10)
            },
            SortItem {
                nulls_first: true,
                ..sort_item(11)
            },
        ],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let Operator::LogicalTopN(final_topn) = &out[0].op else {
        unreachable!()
    };
    assert_eq!((final_topn.limit, final_topn.offset), (Some(2), Some(1)));
    let branches = &memo.groups[out[0].children[0]].logical_exprs[0].children;
    assert_eq!(branches.len(), 2);
    for (&group, expected) in branches.iter().zip([[1, 2], [4, 3]]) {
        let Operator::LogicalTopN(branch) = &memo.groups[group].logical_exprs[0].op else {
            panic!("expected branch TopN")
        };
        assert_eq!((branch.limit, branch.offset), (Some(3), Some(0)));
        assert_eq!(branch.items.len(), 2);
        for ((item, id), order) in branch
            .items
            .iter()
            .zip(expected)
            .zip([(false, false), (true, true)])
        {
            assert_eq!(
                scalar_expr_to_column_id(&memo.scalars, item.expr),
                Some(ColumnId(id))
            );
            assert_eq!((item.asc, item.nulls_first), order);
        }
    }
}

#[test]
fn setop_pushdown_remaps_union_output_sort_key_to_branch_outputs() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[2]);
    memo.groups[left_group].logical_props = Some(LogicalProperties::new(
        vec![output_column(1, "left_c")],
        10.0,
    ));
    memo.groups[right_group].logical_props = Some(LogicalProperties::new(
        vec![output_column(2, "right_c")],
        10.0,
    ));
    let union_group = union_group_with_outputs(
        &mut memo,
        true,
        vec![left_group, right_group],
        vec![output_column(10, "union_c")],
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(
        out.len(),
        1,
        "UNION ALL should remap parent output sort key into branch output keys"
    );
    let pushed_union_group = out[0].children[0];
    let pushed_union_expr = memo.groups[pushed_union_group]
        .logical_exprs
        .first()
        .expect("pushed union group should contain a logical expression");
    assert_single_branch_topn(&memo, pushed_union_expr.children[0], left_group, 10, 0, 1);
    assert_single_branch_topn(&memo, pushed_union_expr.children[1], right_group, 10, 0, 2);
}

#[test]
fn setop_pushdown_fails_closed_for_non_column_ref_sort_item() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn_with_item(
        &mut memo,
        SortItem {
            expr: literal_expr(1),
            asc: true,
            nulls_first: false,
        },
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "UNION ALL TopN pushdown must fail closed for non-ColumnRef sort items"
    );
}

#[test]
fn setop_pushdown_fails_closed_when_sort_column_is_not_union_output() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[2]);
    let union_group = union_group_with_outputs(
        &mut memo,
        true,
        vec![left_group, right_group],
        vec![output_column(10, "union_c")],
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(99),
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "UNION ALL TopN pushdown must fail closed when sort key is not a UNION output"
    );
}

#[test]
fn setop_pushdown_fails_closed_when_branch_lacks_output_position() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1, 3]);
    let right_group = values_group(&mut memo, &[2]);
    let union_group = union_group_with_outputs(
        &mut memo,
        true,
        vec![left_group, right_group],
        vec![output_column(10, "union_c1"), output_column(11, "union_c2")],
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(11),
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "UNION ALL TopN pushdown must fail closed when any branch lacks the mapped position"
    );
}

#[test]
fn setop_pushdown_fails_closed_when_branch_output_type_mismatches_union_output() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[2]);
    memo.groups[right_group].logical_props = Some(LogicalProperties::new(
        vec![output_column_with(2, "right_c", DataType::Utf8, true)],
        10.0,
    ));
    let union_group = union_group_with_outputs(
        &mut memo,
        true,
        vec![left_group, right_group],
        vec![output_column(10, "union_c")],
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "UNION ALL TopN pushdown must fail closed on branch output type mismatch"
    );
}

#[test]
fn setop_pushdown_fails_closed_when_branch_output_nullability_mismatches_union_output() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[2]);
    memo.groups[right_group].logical_props = Some(LogicalProperties::new(
        vec![output_column_with(2, "right_c", DataType::Int64, false)],
        10.0,
    ));
    let union_group = union_group_with_outputs(
        &mut memo,
        true,
        vec![left_group, right_group],
        vec![output_column(10, "union_c")],
    );
    let topn = topn_with_item(
        &mut memo,
        sort_item(10),
        10,
        0,
        TopNPhase::Final,
        false,
        union_group,
    );

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "UNION ALL TopN pushdown must fail closed on branch output nullability mismatch"
    );
}

#[test]
fn setop_pushdown_is_idempotent_after_candidate_is_added_to_group() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn_group = topn_group(&mut memo, 10, 0, TopNPhase::Final, false, union_group);
    let topn_expr = memo.groups[topn_group].logical_exprs[0].clone();
    let rule = rule_by_name("PushTopNThroughSetOp");

    let mut first = rule
        .apply(
            &topn_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(first.len(), 1, "first apply should produce branch pruning");
    add_new_expr_to_group(&mut memo, topn_group, first.pop().unwrap());
    let pushed_expr = memo.groups[topn_group]
        .logical_exprs
        .last()
        .expect("candidate should be added back to the original group")
        .clone();
    let group_count_after_add = memo.groups.len();

    let second = rule
        .apply(
            &pushed_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        second.is_empty(),
        "already-pushed UNION ALL branch pruning must not chain"
    );
    assert_eq!(
        memo.groups.len(),
        group_count_after_add,
        "idempotent apply must not create additional memo groups"
    );
}

#[test]
fn setop_pushdown_fails_closed_for_partial_topn() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Partial, false, union_group);

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "set-op TopN pruning only supports unsplit final TopN"
    );
}

#[test]
fn setop_pushdown_fails_closed_for_split_topn() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn(&mut memo, 10, 0, TopNPhase::Final, true, union_group);

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "set-op TopN pruning only supports unsplit final TopN"
    );
}

#[test]
fn setop_pushdown_fails_closed_when_branch_window_overflows() {
    let mut memo = Memo::new();
    let left_group = values_group(&mut memo, &[1]);
    let right_group = values_group(&mut memo, &[1]);
    let union_group = union_group(&mut memo, true, vec![left_group, right_group]);
    let topn = topn(&mut memo, 1, i64::MAX, TopNPhase::Final, false, union_group);

    let out = rule_by_name("PushTopNThroughSetOp")
        .apply(
            &topn,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert!(
        out.is_empty(),
        "branch pruning must fail closed when offset + limit overflows"
    );
}

mod exact_type;

#[test]
fn local_union_maps_predicate_inputs_by_position_and_reuses_only_equal_demands() {
    let mut memo = Memo::new();
    let a = values_group(&mut memo, &[11, 12]);
    let b = values_group(&mut memo, &[21, 22]);
    let union = union_group_with_outputs(
        &mut memo,
        true,
        vec![a, b],
        vec![output_column(1, "s"), output_column(2, "j")],
    );
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut groups = vec![];
    for demand in [2, 1, 2] {
        let op = topn(
            &mut memo,
            7,
            0,
            TopNPhase::Local {
                required: ColumnIdSet::single(ColumnId(demand)),
            },
            false,
            union,
        );
        let result = PushTopNThroughSetOp
            .apply(&op, &mut memo, &control)
            .unwrap();
        let union_id = result[0].children[0];
        groups.push(union_id);
        let union = &memo.groups[union_id].logical_exprs[0];
        for (branch, base) in union.children.iter().zip([10, 20]) {
            let Operator::LogicalTopN(local) = &memo.groups[*branch].logical_exprs[0].op else {
                panic!("missing branch TopN")
            };
            assert_eq!(
                local.required_inputs(),
                ColumnIdSet::single(ColumnId(base + demand))
            );
        }
    }
    assert_ne!(groups[0], groups[1]);
    assert_eq!(groups[0], groups[2]);
}

#[test]
fn an_internal_assertion_is_required_even_without_a_visible_consumer() {
    use crate::optimizer::join_graph::fixtures::{column, compare, int};
    use crate::optimizer::rewrite::rules::subquery::assert_scalar_subquery;
    let mut memo = Memo::new();
    let input = values_group(&mut memo, &[1]);
    let project =
        project_group_with_items(&mut memo, vec![project_item(col(1), 10, "score")], input);
    let score = column(&mut memo.scalars, 1);
    let one = int(&mut memo.scalars, 1);
    let condition = compare(&mut memo.scalars, crate::common::BinOp::Le, score, one);
    let catalog = sql_catalog![System].snapshot();
    let control = crate::optimizer::test_optimizer_control();
    let assertion = assert_scalar_subquery(
        catalog.as_ref(),
        &mut memo.scalars,
        condition,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        control,
    )
    .unwrap();
    let Operator::LogicalProject(projection) = &mut memo.groups[project].logical_exprs[0].op else {
        unreachable!()
    };
    projection
        .items
        .push(crate::optimizer::operator::ScalarProjectItem {
            expr: assertion,
            output_name: "internal".to_owned(),
            output_column_id: ColumnId(11),
            expr_display: None,
        });
    for phase in [
        TopNPhase::Final,
        TopNPhase::Local {
            required: Default::default(),
        },
    ] {
        let request = topn_with_item(&mut memo, sort_item(10), 2, 0, phase, false, project);
        assert!(
            PushTopNThroughProject
                .apply(&request, &mut memo, control)
                .unwrap()
                .is_empty()
        );
    }
}
