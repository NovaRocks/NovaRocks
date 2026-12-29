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

use crate::common::OutputColumn;
use crate::optimizer::binder::Binding;
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{Operator, ProjectOp, SortOp, TopNOp, TopNPhase, UnionOp};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::property::ColumnIdSet;
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{ColumnDisplay, ScalarArena, ScalarNode, SortKey as ScalarSortKey};
use crate::optimizer::topn_proof::{
    ScanTopNCapability, TopNWindow, default_scan_topn_capability, ordering_covers,
    remap_sort_keys_through_project, scalar_expr_to_column_id, sort_keys_equivalent,
    sort_keys_to_keys,
};

pub(crate) struct MergeConsecutiveTopN;

impl Rule for MergeConsecutiveTopN {
    fn name(&self) -> &str {
        "MergeConsecutiveTopN"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        Ok(merge_consecutive_topn(expr, memo))
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::TopN,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        // interior 0 = outer TopN, interior 1 = inner TopN.
        let Operator::LogicalTopN(outer) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        let Operator::LogicalTopN(inner) = binding.op(memo, 1).clone() else {
            return Ok(vec![]);
        };
        // The inner TopN's child group (its only child).
        let inner_child_group_id = binding.children(1)[0];
        Ok(merge_one_topn(&outer, &inner, inner_child_group_id, memo))
    }
}

pub(crate) struct RemoveRedundantSortUnderTopN;

impl Rule for RemoveRedundantSortUnderTopN {
    fn name(&self) -> &str {
        "RemoveRedundantSortUnderTopN"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        Ok(remove_redundant_sort_under_topn(expr, memo))
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Sort,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        // interior 0 = TopN, interior 1 = Sort.
        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        let Operator::LogicalSort(sort) = binding.op(memo, 1).clone() else {
            return Ok(vec![]);
        };
        // The Sort's group is the TopN's only child; its equivalence_classes
        // decide whether the Sort's ordering covers the TopN's.
        let sort_group_id = binding.children(0)[0];
        // The Sort's children become the rewritten TopN's children.
        let sort_children = binding.children(1).to_vec();
        Ok(remove_one_sort(
            &topn,
            &sort,
            sort_group_id,
            &sort_children,
            memo,
        ))
    }
}

pub(crate) struct PushTopNThroughProject;

impl Rule for PushTopNThroughProject {
    fn name(&self) -> &str {
        "PushTopNThroughProject"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        push_topn_through_project(expr, memo, control)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Project,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        // interior 0 = TopN, interior 1 = Project.
        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        let Operator::LogicalProject(project) = binding.op(memo, 1).clone() else {
            return Ok(vec![]);
        };
        // The Project's child group (its only child).
        let project_children = binding.children(1).to_vec();
        push_one_project(&topn, &project, &project_children, memo, control)
    }
}

pub(crate) struct PushTopNIntoScan;

impl Rule for PushTopNIntoScan {
    fn name(&self) -> &str {
        "PushTopNIntoScan"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        Ok(push_topn_into_scan(expr, memo))
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Scan,
                children: vec![],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        // interior 0 = TopN; interior 1 = Scan (a 0-child leaf op). The binder
        // yields one binding per Scan alternative in the child group; each
        // produces an IDENTICAL re-emit, absorbed by explore()'s dedup.
        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        // Re-emit the TopN over its ORIGINAL child group (the scan group).
        let topn_children = binding.children(0).to_vec();
        Ok(push_one_scan(&topn, &topn_children))
    }
}

pub(crate) struct PushTopNThroughSetOp;

impl Rule for PushTopNThroughSetOp {
    fn name(&self) -> &str {
        stringify!(PushTopNThroughSetOp)
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        push_topn_through_setop(expr, memo, control)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Union,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        // interior 0 = TopN, interior 1 = Union. The Union's `MultiLeaf` tail
        // captures ALL branch groups.
        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        let Operator::LogicalUnion(union) = binding.op(memo, 1).clone() else {
            return Ok(vec![]);
        };
        let union_children = binding.children(1).to_vec();
        push_one_setop(&topn, &union, &union_children, memo, control)
    }
}

fn merge_consecutive_topn(expr: &MExpr, memo: &Memo) -> Vec<NewExpr> {
    let Operator::LogicalTopN(outer) = &expr.op else {
        return vec![];
    };
    if expr.children.len() != 1 {
        return vec![];
    }

    let child_group_id = expr.children[0];
    let Some(child_group) = memo.groups.get(child_group_id) else {
        return vec![];
    };

    let mut results = Vec::new();
    for child_expr in child_group.logical_exprs.iter() {
        let Operator::LogicalTopN(inner) = &child_expr.op else {
            continue;
        };
        if child_expr.children.len() != 1 {
            continue;
        }
        let inner_child_group_id = child_expr.children[0];
        results.extend(merge_one_topn(outer, inner, inner_child_group_id, memo));
    }
    results
}

/// Per-child core for `MergeConsecutiveTopN`: try to merge one outer/inner
/// `LogicalTopN` pair, where `inner_child_group_id` is the inner TopN's single
/// child group (its `equivalence_classes` decide sort-key equivalence). Shared
/// by the legacy loop and the declarative `apply_bound`.
fn merge_one_topn(
    outer: &TopNOp,
    inner: &TopNOp,
    inner_child_group_id: GroupId,
    memo: &Memo,
) -> Vec<NewExpr> {
    if !topn_phase_can_merge(outer, inner) {
        return vec![];
    }
    if inner.offset.unwrap_or(0) != 0 {
        return vec![];
    }
    // An exact inner cut may already have dropped peers of the outer boundary.
    if outer.with_ties && !inner.with_ties {
        return vec![];
    }
    let Some(outer_window) = TopNWindow::from_limit_offset(outer.limit, outer.offset) else {
        return vec![];
    };
    let Some(inner_window) = TopNWindow::from_limit_offset(inner.limit, inner.offset) else {
        return vec![];
    };
    if !inner_window.covers(outer_window) {
        return vec![];
    }

    let Some(outer_keys) = sort_keys_to_keys(&memo.scalars, &outer.items) else {
        return vec![];
    };
    let Some(inner_keys) = sort_keys_to_keys(&memo.scalars, &inner.items) else {
        return vec![];
    };
    let equivalences = memo
        .groups
        .get(inner_child_group_id)
        .and_then(|group| group.logical_props.as_ref())
        .map(|props| &props.equivalence_classes);
    if !sort_keys_equivalent(&outer_keys, &inner_keys, equivalences) {
        return vec![];
    }

    vec![NewExpr {
        op: Operator::LogicalTopN(outer.clone()),
        children: vec![inner_child_group_id],
    }]
}

fn remove_redundant_sort_under_topn(expr: &MExpr, memo: &Memo) -> Vec<NewExpr> {
    let Operator::LogicalTopN(topn) = &expr.op else {
        return vec![];
    };
    if expr.children.len() != 1 {
        return vec![];
    }
    let sort_group_id = expr.children[0];
    let Some(child_group) = memo.groups.get(sort_group_id) else {
        return vec![];
    };

    let mut results = Vec::new();
    for child_expr in child_group.logical_exprs.iter() {
        let Operator::LogicalSort(sort) = &child_expr.op else {
            continue;
        };
        if child_expr.children.len() != 1 {
            continue;
        }
        results.extend(remove_one_sort(
            topn,
            sort,
            sort_group_id,
            &child_expr.children,
            memo,
        ));
    }
    results
}

/// Per-child core for `RemoveRedundantSortUnderTopN`: elide one redundant
/// `LogicalSort` under a `LogicalTopN`, reading `equivalence_classes` from the
/// Sort's group (`sort_group_id`, the TopN's only child) and re-parenting the
/// TopN onto the Sort's children. Shared by the legacy loop and `apply_bound`.
fn remove_one_sort(
    topn: &TopNOp,
    sort: &SortOp,
    sort_group_id: GroupId,
    sort_children: &[GroupId],
    memo: &Memo,
) -> Vec<NewExpr> {
    if !sort.analytic_partition_exprs.is_empty() {
        return vec![];
    }
    let Some(topn_keys) = sort_keys_to_keys(&memo.scalars, &topn.items) else {
        return vec![];
    };
    let Some(sort_keys) = sort_keys_to_keys(&memo.scalars, &sort.items) else {
        return vec![];
    };
    let equivalences = memo
        .groups
        .get(sort_group_id)
        .and_then(|group| group.logical_props.as_ref())
        .map(|props| &props.equivalence_classes);
    if !ordering_covers(&sort_keys, &topn_keys, equivalences) {
        return vec![];
    }

    vec![NewExpr {
        op: Operator::LogicalTopN(topn.clone()),
        children: sort_children.to_vec(),
    }]
}

fn push_topn_through_project(
    expr: &MExpr,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    let Operator::LogicalTopN(topn) = &expr.op else {
        return Ok(vec![]);
    };
    // Split TopN codegen expects the final TopN to read directly from its partial root.
    if topn.phase != TopNPhase::Final || topn.is_split {
        return Ok(vec![]);
    }
    if expr.children.len() != 1 {
        return Ok(vec![]);
    }
    let Some(project_group) = memo.groups.get(expr.children[0]).cloned() else {
        return Ok(vec![]);
    };

    let mut results = Vec::new();
    for project_expr in project_group.logical_exprs.iter() {
        let Operator::LogicalProject(project) = &project_expr.op else {
            continue;
        };
        if project_expr.children.len() != 1 {
            continue;
        }
        // Clone the Project op + its children out before borrowing `&mut memo`.
        let project = project.clone();
        let project_children = project_expr.children.clone();
        results.extend(push_one_project(
            topn,
            &project,
            &project_children,
            memo,
            control,
        )?);
    }
    Ok(results)
}

/// Per-child core for `PushTopNThroughProject`: push one `LogicalTopN` below a
/// `LogicalProject` by remapping the sort keys through the projection (fail
/// closed) and minting/reusing the pushed-TopN group over the Project's
/// children. Shared by the legacy loop and `apply_bound`. The phase/split gate
/// is enforced by the callers' `push_topn_through_project` entry guard, so it
/// is re-checked here to keep `apply_bound` correct on its own.
fn push_one_project(
    topn: &TopNOp,
    project: &ProjectOp,
    project_children: &[GroupId],
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    // Split TopN codegen expects the final TopN to read directly from its
    // partial root.
    if topn.phase != TopNPhase::Final || topn.is_split {
        return Ok(vec![]);
    }
    let Some(&project_child) = project_children.first() else {
        return Ok(vec![]);
    };
    let Some(child_props) = memo
        .groups
        .get(project_child)
        .and_then(|group| group.logical_props.as_ref())
    else {
        return Ok(vec![]);
    };
    let source_columns = ColumnIdSet::from_columns(
        child_props
            .output_columns
            .iter()
            .map(|column| column.column_id),
    );
    let Some(remapped_items) = remap_sort_keys_through_project(
        &memo.scalars,
        &topn.items,
        &project.items,
        &source_columns,
    ) else {
        return Ok(vec![]);
    };

    // A direct alias must preserve the complete type of the child slot.
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    for (original, mapped) in topn.items.iter().zip(&remapped_items) {
        work.step()?;
        let source = scalar_expr_to_column_id(&memo.scalars, mapped.expr);
        let mut child_type = None;
        for column in &child_props.output_columns {
            work.step()?;
            if Some(column.column_id) == source {
                child_type = Some(&column.value_type);
                break;
            }
        }
        let Some(child_type) = child_type else {
            work.finish()?;
            return Ok(vec![]);
        };
        for key in [original, mapped] {
            if !memo
                .scalars
                .value_type(key.expr)
                .exactly_equals_shared_observed::<novarocks_functions::ConstantError>(
                    child_type,
                    || work.step().map_err(Into::into),
                )?
            {
                work.finish()?;
                return Ok(vec![]);
            }
        }
    }
    work.finish()?;

    let pushed_op = Operator::LogicalTopN(TopNOp {
        items: remapped_items,
        limit: topn.limit,
        with_ties: topn.with_ties,
        offset: topn.offset,
        phase: topn.phase,
        is_split: topn.is_split,
    });
    let pushed_group = find_existing_logical_group(memo, &pushed_op, project_children, control)?
        .unwrap_or_else(|| {
            let pushed_id = memo.next_expr_id();
            memo.new_group(MExpr {
                id: pushed_id,
                op: pushed_op,
                children: project_children.to_vec(),
            })
        });
    Ok(vec![NewExpr {
        op: Operator::LogicalProject(project.clone()),
        children: vec![pushed_group],
    }])
}

fn push_topn_into_scan(expr: &MExpr, memo: &Memo) -> Vec<NewExpr> {
    let Operator::LogicalTopN(topn) = &expr.op else {
        return vec![];
    };
    if TopNWindow::from_limit_offset(topn.limit, topn.offset).is_none() {
        return vec![];
    }
    if expr.children.len() != 1 {
        return vec![];
    }
    let Some(child_group) = memo.groups.get(expr.children[0]) else {
        return vec![];
    };
    let has_scan = child_group
        .logical_exprs
        .iter()
        .any(|child| matches!(child.op, Operator::LogicalScan(_)));
    if !has_scan {
        return vec![];
    }

    push_one_scan(topn, &expr.children)
}

/// Per-child core for `PushTopNIntoScan`: given a `LogicalTopN` whose child
/// group holds a `LogicalScan`, decide via the scan TopN capability whether to
/// re-emit the TopN (over its original `topn_children`) as a candidate. The
/// window check is the rule entry guard; it is re-checked here so `apply_bound`
/// is correct standalone. Shared by the legacy `push_topn_into_scan` and
/// `apply_bound`.
fn push_one_scan(topn: &TopNOp, topn_children: &[GroupId]) -> Vec<NewExpr> {
    if TopNWindow::from_limit_offset(topn.limit, topn.offset).is_none() {
        return vec![];
    }
    match default_scan_topn_capability() {
        ScanTopNCapability::NoOrdering => vec![],
        ScanTopNCapability::OrderedTopK => vec![NewExpr {
            op: Operator::LogicalTopN(topn.clone()),
            children: topn_children.to_vec(),
        }],
    }
}

fn push_topn_through_setop(
    expr: &MExpr,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    let Operator::LogicalTopN(topn) = &expr.op else {
        return Ok(vec![]);
    };
    // Rule entry fast-fail guards (mirrored inside `push_one_setop` so
    // `apply_bound` is correct standalone). Phase/window/end_exclusive all
    // depend only on the outer TopN.
    if !matches!(topn.phase, TopNPhase::Final) || topn.is_split {
        return Ok(vec![]);
    }
    match TopNWindow::from_limit_offset(topn.limit, topn.offset) {
        Some(window) if window.end_exclusive().is_some() => {}
        _ => return Ok(vec![]),
    }
    if expr.children.len() != 1 {
        return Ok(vec![]);
    }
    let Some(union_group) = memo.groups.get(expr.children[0]).cloned() else {
        return Ok(vec![]);
    };

    let mut results = Vec::new();
    for union_expr in union_group.logical_exprs.iter() {
        let Operator::LogicalUnion(union) = &union_expr.op else {
            continue;
        };
        // Clone the Union op + its branch groups out before borrowing `&mut memo`.
        let union = union.clone();
        let union_children = union_expr.children.clone();
        results.extend(push_one_setop(
            topn,
            &union,
            &union_children,
            memo,
            control,
        )?);
    }
    Ok(results)
}

/// Per-child core for `PushTopNThroughSetOp`: push one `LogicalTopN` below a
/// `LogicalUnion` (UNION ALL only), building per-branch TopNs and minting both
/// the per-branch and the unioned pushed groups, idempotently. `union_children`
/// is the Union's full branch-group list. Shared by the legacy loop and
/// `apply_bound`; the phase/window gates are re-checked here so `apply_bound`
/// is correct standalone.
fn push_one_setop(
    topn: &TopNOp,
    union: &UnionOp,
    union_children: &[GroupId],
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    if !matches!(topn.phase, TopNPhase::Final) || topn.is_split {
        return Ok(vec![]);
    }
    let Some(window) = TopNWindow::from_limit_offset(topn.limit, topn.offset) else {
        return Ok(vec![]);
    };
    let Some(branch_limit) = window.end_exclusive() else {
        return Ok(vec![]);
    };
    if !union.all || union_children.is_empty() {
        return Ok(vec![]);
    }
    let Some(branch_topn_ops) =
        build_union_branch_topn_ops(topn, branch_limit, union, union_children, memo, control)?
    else {
        return Ok(vec![]);
    };
    if union_children
        .iter()
        .zip(&branch_topn_ops)
        .all(|(group, op)| {
            memo.groups.get(*group)
                .and_then(|g| g.logical_exprs.first())
                .is_some_and(|expr| expr.children.len() == 1 && matches!(&expr.op, Operator::LogicalTopN(current) if same_topn(current,op)))
        })
    {
        return Ok(vec![]);
    }

    let mut pushed_branch_groups = Vec::with_capacity(union_children.len());
    for (branch_group, branch_topn_op) in union_children.iter().zip(branch_topn_ops) {
        let pushed_op = Operator::LogicalTopN(branch_topn_op);
        let pushed_children = vec![*branch_group];
        let pushed_group =
            find_existing_logical_group(memo, &pushed_op, &pushed_children, control)?
                .unwrap_or_else(|| {
                    let pushed_id = memo.next_expr_id();
                    memo.new_group(MExpr {
                        id: pushed_id,
                        op: pushed_op,
                        children: pushed_children,
                    })
                });
        pushed_branch_groups.push(pushed_group);
    }

    let pushed_union_op = Operator::LogicalUnion(union.clone());
    let pushed_union_group =
        find_existing_logical_group(memo, &pushed_union_op, &pushed_branch_groups, control)?
            .unwrap_or_else(|| {
                let pushed_id = memo.next_expr_id();
                memo.new_group(MExpr {
                    id: pushed_id,
                    op: pushed_union_op,
                    children: pushed_branch_groups.clone(),
                })
            });
    Ok(vec![NewExpr {
        op: Operator::LogicalTopN(topn.clone()),
        children: vec![pushed_union_group],
    }])
}

fn build_union_branch_topn_ops(
    topn: &TopNOp,
    branch_limit: i64,
    union: &crate::optimizer::operator::UnionOp,
    branch_groups: &[usize],
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<TopNOp>>, crate::compiler::SqlCompileError> {
    let mut branch_topn_ops = Vec::with_capacity(branch_groups.len());
    for branch_group in branch_groups {
        let Some(props) = memo
            .groups
            .get(*branch_group)
            .and_then(|group| group.logical_props.as_ref())
        else {
            return Ok(None);
        };
        if props.output_columns.len() != union.output_columns.len() {
            return Ok(None);
        }
        let Some(items) = remap_sort_keys_through_union(
            &mut memo.scalars,
            &topn.items,
            &union.output_columns,
            &props.output_columns,
            control,
        )?
        else {
            return Ok(None);
        };
        branch_topn_ops.push(TopNOp {
            items,
            limit: Some(branch_limit),
            with_ties: topn.with_ties,
            offset: Some(0),
            phase: topn.phase,
            is_split: topn.is_split,
        });
    }
    Ok(Some(branch_topn_ops))
}

fn remap_sort_keys_through_union(
    scalars: &mut ScalarArena,
    items: &[ScalarSortKey],
    union_outputs: &[OutputColumn],
    branch_outputs: &[OutputColumn],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<ScalarSortKey>>, crate::compiler::SqlCompileError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    let result = (|| {
        let mut remapped = Vec::with_capacity(items.len());
        for item in items {
            work.step()?;
            let Some(union_column_id) = scalar_expr_to_column_id(scalars, item.expr) else {
                return Ok(None);
            };
            let mut output_position = None;
            for (position, column) in union_outputs.iter().enumerate() {
                work.step()?;
                if column.column_id == union_column_id {
                    output_position = Some(position);
                    break;
                }
            }
            let Some(output_position) = output_position else {
                return Ok(None);
            };
            let Some(union_output) = union_outputs.get(output_position) else {
                return Ok(None);
            };
            let Some(branch_output) = branch_outputs.get(output_position) else {
                return Ok(None);
            };
            if branch_output.column_id == crate::column_id::ColumnId::UNSET
                || !scalars
                    .value_type(item.expr)
                    .exactly_equals_shared_observed::<novarocks_functions::ConstantError>(
                        &union_output.value_type,
                        || work.step().map_err(Into::into),
                    )?
                || !branch_output
                    .value_type
                    .exactly_equals_shared_observed::<novarocks_functions::ConstantError>(
                        &union_output.value_type,
                        || work.step().map_err(Into::into),
                    )?
            {
                return Ok(None);
            }
            work.flush()?;
            let expr = scalars.intern_observed(
                ScalarNode::ColumnRef(branch_output.column_id),
                branch_output.value_type.clone(),
                control,
            )?;
            remapped.push(ScalarSortKey {
                expr,
                asc: item.asc,
                nulls_first: item.nulls_first,
                display: Some(ColumnDisplay {
                    qualifier: None,
                    column: branch_output.name.clone(),
                }),
            });
            work.step()?;
        }
        Ok(Some(remapped))
    })();
    work.finish_result(result, Into::into)
}

fn same_topn(left: &TopNOp, right: &TopNOp) -> bool {
    left.limit == right.limit
        && left.with_ties == right.with_ties
        && left.offset == right.offset
        && left.phase == right.phase
        && left.is_split == right.is_split
        && left.items == right.items
}

// Revisiting a rewrite may reuse a group only with the same ordered inputs
// and exact column declarations. Never render a memo operator to compare it.
fn find_existing_logical_group(
    memo: &Memo,
    op: &Operator,
    children: &[usize],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<usize>, crate::compiler::SqlCompileError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    for (id, group) in memo.groups.iter().enumerate() {
        work.step()?;
        for expr in &group.logical_exprs {
            work.step()?;
            if expr.children != children {
                continue;
            }
            let found = match (op, &expr.op) {
                (Operator::LogicalTopN(a), Operator::LogicalTopN(b)) => same_topn(a, b),
                (Operator::LogicalUnion(a), Operator::LogicalUnion(b)) => {
                    same_union(a, b, &mut work)?
                }
                _ => false,
            };
            if found {
                work.finish()?;
                return Ok(Some(id));
            }
        }
    }
    work.finish()?;
    Ok(None)
}

fn same_union(
    a: &UnionOp,
    b: &UnionOp,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<bool, crate::compiler::SqlCompileError> {
    if a.all != b.all || a.child_output_columns.len() != b.child_output_columns.len() {
        return Ok(false);
    }
    for (left, right) in std::iter::once((&a.output_columns, &b.output_columns))
        .chain(a.child_output_columns.iter().zip(&b.child_output_columns))
    {
        work.step()?;
        if left.len() != right.len() {
            return Ok(false);
        }
        for (a, b) in left.iter().zip(right) {
            work.step()?;
            if a.column_id != b.column_id
                || a.name != b.name
                || a.is_internal != b.is_internal
                || !a
                    .value_type
                    .exactly_equals_shared_observed::<novarocks_functions::ConstantError>(
                        &b.value_type,
                        || work.step().map_err(Into::into),
                    )?
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn topn_phase_can_merge(outer: &TopNOp, inner: &TopNOp) -> bool {
    matches!(
        (outer.phase, inner.phase, outer.is_split, inner.is_split),
        (TopNPhase::Final, TopNPhase::Final, false, false)
    )
}

#[cfg(test)]
mod tests;
