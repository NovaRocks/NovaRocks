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

use crate::common::JoinKind;
use crate::optimizer::binder::Binding;
use crate::optimizer::cascades_rules::split_aggregate::find_existing_logical_group;
use crate::optimizer::logical_props;
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{LogicalJoinOp, Operator, TopNOp, TopNPhase};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::property::ColumnIdSet;
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::statistics::Confidence;
use crate::optimizer::topn_proof::{TopNWindow, collect_column_ids};

pub(crate) struct PushTopNThroughJoin;

impl Rule for PushTopNThroughJoin {
    fn name(&self) -> &str {
        "PushTopNThroughJoin"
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

        let Operator::LogicalTopN(topn) = &expr.op else {
            return Ok(Vec::new());
        };
        if expr.children.len() != 1 {
            return Ok(Vec::new());
        }

        let join_group_id = expr.children[0];
        let Some(join_group) = memo.groups.get(join_group_id).cloned() else {
            return Ok(Vec::new());
        };
        let mut candidates = Vec::new();
        for join_expr in &join_group.logical_exprs {
            let Operator::LogicalJoin(join) = &join_expr.op else {
                continue;
            };
            if join_expr.children.len() != 2 {
                continue;
            }
            candidates.push((join.clone(), join_expr.children.clone()));
        }

        let mut results = Vec::new();
        for (join, join_children) in candidates {
            results.extend(rewrite_topn_through_join(
                topn,
                &join,
                &join_children,
                join_group_id,
                memo,
            ));
        }
        Ok(results)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Join,
                children: vec![Pattern::Leaf, Pattern::Leaf],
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

        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(Vec::new());
        };
        let Operator::LogicalJoin(join) = binding.op(memo, 1).clone() else {
            return Ok(Vec::new());
        };
        let Some(&join_group_id) = binding.children(0).first() else {
            return Ok(Vec::new());
        };
        Ok(rewrite_topn_through_join(
            &topn,
            &join,
            binding.children(1),
            join_group_id,
            memo,
        ))
    }
}

fn rewrite_topn_through_join(
    topn: &TopNOp,
    join: &LogicalJoinOp,
    join_children: &[GroupId],
    join_group_id: GroupId,
    memo: &mut Memo,
) -> Vec<NewExpr> {
    if join_children.len() != 2 {
        return Vec::new();
    }
    if topn.phase != TopNPhase::Final || topn.is_split {
        return Vec::new();
    }
    let Some(window) = TopNWindow::from_limit_offset(topn.limit, topn.offset) else {
        return Vec::new();
    };
    if window.offset != 0 {
        return Vec::new();
    }
    if !is_primary_join_alternative(memo, join_group_id, join, join_children) {
        return Vec::new();
    }

    // The pushed limit suppresses join-condition evaluation for removed rows.
    // Keep the original pair domain for conditions that require it.
    if join
        .condition
        .is_some_and(|condition| !memo.scalars.effects(condition).can_share())
    {
        return Vec::new();
    }

    let Some(preserved_idx) = preserved_child_index(join.join_type) else {
        return Vec::new();
    };
    let preserved_group = join_children[preserved_idx];
    if group_has_logical_topn(memo, preserved_group) {
        return Vec::new();
    }
    if !sort_keys_reference_only_group_outputs(topn, preserved_group, memo) {
        return Vec::new();
    }

    let pushed_op = Operator::LogicalTopN(TopNOp {
        items: topn.items.clone(),
        limit: topn.limit,
        offset: Some(0),
        phase: TopNPhase::Final,
        is_split: false,
    });
    let pushed_children = vec![preserved_group];
    let pushed_group = find_existing_logical_group(memo, &pushed_op, &pushed_children)
        .unwrap_or_else(|| {
            let pushed_id = memo.next_expr_id();
            memo.new_group(MExpr {
                id: pushed_id,
                op: pushed_op,
                children: pushed_children,
            })
        });
    seed_pushed_topn_group_props_if_missing(memo, pushed_group);

    let mut new_join_children = join_children.to_vec();
    new_join_children[preserved_idx] = pushed_group;
    let pushed_join_op = Operator::LogicalJoin(join.clone());
    let pushed_join_group = find_existing_logical_group(memo, &pushed_join_op, &new_join_children)
        .unwrap_or_else(|| {
            let join_id = memo.next_expr_id();
            memo.new_group(MExpr {
                id: join_id,
                op: pushed_join_op,
                children: new_join_children.clone(),
            })
        });

    vec![NewExpr {
        op: Operator::LogicalTopN(topn.clone()),
        children: vec![pushed_join_group],
    }]
}

fn is_primary_join_alternative(
    memo: &Memo,
    join_group_id: GroupId,
    join: &LogicalJoinOp,
    join_children: &[GroupId],
) -> bool {
    let Some(group) = memo.groups.get(join_group_id) else {
        return false;
    };
    let Some(primary) = group
        .logical_exprs
        .iter()
        .find(|expr| matches!(expr.op, Operator::LogicalJoin(_)))
    else {
        return false;
    };
    let Operator::LogicalJoin(primary_join) = &primary.op else {
        return false;
    };
    primary_join.join_type == join.join_type
        && primary_join.condition == join.condition
        && primary.children == join_children
}

fn seed_pushed_topn_group_props_if_missing(memo: &mut Memo, group_id: GroupId) {
    if memo.groups[group_id].logical_props.is_none() {
        seed_pushed_topn_group_props(memo, group_id);
    }
}

fn seed_pushed_topn_group_props(memo: &mut Memo, group_id: GroupId) {
    let Some(expr) = memo.groups[group_id].logical_exprs.first().cloned() else {
        return;
    };
    let Operator::LogicalTopN(topn) = &expr.op else {
        return;
    };
    let Some(&child_group) = expr.children.first() else {
        return;
    };
    let Some(child_props) = memo
        .groups
        .get(child_group)
        .and_then(|group| group.logical_props.as_ref())
        .cloned()
    else {
        return;
    };
    let output_rows = match (topn.limit, topn.offset) {
        (Some(limit), Some(offset)) => {
            ((limit as f64) + (offset as f64)).min(child_props.row_count)
        }
        (Some(limit), None) => (limit as f64).min(child_props.row_count),
        _ => child_props.row_count,
    };

    memo.groups[group_id].logical_props = Some(logical_props::derive_for_expr(
        &expr,
        memo,
        child_props.output_columns,
        output_rows.max(0.0),
        Confidence::Estimated,
        child_props.column_statistics,
    ));
}

fn preserved_child_index(join_type: JoinKind) -> Option<usize> {
    match join_type {
        JoinKind::LeftOuter => Some(0),
        _ => None,
    }
}

fn group_has_logical_topn(memo: &Memo, group_id: GroupId) -> bool {
    memo.groups
        .get(group_id)
        .map(|group| {
            group
                .logical_exprs
                .iter()
                .any(|expr| matches!(expr.op, Operator::LogicalTopN(_)))
        })
        .unwrap_or(false)
}

fn sort_keys_reference_only_group_outputs(
    topn: &TopNOp,
    preserved_group: GroupId,
    memo: &Memo,
) -> bool {
    if topn.items.is_empty() {
        return false;
    }
    let Some(props) = memo
        .groups
        .get(preserved_group)
        .and_then(|group| group.logical_props.as_ref())
    else {
        return false;
    };
    let preserved_columns =
        ColumnIdSet::from_columns(props.output_columns.iter().map(|column| column.column_id));
    if preserved_columns.is_empty() {
        return false;
    }
    topn.items.iter().all(|item| {
        let item_columns = collect_column_ids(&memo.scalars, item.expr);
        !item_columns.is_empty() && item_columns.is_subset(&preserved_columns)
    })
}

#[cfg(test)]
mod tests;
