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

//! Transformation rule: LogicalLimit(LogicalSort(x)) -> LogicalTopN(x).
//!
//! Produces an equivalent LogicalTopN expression in the Limit's group.
//! The Limit group's children are replaced: where Limit had [sort_group],
//! TopN has [grandchild_group].

use crate::optimizer::binder::Binding;
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{LimitOp, Operator, SortOp, TopNOp, TopNPhase};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};

pub(crate) struct SortLimitToTopN;

pub(crate) fn can_form_topn(limit: Option<i64>, partition_limit: Option<usize>) -> bool {
    limit.is_some() && partition_limit.is_none()
}

impl Rule for SortLimitToTopN {
    fn name(&self) -> &str {
        "SortLimitToTopN"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;
        if !memo.order_policy.convert {
            return Ok(vec![]);
        }

        let Operator::LogicalLimit(limit_op) = &expr.op else {
            return Ok(vec![]);
        };
        // A LogicalTopN without a limit is just a Sort -- don't rewrite that case,
        // let the plain Sort path handle it.
        if limit_op.limit.is_none() {
            return Ok(vec![]);
        }
        // LogicalLimit has exactly one child.
        if expr.children.len() != 1 {
            return Ok(vec![]);
        }
        let child_group_id = expr.children[0];

        // Look for any LogicalSort MExpr in the child group.
        let child_group = match memo.groups.get(child_group_id) {
            Some(g) => g,
            None => return Ok(vec![]),
        };

        let mut results = Vec::new();
        for child_mexpr in child_group.logical_exprs.iter() {
            let Operator::LogicalSort(sort_op) = &child_mexpr.op else {
                continue;
            };
            if child_mexpr.children.len() != 1 {
                continue;
            }
            let grandchild_group_id = child_mexpr.children[0];
            results.extend(rewrite_one_sort(limit_op, sort_op, grandchild_group_id));
        }
        Ok(results)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Limit,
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
        if !memo.order_policy.convert {
            return Ok(vec![]);
        }

        // interior 0 = Limit, interior 1 = Sort (binder guarantees both kinds;
        // field predicates live in `rewrite_one_sort`).
        let Operator::LogicalLimit(limit_op) = binding.op(memo, 0).clone() else {
            return Ok(vec![]);
        };
        let Operator::LogicalSort(sort_op) = binding.op(memo, 1).clone() else {
            return Ok(vec![]);
        };
        // The Sort's child group (its only child).
        let grandchild_group_id = binding.children(1)[0];
        Ok(rewrite_one_sort(&limit_op, &sort_op, grandchild_group_id))
    }
}

/// Per-child core shared by the legacy `apply` (unit-tested directly) and the
/// declarative `apply_bound`: convert a single `LogicalLimit(LogicalSort(x))`
/// pair into a `LogicalTopN(x)`, or emit nothing if the guards reject it.
fn rewrite_one_sort(
    limit_op: &LimitOp,
    sort_op: &SortOp,
    grandchild_group_id: GroupId,
) -> Vec<NewExpr> {
    // A LogicalTopN without a limit is just a Sort -- don't rewrite that case,
    // let the plain Sort path handle it.
    // A partition-topn Sort carries per-partition truncation semantics
    // (partition_limit / topn_type set by RankingWindowPredicatePushdown).
    // Converting it to a plain LogicalTopN would silently discard the
    // partition_limit, producing wrong results. Skip such sorts; the
    // partition-topn path handles them independently.
    if !can_form_topn(limit_op.limit, sort_op.partition_limit) {
        return vec![];
    }
    vec![NewExpr {
        op: Operator::LogicalTopN(TopNOp {
            items: sort_op.items.clone(),
            limit: limit_op.limit,
            with_ties: limit_op.with_ties,
            offset: limit_op.offset,
            phase: TopNPhase::Final,
            is_split: false,
        }),
        children: vec![grandchild_group_id],
    }]
}

#[cfg(test)]
mod tests;
