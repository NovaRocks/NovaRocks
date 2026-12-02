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
        control: &dyn novarocks_type_contract::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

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
        control: &dyn novarocks_type_contract::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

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
    if limit_op.limit.is_none() {
        return vec![];
    }
    // A partition-topn Sort carries per-partition truncation semantics
    // (partition_limit / topn_type set by RankingWindowPredicatePushdown).
    // Converting it to a plain LogicalTopN would silently discard the
    // partition_limit, producing wrong results. Skip such sorts; the
    // partition-topn path handles them independently.
    if sort_op.partition_limit.is_some() {
        return vec![];
    }
    vec![NewExpr {
        op: Operator::LogicalTopN(TopNOp {
            items: sort_op.items.clone(),
            limit: limit_op.limit,
            offset: limit_op.offset,
            phase: TopNPhase::Final,
            is_split: false,
        }),
        children: vec![grandchild_group_id],
    }]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::optimizer::memo::Memo;
    use crate::optimizer::operator::{LimitOp, ScanOp, SortOp};
    use crate::planner::optimizer_bridge::scalar::intern_typed;

    fn mk_scan_mexpr(memo: &mut Memo) -> MExpr {
        MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalScan(ScanOp {
                database: "db".into(),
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
            }),
            children: vec![],
        }
    }

    #[test]
    fn fires_when_limit_has_sort_child() {
        let mut memo = Memo::new();
        let scan_mexpr = mk_scan_mexpr(&mut memo);
        let scan_group = memo.new_group(scan_mexpr);

        let sort_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalSort(SortOp {
                items: vec![],
                analytic_partition_exprs: Vec::new(),
                partition_limit: None,
                topn_type: None,
            }),
            children: vec![scan_group],
        };
        let sort_group = memo.new_group(sort_mexpr);

        let limit_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalLimit(LimitOp {
                limit: Some(100),
                offset: None,
            }),
            children: vec![sort_group],
        };

        let rule = SortLimitToTopN;
        let out = rule
            .apply(
                &limit_mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert_eq!(out.len(), 1, "expected one TopN alternative");
        match &out[0].op {
            Operator::LogicalTopN(t) => {
                assert_eq!(t.limit, Some(100));
                assert_eq!(t.offset, None);
            }
            other => panic!("expected LogicalTopN, got {:?}", other),
        }
        // Children must point to the scan group, skipping the sort.
        assert_eq!(out[0].children, vec![scan_group]);
    }

    #[test]
    fn does_not_fire_when_limit_has_non_sort_child() {
        let mut memo = Memo::new();
        let scan_mexpr = mk_scan_mexpr(&mut memo);
        let scan_group = memo.new_group(scan_mexpr);

        let limit_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalLimit(LimitOp {
                limit: Some(10),
                offset: None,
            }),
            children: vec![scan_group],
        };

        let rule = SortLimitToTopN;
        let out = rule
            .apply(
                &limit_mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert!(
            out.is_empty(),
            "expected no alternatives without a Sort child"
        );
    }

    #[test]
    fn does_not_fire_when_limit_is_none() {
        // Edge case: LIMIT clause can be absent (OFFSET-only). Don't rewrite
        // because a TopN without a limit is just a Sort.
        let mut memo = Memo::new();
        let scan_mexpr = mk_scan_mexpr(&mut memo);
        let scan_group = memo.new_group(scan_mexpr);

        let sort_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalSort(SortOp {
                items: vec![],
                analytic_partition_exprs: Vec::new(),
                partition_limit: None,
                topn_type: None,
            }),
            children: vec![scan_group],
        };
        let sort_group = memo.new_group(sort_mexpr);

        let limit_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalLimit(LimitOp {
                limit: None,
                offset: Some(5),
            }),
            children: vec![sort_group],
        };

        let rule = SortLimitToTopN;
        let out = rule
            .apply(
                &limit_mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert!(out.is_empty(), "expected no rewrite when limit is None");
    }

    #[test]
    fn does_not_fire_when_sort_has_partition_limit() {
        // Regression: a Sort with partition_limit.is_some() is a partition-topn
        // Sort placed by RankingWindowPredicatePushdown.  Converting it to a plain
        // LogicalTopN would silently discard the per-partition truncation semantics.
        // The rule must skip such a Sort and return no alternatives.
        let mut memo = Memo::new();
        let scan_mexpr = mk_scan_mexpr(&mut memo);
        let scan_group = memo.new_group(scan_mexpr);
        let partition_expr = crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::ColumnRef {
                column_id: crate::column_id::ColumnId(1),
                qualifier: None,
                column: "p".into(),
            },
            value_type: novarocks_type_contract::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                true,
            ),
        };
        let partition_expr = intern_typed(
            &mut memo.scalars,
            &partition_expr,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

        let sort_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalSort(SortOp {
                items: vec![],
                // non-empty: partition-topn Sort always carries these
                analytic_partition_exprs: vec![partition_expr],
                partition_limit: Some(2),
                topn_type: Some(crate::common::SqlTopNType::Rank),
            }),
            children: vec![scan_group],
        };
        let sort_group = memo.new_group(sort_mexpr);

        let limit_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalLimit(LimitOp {
                limit: Some(10),
                offset: None,
            }),
            children: vec![sort_group],
        };

        let rule = SortLimitToTopN;
        let out = rule
            .apply(
                &limit_mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert!(
            out.is_empty(),
            "SortLimitToTopN must not rewrite a partition-topn Sort (partition_limit.is_some())"
        );
    }
}
