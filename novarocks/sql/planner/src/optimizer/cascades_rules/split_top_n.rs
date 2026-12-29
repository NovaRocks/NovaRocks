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

//! Transformation rule: LogicalTopN(FINAL, !split) -> LogicalTopN(FINAL, split=true) over LogicalTopN(PARTIAL).
//!
//! Mirrors StarRocks's SplitTopNRule.java. Cost search picks between the
//! single-stage TopN (original) and this two-stage alternative.

use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{Operator, TopNOp, TopNPhase};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::topn_proof::TopNWindow;

pub(crate) struct SplitTopN;

pub(crate) fn split_window(limit: Option<i64>, offset: Option<i64>) -> Option<TopNWindow> {
    // Only UNION ALL computes a branch prefix for a non-zero offset.
    TopNWindow::from_limit_offset(limit, offset).filter(|window| window.offset == 0)
}

impl Rule for SplitTopN {
    fn name(&self) -> &str {
        "SplitTopN"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(
            op,
            Operator::LogicalTopN(t) if t.phase == TopNPhase::Final && !t.is_split
        )
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalTopN(src) = &expr.op else {
            return Ok(vec![]);
        };
        let Some(window) = split_window(src.limit, src.offset) else {
            return Ok(vec![]);
        };
        if !self.matches(&expr.op) {
            return Ok(vec![]);
        }

        let partial_mexpr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalTopN(TopNOp {
                items: src.items.clone(),
                limit: Some(window.limit),
                // A local rank never exceeds the global rank, so each input
                // keeps every peer the final node may return.
                with_ties: src.with_ties,
                offset: Some(0),
                phase: TopNPhase::Partial,
                is_split: false,
            }),
            children: expr.children.clone(),
        };
        let partial_group = memo.new_group(partial_mexpr);

        // FINAL with split flag, original limit/offset. Child = new partial group.
        let final_expr = NewExpr {
            op: Operator::LogicalTopN(TopNOp {
                items: src.items.clone(),
                limit: src.limit,
                with_ties: src.with_ties,
                offset: src.offset,
                phase: TopNPhase::Final,
                is_split: true,
            }),
            children: vec![partial_group],
        };
        Ok(vec![final_expr])
    }
}

#[cfg(test)]
mod tests;
