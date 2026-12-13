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

//! PushDownPredicateScan — `Filter(Scan)` rewrite.
//!
//! Pushes filter conjuncts into `ScanOp.predicates` when every column
//! the conjunct references is present in the scan's output. Unpushable
//! conjuncts are wrapped back as a residual `Filter` above the scan.
//!
//! Migrated to `OptExpr` / `LogicalRewriteRule`.

use crate::compiler::SqlCompileError;
use std::collections::{HashMap, HashSet};

use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::wrap_remaining_filter_opt_scalar;
use crate::optimizer::scalar_expr;

pub(crate) struct PushDownPredicateScan;

impl LogicalRewriteRule for PushDownPredicateScan {
    fn name(&self) -> &'static str {
        "PushDownPredicateScan"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Scan,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            mut children,
            required_output_columns: _,
        } = expr;
        let Operator::LogicalFilter(filter) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let scan_expr = children.remove(0);
        let OptExpr {
            op: scan_op,
            required_output_columns,
            ..
        } = scan_expr;
        let Operator::LogicalScan(mut scan) = scan_op else {
            return Ok(RewriteResult::Unchanged);
        };

        let arena_rc = ctx.scalar_arena();
        let mut pushed = Vec::new();
        let mut remaining = Vec::new();
        {
            let arena = arena_rc.borrow();
            let columns: HashMap<_, _> = scan
                .columns
                .iter()
                .map(|column| (column.column_id, &column.value_type))
                .collect();
            if columns.len() != scan.columns.len() {
                return Ok(RewriteResult::Unchanged);
            }
            let mut conjuncts = Vec::new();
            scalar_expr::split_conjuncts(&arena, filter.predicate, &mut conjuncts);
            let mut seen = HashSet::new();
            let mut blocked = false;
            for conjunct in conjuncts {
                let effects = arena.effects(conjunct);
                if super::can_move_filter(effects, blocked)
                    && scalar_expr::all_column_refs_match(&arena, conjunct, |id, ty| {
                        columns
                            .get(&id)
                            .is_some_and(|&column_type| column_type == ty)
                    })
                {
                    // Interner equality is exact typed definition equality. A
                    // total pure conjunct needs no second occurrence on surviving rows.
                    if !effects.can_share() || seen.insert(conjunct) {
                        pushed.push(conjunct);
                    }
                } else {
                    remaining.push(conjunct);
                    blocked = true;
                }
            }
            if pushed.is_empty() {
                return Ok(RewriteResult::Unchanged);
            }
            let existing: HashSet<_> = scan.predicates.iter().copied().collect();
            scan.predicates
                .extend(pushed.into_iter().filter(|predicate| {
                    !arena.effects(*predicate).can_share() || !existing.contains(predicate)
                }));
        }

        let new_scan = OptExpr {
            op: Operator::LogicalScan(scan),
            children: vec![],
            required_output_columns,
        };

        let result = wrap_remaining_filter_opt_scalar(
            new_scan,
            remaining,
            &mut arena_rc.borrow_mut(),
            &ctx.control_view(),
        )?;
        Ok(RewriteResult::Changed(result))
    }
}

#[cfg(test)]
mod tests;
