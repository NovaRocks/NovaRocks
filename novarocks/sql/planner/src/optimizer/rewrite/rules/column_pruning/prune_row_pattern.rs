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

//! PruneRowPatternColumns: drop measures and input columns that nothing above
//! reads, and condition reads that folding left without a use. The operator itself stays, because it decides which rows remain.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) struct PruneRowPatternColumns;

impl LogicalRewriteRule for PruneRowPatternColumns {
    fn name(&self) -> &'static str {
        "PruneRowPatternColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::RowPattern,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalRowPattern(node) = &mut expr.op else {
            unreachable!()
        };
        let before = (node.spec.reads.len(), node.output_columns.len());
        let used = node.spec.used_reads(&ctx.scalar_arena().borrow());
        node.spec.reads.retain(|read| used.contains(&read.output));
        if let Some(needed) = &expr.required_output_columns {
            node.output_columns
                .retain(|column| needed.contains(&column.column_id));
            node.spec
                .measures
                .retain(|measure| needed.contains(&measure.output));
        }
        if before == (node.spec.reads.len(), node.output_columns.len()) {
            return Ok(RewriteResult::Unchanged);
        }
        Ok(RewriteResult::Changed(expr))
    }
}
