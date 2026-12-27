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

use std::time::Instant;

use crate::compiler::SqlCompileError;
use crate::compiler::rule_statistics::RuleCheck;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{Pattern, pattern_root_matches};
use crate::optimizer::rewrite::context::{RewriteContext, RewriteFailurePolicy};
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::{LogicalRewriteRule, RewriteTraversal};

pub(crate) fn rewrite_with_rule(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
) -> Result<(OptExpr, bool), SqlCompileError> {
    let control = ctx.control_view();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)
        .map_err(crate::compiler::SqlCompileError::from)?;
    let result = rewrite_with_rule_inner(plan, rule, ctx, &mut work)?;
    work.finish()
        .map_err(crate::compiler::SqlCompileError::from)?;
    Ok(result)
}

fn rewrite_with_rule_inner(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(OptExpr, bool), SqlCompileError> {
    work.step()
        .map_err(crate::compiler::SqlCompileError::from)?;
    match rule.traversal() {
        RewriteTraversal::TopDown => rewrite_top_down(plan, rule, ctx, work),
        RewriteTraversal::BottomUp => rewrite_bottom_up(plan, rule, ctx, work),
    }
}

fn rewrite_top_down(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(OptExpr, bool), SqlCompileError> {
    let (plan, node_changed) = apply_rule_to_node(plan, rule, ctx, work)?;
    let (plan, child_changed) = rewrite_children(plan, rule, ctx, work)?;
    Ok((plan, node_changed || child_changed))
}

fn rewrite_bottom_up(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(OptExpr, bool), SqlCompileError> {
    let (plan, child_changed) = rewrite_children(plan, rule, ctx, work)?;
    let (plan, node_changed) = apply_rule_to_node(plan, rule, ctx, work)?;
    Ok((plan, child_changed || node_changed))
}

fn apply_rule_to_node(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(OptExpr, bool), SqlCompileError> {
    let pattern = rule.pattern();
    if !pattern_root_matches(&pattern, &plan.op) {
        work.step()?;
        return Ok((plan, false));
    }
    let started = Instant::now();
    let mut check = RuleCheck::default();
    let result = check_rule_on_node(plan, rule, &pattern, ctx, work, &mut check);
    if let Some(recorder) = ctx.rule_recorder() {
        check.add_time(started.elapsed());
        recorder.finish(rule.name(), check, &result);
    }
    result
}

/// The operator has the kind that the rule asks for.
fn check_rule_on_node(
    plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    pattern: &Pattern,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
    check: &mut RuleCheck,
) -> Result<(OptExpr, bool), SqlCompileError> {
    if super::tree_binder::bind_tree_observed(pattern, &plan, work)?.is_none() {
        return Ok((plan, false));
    }

    if !rule.matches(&plan, ctx) {
        return Ok((plan, false));
    }

    ctx.check_deadline(rule.name())?;
    // OptExpr's derived clone remains opaque: these observations surround the
    // clone but do not claim cooperative work inside its recursive payload.
    let original = plan.clone();
    ctx.check_deadline(rule.name())?;
    let phase = rule.phase();
    let rule_name = rule.name();
    ctx.trace_mut().rule_matched(phase, rule_name);

    let start = Instant::now();
    let applied = rule.apply(plan, ctx);
    check.executed(start.elapsed());
    // A request stop is never a rule diagnostic or a rejected candidate.
    if applied.is_ok() {
        ctx.check_deadline(rule_name)?;
    }
    match applied {
        Ok(RewriteResult::Unchanged) => Ok((original, false)),
        Ok(RewriteResult::Changed(next)) => {
            ctx.trace_mut()
                .rule_changed(phase, rule_name, start.elapsed().as_micros());
            check.changed();
            Ok((next, true))
        }
        Ok(RewriteResult::Rejected(diagnostic)) => {
            let message = diagnostic.message;
            ctx.trace_mut()
                .rule_rejected(phase, rule_name, message.clone());
            match ctx.policy().failure_policy {
                RewriteFailurePolicy::CollectDiagnostics => Ok((original, false)),
                RewriteFailurePolicy::FailFast => Err(SqlCompileError::Compilation(message)),
            }
        }
        Err(error) => {
            if let SqlCompileError::Compilation(message) = &error {
                ctx.trace_mut()
                    .rule_failed(phase, rule_name, message.clone());
            }
            Err(error)
        }
    }
}

fn rewrite_children(
    mut plan: OptExpr,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(OptExpr, bool), SqlCompileError> {
    let (children, changed) =
        rewrite_plan_list(std::mem::take(&mut plan.children), rule, ctx, work)?;
    plan.children = children;
    Ok((plan, changed))
}

fn rewrite_plan_list(
    inputs: Vec<OptExpr>,
    rule: &dyn LogicalRewriteRule,
    ctx: &mut RewriteContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(Vec<OptExpr>, bool), SqlCompileError> {
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(inputs.len());
    for input in inputs {
        let (input, input_changed) = rewrite_with_rule_inner(input, rule, ctx, work)?;
        changed |= input_changed;
        rewritten.push(input);
    }
    Ok((rewritten, changed))
}

#[cfg(test)]
mod tests;
