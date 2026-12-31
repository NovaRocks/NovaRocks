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

use crate::compiler::SqlCompileError;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::tree::rewrite_with_rule;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

pub(crate) struct RewriteStage {
    name: &'static str,
    phase: RewritePhase,
    rules: Vec<Box<dyn LogicalRewriteRule>>,
}

impl RewriteStage {
    pub(crate) fn new(
        name: &'static str,
        phase: RewritePhase,
        rules: Vec<Box<dyn LogicalRewriteRule>>,
    ) -> Self {
        Self { name, phase, rules }
    }

    #[cfg(test)]
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }
}

pub(crate) struct RewritePipeline {
    stages: Vec<RewriteStage>,
    bind_marks: bool,
}

impl RewritePipeline {
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn new(phases: Vec<RewritePhase>, rules: Vec<Box<dyn LogicalRewriteRule>>) -> Self {
        let mut stages: Vec<RewriteStage> = phases
            .into_iter()
            .map(|phase| RewriteStage::new(phase.as_str(), phase, Vec::new()))
            .collect();

        for rule in rules {
            let phase = rule.phase();
            if let Some(stage) = stages.iter_mut().find(|stage| stage.phase == phase) {
                stage.rules.push(rule);
            } else {
                stages.push(RewriteStage::new(phase.as_str(), phase, vec![rule]));
            }
        }

        Self {
            stages,
            bind_marks: false,
        }
    }

    pub(crate) fn with_mark_consumers(mut self) -> Self {
        self.bind_marks = true;
        self
    }

    pub(crate) fn from_stages(stages: Vec<RewriteStage>) -> Self {
        Self {
            stages,
            bind_marks: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn stage_names(&self) -> Vec<&'static str> {
        self.stages.iter().map(|stage| stage.name()).collect()
    }

    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn rule_names(&self) -> Vec<&'static str> {
        self.stages
            .iter()
            .flat_map(|stage| stage.rules.iter().map(|rule| rule.name()))
            .collect()
    }

    pub(crate) fn rewrite(
        &self,
        plan: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<OptExpr, SqlCompileError> {
        let control = ctx.control_view();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)
            .map_err(crate::compiler::SqlCompileError::from)?;
        let mut current = if self.bind_marks {
            super::rules::subquery::resolve_consumers(plan, ctx)?
        } else {
            plan
        };

        for stage in &self.stages {
            work.step()
                .map_err(crate::compiler::SqlCompileError::from)?;
            let phase = stage.phase;
            ctx.check_deadline(stage.name)?;
            ctx.trace_mut().phase_started_with_stage(phase, stage.name);

            for iteration in 1..=ctx.policy().max_iterations {
                work.step()
                    .map_err(crate::compiler::SqlCompileError::from)?;
                ctx.check_deadline(stage.name)?;
                ctx.trace_mut().iteration_started(phase, iteration);
                let mut phase_changed = false;

                for rule in &stage.rules {
                    work.step()
                        .map_err(crate::compiler::SqlCompileError::from)?;
                    ctx.check_deadline(rule.name())?;
                    let rule_name = rule.name();
                    if !ctx.is_rule_enabled(rule_name) {
                        ctx.trace_mut().rule_skipped(phase, rule_name, "disabled");
                        continue;
                    }

                    match rewrite_with_rule(current, rule.as_ref(), ctx) {
                        Ok((rewritten, changed)) => {
                            current = rewritten;
                            phase_changed |= changed;
                        }
                        Err(message) => {
                            ctx.trace_mut().phase_ended(phase);
                            return Err(message);
                        }
                    }
                }

                if !phase_changed {
                    break;
                }
            }

            ctx.trace_mut().phase_ended(phase);
        }

        work.finish()
            .map_err(crate::compiler::SqlCompileError::from)?;
        Ok(current)
    }
}

#[cfg(test)]
mod tests;
