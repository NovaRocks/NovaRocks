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

//! Prepare one surviving window group immediately below its analytic sort.
//! This pass runs once after scalar rewriting and column pruning. A later
//! group can use the previous Window's output, but cannot push work through it.

use std::collections::{BTreeMap, HashMap, HashSet};

use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, WindowFrameOffset,
};

use super::operator::{Operator, ProjectOp, ScalarProjectItem, WindowOp};
use super::opt_expr::OptExpr;
use super::rewrite::rules::subquery::project_item_for_column;
use super::scalar::walk::{Visit, try_walk_scalar};
use super::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::{WindowBound, WindowFrame};
use crate::compiler::SqlCompileError;

pub(super) fn prepare(
    plan: OptExpr,
    arena: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    let mut inputs = Inputs {
        arena,
        factory,
        work: CompileCheckpoints::try_new(control, CompilePhase::Validate)?,
    };
    let plan = inputs.visit(plan)?;
    inputs.work.flush()?;
    Ok(plan)
}

struct Inputs<'a> {
    arena: &'a mut ScalarArena,
    factory: &'a mut ColumnRefFactory,
    work: CompileCheckpoints<'a>,
}

type Layer = Vec<ScalarProjectItem>;

#[derive(Default)]
struct Endpoint {
    checks: Layer,
    boundaries: Layer,
}

impl Inputs<'_> {
    #[recursive::recursive]
    fn visit(&mut self, mut plan: OptExpr) -> Result<OptExpr, SqlCompileError> {
        self.work.step()?;
        plan.children = plan
            .children
            .into_iter()
            .map(|child| self.visit(child))
            .collect::<Result<_, _>>()?;
        let Operator::LogicalWindow(group) = &mut plan.op else {
            return Ok(plan);
        };

        let mut values = Layer::new();
        let mut start = Endpoint::default();
        let mut end = Endpoint::default();
        let mut named = HashMap::<_, WindowFrame<ScalarId>>::new();
        for call in &mut group.window_exprs {
            self.work.step()?;
            for arg in &mut call.args {
                *arg = self.project(*arg, &mut values)?;
            }
            for key in &mut call.function_order_by {
                key.expr = self.project(key.expr, &mut values)?;
            }
            let Some(frame) = &mut call.window_frame else {
                continue;
            };
            // Use the definition, never the ScalarId of a volatile expression,
            // to decide whether both endpoints have already been prepared.
            let source = frame.source.take();
            if let Some(existing) = source.as_ref().and_then(|id| named.get(id)) {
                *frame = existing.clone();
                continue;
            }
            self.endpoint(&mut frame.start, &mut values, &mut start)?;
            self.endpoint(&mut frame.end, &mut values, &mut end)?;
            if let Some(source) = source {
                named.insert(source, frame.clone());
            }
        }

        let layers = [
            values,
            start.checks,
            start.boundaries,
            end.checks,
            end.boundaries,
        ];
        if layers.iter().all(Vec::is_empty) {
            return Ok(plan);
        }
        // Do not cross a reused ordering, LIMIT, or a previous Window.
        let target = if group.owns_sort && matches!(plan.children[0].op, Operator::LogicalSort(_)) {
            &mut plan.children[0].children
        } else {
            &mut plan.children
        };
        let input = target.remove(0);
        target.push(self.layers(group, input, layers)?);
        Ok(plan)
    }

    /// Preserve typed constant roots (including their original pools) and
    /// callback programs. A computed position gets its own evaluation even
    /// when scalar interning has returned the same tree for another position.
    fn project(
        &mut self,
        mut expr: ScalarId,
        layer: &mut Layer,
    ) -> Result<ScalarId, SqlCompileError> {
        self.work.step()?;
        while let ScalarNode::Nested(inner) = self.arena.node(expr) {
            self.work.step()?;
            expr = *inner;
        }
        if matches!(
            self.arena.node(expr),
            ScalarNode::ColumnRef(_)
                | ScalarNode::Literal(_)
                | ScalarNode::Constant(_)
                | ScalarNode::LambdaFunction { .. }
        ) {
            return Ok(expr);
        }
        let name = format!("__window_input_{}", self.factory.len());
        let ty = self.arena.value_type(expr).clone();
        let id = self.factory.create(None, name.clone(), ty.clone());
        self.arena
            .remember_project_output_display(id, None, name.clone());
        layer.push(ScalarProjectItem {
            expr,
            output_name: name,
            output_column_id: id,
            expr_display: None,
        });
        self.arena
            .intern_observed(ScalarNode::ColumnRef(id), ty, self.work.control())
    }

    fn endpoint(
        &mut self,
        bound: &mut WindowBound<ScalarId>,
        values: &mut Layer,
        layer: &mut Endpoint,
    ) -> Result<(), SqlCompileError> {
        let (WindowBound::Preceding(offset) | WindowBound::Following(offset)) = bound else {
            return Ok(());
        };
        match offset {
            WindowFrameOffset::Count(distance) => {
                // A successful fold already performed the check and BIGINT
                // conversion. Keep this proof of a fixed ROWS/GROUPS distance.
                if !matches!(
                    self.arena.node(*distance),
                    ScalarNode::Constant(_) | ScalarNode::Literal(_)
                ) {
                    *distance = self.checked_distance(*distance, values, &mut layer.checks)?;
                }
            }
            WindowFrameOffset::Range {
                boundary,
                comparison_key,
            } => {
                let mut arithmetic = self.arena.node(*boundary).clone();
                let ScalarNode::FunctionCall { args, .. } = &mut arithmetic else {
                    return Err("missing bound RANGE arithmetic".into());
                };
                let [_, distance] = args.as_mut_slice() else {
                    return Err("expected two bound RANGE operands".into());
                };
                *distance = self.checked_distance(*distance, values, &mut layer.checks)?;
                let expr = self.arena.intern_observed(
                    arithmetic,
                    self.arena.value_type(*boundary).clone(),
                    self.work.control(),
                )?;
                *boundary = self.project(expr, &mut layer.boundaries)?;
                *comparison_key = self.project(*comparison_key, &mut layer.boundaries)?;
            }
        }
        Ok(())
    }

    // Keep coercions chosen by RANGE arithmetic above the check. The check
    // itself must run on the raw input even if a NULL sort key will short
    // circuit the subsequent arithmetic.
    #[recursive::recursive]
    fn checked_distance(
        &mut self,
        expr: ScalarId,
        values: &mut Layer,
        checks: &mut Layer,
    ) -> Result<ScalarId, SqlCompileError> {
        self.work.step()?;
        let mut node = self.arena.node(expr).clone();
        let check = match &mut node {
            ScalarNode::Cast { child, .. } | ScalarNode::Nested(child) => {
                *child = self.checked_distance(*child, values, checks)?;
                false
            }
            ScalarNode::FunctionCall { binding, args, .. }
                if matches!(
                    binding.function_id.as_str(),
                    "builtin.scalar/window_frame_offset/v1"
                        | "builtin.scalar/window_frame_distance/v1"
                ) =>
            {
                let [raw] = args.as_mut_slice() else {
                    return Err("expected one raw window frame distance".into());
                };
                *raw = self.project(*raw, values)?;
                true
            }
            ScalarNode::FunctionCall { binding, args, .. }
                if crate::common::expr::range_operand_conversion(binding) && args.len() == 1 =>
            {
                args[0] = self.checked_distance(args[0], values, checks)?;
                false
            }
            _ => return Err("missing bound window frame distance check".into()),
        };
        let rewritten = self.arena.intern_observed(
            node,
            self.arena.value_type(expr).clone(),
            self.work.control(),
        )?;
        if check {
            self.project(rewritten, checks)
        } else {
            Ok(rewritten)
        }
    }

    fn layers(
        &mut self,
        group: &WindowOp,
        mut input: OptExpr,
        layers: [Layer; 5],
    ) -> Result<OptExpr, SqlCompileError> {
        // Work backwards from the visible layout and actual window roots.
        // A hidden column need only travel as far as its last consumer.
        let mut needed = BTreeMap::new();
        let results: HashSet<_> = group
            .window_exprs
            .iter()
            .map(|call| call.output_column_id)
            .collect();
        for column in &group.output_columns {
            self.work.step()?;
            if !results.contains(&column.column_id) {
                needed.insert(
                    column.column_id,
                    project_item_for_column(self.arena, column, self.work.control())?,
                );
            }
        }
        for call in &group.window_exprs {
            for root in call.input_roots() {
                self.require_columns(root, &mut needed)?;
            }
        }
        let mut projects = Vec::new();
        for mut layer in layers.into_iter().rev().filter(|layer| !layer.is_empty()) {
            for item in &layer {
                needed.remove(&item.output_column_id);
            }
            let mut items = needed.values().cloned().collect::<Vec<_>>();
            for item in &layer {
                self.require_columns(item.expr, &mut needed)?;
            }
            items.append(&mut layer);
            projects.push(ProjectOp {
                items,
                output_qualifier: None,
            });
        }
        for project in projects.into_iter().rev() {
            input = OptExpr::new(Operator::LogicalProject(project), vec![input]);
        }
        Ok(input)
    }

    fn require_columns(
        &mut self,
        root: ScalarId,
        needed: &mut BTreeMap<ColumnId, ScalarProjectItem>,
    ) -> Result<(), SqlCompileError> {
        try_walk_scalar(self.arena, root, &mut |expr, node| {
            self.work.step()?;
            if let ScalarNode::ColumnRef(id) = node {
                needed.entry(*id).or_insert_with(|| {
                    let display = self.arena.column_display(*id);
                    ScalarProjectItem {
                        expr,
                        output_column_id: *id,
                        output_name: display
                            .map(|d| d.column.clone())
                            .unwrap_or_else(|| format!("col{}", id.0)),
                        expr_display: display.cloned(),
                    }
                });
            }
            Ok::<_, SqlCompileError>(Visit::Continue)
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
