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

//! Common-subexpression elimination (CSE v1): a post-CBO physical-tree pass that
//! detects repeated non-trivial scalar subexpressions within an operator's
//! expression set and materializes each as a Project output column computed once,
//! rewriting consumers to reference it by ColumnId.
//!
//! See docs/design/specs/2026-06-21-optimizer-cse-v1-design.md.

use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;

use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::{BooleanOp, OutputColumn};
use crate::compiler::SqlCompileError;
use crate::optimizer::cost::{CostInput, CostOptions, compute_cost_estimate};
use crate::optimizer::operator::{Operator, ScalarProjectItem};
use crate::optimizer::optimized_tree::{OptimizedOperatorNode, OptimizerExplainStats};
use crate::optimizer::options::OptimizerOptions;
use crate::optimizer::scalar::walk::{Visit, walk_scalar};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use crate::optimizer::statistics::Statistics;
use novarocks_scalar_types::{CompilePhase, EvaluationDemand, PureCompileControl};

mod use_sites;
use use_sites::{UseRoot, UseSites, boolean_connective};

/// Stable rule name for `SET disable_optimizer_rules`.
pub(crate) const CSE_RULE: &str = "CommonSubexpressionReuse";

/// Entry point: rewrite the physical tree in place. Gated by `CSE_RULE`.
pub(crate) fn rewrite(
    root: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    options: &OptimizerOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    // Candidate discovery/tree cloning remains legacy opaque work; every
    // actual scalar insertion delegates to its observed owner below.
    let result = (|| -> Result<(), SqlCompileError> {
        if !options.is_enabled(CSE_RULE) {
            return Ok(());
        }
        let max_existing = max_existing_column_id(root);
        factory.reserve_until(max_existing.saturating_add(1));
        // CSE can replace the root with a projection. The selected estimate
        // follows the query output while the new nodes get their own costs.
        let selected_root = root.explain_stats.estimate_facts.root.take();
        rewrite_node(root, scalars, factory, &options.cost_options, control)?;
        root.explain_stats.estimate_facts.root = selected_root;

        Ok(())
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    control.checkpoint(CompilePhase::Validate, 0)?;
    result
}

fn max_existing_column_id(node: &OptimizedOperatorNode) -> u32 {
    let local = node
        .output_columns
        .iter()
        .map(|column| column.column_id.0)
        .max()
        .unwrap_or(0);
    let operator_owned = match &node.op {
        Operator::PhysicalRepeat(repeat) => repeat
            .grouping_fn_ids
            .iter()
            .map(|(_, column_id)| column_id.0)
            .max()
            .unwrap_or(0),
        // The conditions' columns never leave the operator.
        Operator::PhysicalRowPattern(pattern) => pattern
            .spec
            .created_columns()
            .map(|column_id| column_id.0)
            .max()
            .unwrap_or(0),
        _ => 0,
    };
    node.children
        .iter()
        .map(max_existing_column_id)
        .max()
        .unwrap_or(0)
        .max(operator_owned)
        .max(local)
}

/// Post-order walk. Per-operator drivers are added in later tasks.
fn rewrite_node(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    for child in &mut node.children {
        rewrite_node(child, scalars, factory, cost_options, control)?;
    }
    match &node.op {
        Operator::PhysicalProject(_) => {
            rewrite_project(node, scalars, factory, cost_options, control)?
        }
        Operator::PhysicalFilter(_) => {
            rewrite_filter(node, scalars, factory, cost_options, control)?
        }
        Operator::PhysicalHashAggregate(_) => {
            rewrite_aggregate(node, scalars, factory, cost_options, control)?
        }
        Operator::PhysicalHashJoin(_) | Operator::PhysicalNestLoopJoin(_) => {
            rewrite_join(node, scalars, factory, cost_options, control)?
        }
        Operator::PhysicalSort(_) => rewrite_sort(node, scalars, factory, cost_options, control)?,
        Operator::PhysicalTopN(_) => rewrite_topn(node, scalars, factory, cost_options, control)?,
        Operator::PhysicalWindow(_) => {
            rewrite_window(node, scalars, factory, cost_options, control)?
        }
        Operator::PhysicalChangeEventExpand(_) => {
            rewrite_change_event_expand(node, scalars, factory, cost_options, control)?
        }
        _ => {}
    }

    Ok(())
}

fn child_ids(scalars: &ScalarArena, id: ScalarId) -> Vec<ScalarId> {
    match scalars.node(id) {
        // Nothing inside this activation may be hoisted by this traversal.
        ScalarNode::Let { .. } => Vec::new(),
        ScalarNode::BooleanConnective { left, right, .. } => vec![*left, *right],
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => vec![*child],
        ScalarNode::FunctionCall { args, .. } => args.clone(),
        ScalarNode::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            let mut children =
                Vec::with_capacity(args.len() + order_by.len() + usize::from(filter.is_some()));
            children.extend(args.iter().copied());
            children.extend(order_by.iter().map(|key| key.expr));
            children.extend(*filter);
            children
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            let mut children = Vec::with_capacity(operand.iter().count() + when_then.len() * 2 + 1);
            children.extend(operand.iter().copied());
            for (when, then) in when_then {
                children.push(*when);
                children.push(*then);
            }
            children.extend(else_expr.iter().copied());
            children
        }
        ScalarNode::ColumnRef(_)
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::WindowCall { .. }
        | ScalarNode::Lambda { .. }
        | ScalarNode::LambdaFunction { .. } => Vec::new(),
    }
}

/// Descend into the children this pass may share. See [`child_ids`].
fn into_shareable(node: &ScalarNode) -> Visit {
    match node {
        ScalarNode::Let { .. }
        | ScalarNode::WindowCall { .. }
        | ScalarNode::Lambda { .. }
        | ScalarNode::LambdaFunction { .. } => Visit::SkipChildren,
        _ => Visit::Continue,
    }
}

fn subtree_size(scalars: &ScalarArena, id: ScalarId) -> usize {
    let mut size = 0;
    walk_scalar(scalars, id, &mut |_, node| {
        size += 1;
        into_shareable(node)
    });
    size
}

fn eligible(scalars: &ScalarArena, id: ScalarId) -> bool {
    if !scalars.effects(id).can_share() {
        return false;
    }
    match scalars.node(id) {
        ScalarNode::Let { .. }
        | ScalarNode::ColumnRef(_)
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::WindowCall { .. }
        | ScalarNode::Lambda { .. }
        | ScalarNode::LambdaFunction { .. } => false,
        ScalarNode::Cast { child, .. } => !matches!(scalars.node(*child), ScalarNode::ColumnRef(_)),
        _ => true,
    }
}

fn is_complex_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::Struct(_) | DataType::Map(_, _)
    )
}

fn guard_subtree(scalars: &ScalarArena, id: ScalarId, guards: &mut HashSet<ScalarId>) {
    walk_scalar(scalars, id, &mut |id, node| {
        if guards.insert(id) {
            into_shareable(node)
        } else {
            Visit::SkipChildren
        }
    });
}

fn collect_cse_semantic_guard_ids(
    scalars: &ScalarArena,
    id: ScalarId,
    guards: &mut HashSet<ScalarId>,
) {
    use crate::common::BooleanOp::ExpandedConjunction;

    walk_scalar(scalars, id, &mut |id, node| {
        if let ScalarNode::BooleanConnective {
            op: ExpandedConjunction,
            left,
            right,
        } = node
        {
            // BETWEEN is planned as one predicate, so its two comparisons are
            // not shared with an equal comparison elsewhere in this operator.
            guards.extend([id, *left, *right]);
        }
        if let Some((probe, _)) = crate::common::binary_operator::scalar_in_list(scalars, id)
            && is_complex_data_type(scalars.data_type(probe))
            && !scalar_contains_column_ref(scalars, probe)
        {
            guard_subtree(scalars, probe, guards);
        }
        into_shareable(node)
    });
}

fn scalar_contains_column_ref(scalars: &ScalarArena, id: ScalarId) -> bool {
    !walk_scalar(scalars, id, &mut |_, node| match node {
        ScalarNode::ColumnRef(_) => Visit::Stop,
        _ => into_shareable(node),
    })
}

#[cfg(test)]
fn pick_commons(scalars: &ScalarArena, roots: &[ScalarId]) -> Vec<ScalarId> {
    UseSites::inspect(
        scalars,
        roots.iter().copied().map(UseRoot::value),
        crate::optimizer::test_optimizer_control(),
    )
    .expect("test CSE roots have valid control")
    .candidates(scalars)
}

fn collect_column_refs(
    scalars: &ScalarArena,
    roots: &[ScalarId],
) -> Vec<(ColumnId, novarocks_scalar_types::FunctionValueType)> {
    let mut seen = HashSet::new();
    let mut refs = Vec::new();
    for &root in roots {
        walk_scalar(scalars, root, &mut |id, node| {
            if let ScalarNode::ColumnRef(column_id) = node
                && seen.insert(*column_id)
            {
                refs.push((*column_id, scalars.value_type(id).clone()));
            }
            Visit::Continue
        });
    }
    refs
}

struct Substitution<'a> {
    replacements: &'a HashMap<ScalarId, ScalarId>,
    unchanged_arguments: &'a HashSet<ScalarId>,
    control: &'a dyn PureCompileControl,
}

impl Substitution<'_> {
    fn apply(&self, scalars: &mut ScalarArena, id: ScalarId) -> Result<ScalarId, SqlCompileError> {
        self.apply_below(scalars, id, None)
    }

    #[recursive::recursive]
    fn apply_below(
        &self,
        scalars: &mut ScalarArena,
        id: ScalarId,
        flattened_by: Option<BooleanOp>,
    ) -> Result<ScalarId, SqlCompileError> {
        self.control.checkpoint(CompilePhase::Validate, 0)?;
        let node = scalars.node(id);
        let connective = boolean_connective(node);
        let flattened = connective.is_some() && connective == flattened_by;
        if !flattened && let Some(&replacement) = self.replacements.get(&id) {
            return Ok(replacement);
        }
        if self.unchanged_arguments.contains(&id) {
            return Ok(id);
        }
        let node = node.clone();
        let value_type = scalars.value_type(id).clone();
        let rewritten = match node {
            ScalarNode::BooleanConnective { op, left, right } => ScalarNode::BooleanConnective {
                op,
                left: self.apply_below(scalars, left, connective)?,
                right: self.apply_below(scalars, right, connective)?,
            },
            ScalarNode::FunctionCall {
                name,
                args,
                distinct,
                binding,
                volatility,
            } => ScalarNode::FunctionCall {
                name,
                args: args
                    .into_iter()
                    .map(|arg| self.apply(scalars, arg))
                    .collect::<Result<Vec<_>, SqlCompileError>>()?,
                distinct,
                binding,
                volatility,
            },
            ScalarNode::Cast {
                cast_mode,
                child,
                target,
                decimal_overflow_policy,
            } => ScalarNode::Cast {
                cast_mode,
                child: self.apply(scalars, child)?,
                target,
                decimal_overflow_policy,
            },
            ScalarNode::IsNull { child, negated } => ScalarNode::IsNull {
                child: self.apply(scalars, child)?,
                negated,
            },
            ScalarNode::Case {
                ieee_float_equality,
                operand,
                when_then,
                else_expr,
            } => ScalarNode::Case {
                ieee_float_equality,
                operand: operand
                    .map(|operand| self.apply(scalars, operand))
                    .transpose()?,
                when_then: when_then
                    .into_iter()
                    .map(|(when, then)| {
                        Ok((self.apply(scalars, when)?, self.apply(scalars, then)?))
                    })
                    .collect::<Result<Vec<_>, SqlCompileError>>()?,
                else_expr: else_expr
                    .map(|else_expr| self.apply(scalars, else_expr))
                    .transpose()?,
            },
            ScalarNode::Nested(child) => ScalarNode::Nested(self.apply(scalars, child)?),
            ScalarNode::Let { .. }
            | ScalarNode::ColumnRef(_)
            | ScalarNode::Literal(_)
            | ScalarNode::Constant(_)
            | ScalarNode::StaticMark
            | ScalarNode::LocalValue(_)
            | ScalarNode::LambdaParamRef { .. }
            | ScalarNode::AggregateCall { .. }
            | ScalarNode::WindowCall { .. }
            | ScalarNode::Lambda { .. }
            | ScalarNode::LambdaFunction { .. } => return Ok(id),
        };

        scalars.intern_observed(rewritten, value_type, self.control)
    }
}

fn build_commons(
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    commons: &[ScalarId],
    control: &dyn PureCompileControl,
) -> Result<(Vec<ScalarProjectItem>, HashMap<ScalarId, ScalarId>), SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    let mut items = Vec::with_capacity(commons.len());
    let mut subst = HashMap::new();

    for &common in commons {
        let expr = common;
        let value_type = scalars.value_type(common).clone();
        let output_name = format!("__cse_{}", items.len());
        let output_column_id = factory.create(None, output_name.clone(), value_type.clone());
        scalars.remember_project_output_display(output_column_id, None, output_name.clone());
        items.push(ScalarProjectItem {
            expr,
            output_name,
            output_column_id,
            expr_display: None,
        });

        let replacement = scalars.intern_observed(
            ScalarNode::ColumnRef(output_column_id),
            value_type,
            control,
        )?;
        subst.insert(common, replacement);
    }

    Ok((items, subst))
}

fn output_column_for_project_item(scalars: &ScalarArena, item: &ScalarProjectItem) -> OutputColumn {
    OutputColumn {
        column_id: item.output_column_id,
        name: item.output_name.clone(),
        value_type: scalars.value_type(item.expr).clone(),

        is_internal: true,
    }
}

fn repeat_virtual_output_columns(node: &OptimizedOperatorNode) -> Vec<OutputColumn> {
    let mut columns = match &node.op {
        Operator::PhysicalRepeat(repeat) => repeat
            .grouping_fn_ids
            .iter()
            .map(|(name, column_id)| OutputColumn {
                column_id: *column_id,
                name: name.clone(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            })
            .collect(),
        _ => Vec::new(),
    };
    for child in &node.children {
        columns.extend(repeat_virtual_output_columns(child));
    }
    columns
}

fn available_output_ids(node: &OptimizedOperatorNode) -> HashSet<ColumnId> {
    match &node.op {
        Operator::PhysicalScan(scan) => scan
            .output_columns()
            .expect("extracted scan output columns")
            .iter()
            .map(|c| c.column_id)
            .collect(),
        Operator::PhysicalSystemTable(table) => table
            .columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalValues(values) => values
            .columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalGenerateSeries(generate_series) => {
            HashSet::from([generate_series.output_column_id])
        }
        Operator::PhysicalProject(project) => project
            .items
            .iter()
            .map(|item| item.output_column_id)
            .collect(),
        Operator::PhysicalFilter(_)
        | Operator::PhysicalSort(_)
        | Operator::PhysicalLimit(_)
        | Operator::PhysicalTopN(_)
        | Operator::PhysicalDistribution(_)
        | Operator::PhysicalAssertOneRow(_) => node
            .children
            .first()
            .map(available_output_ids)
            .unwrap_or_default(),
        Operator::PhysicalHashAggregate(aggregate) => aggregate
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalWindow(window) => window
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalRowPattern(pattern) => pattern
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalHashJoin(_) | Operator::PhysicalNestLoopJoin(_) => {
            output_column_set(node)
        }
        Operator::PhysicalTableFunction(table_function) => {
            let mut ids = node
                .children
                .first()
                .map(available_output_ids)
                .unwrap_or_default();
            ids.extend(
                table_function
                    .output_columns
                    .iter()
                    .map(|column| column.column_id),
            );
            ids
        }
        Operator::PhysicalRepeat(repeat) => {
            let mut ids = node
                .children
                .first()
                .map(available_output_ids)
                .unwrap_or_default();
            ids.extend(
                repeat
                    .grouping_fn_ids
                    .iter()
                    .map(|(_, column_id)| *column_id),
            );
            ids
        }
        Operator::PhysicalChangeEventExpand(expand) => expand
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalUnion(union) => union
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalIntersect(intersect) => intersect
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalExcept(except) => except
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalCTEProduce(produce) => {
            if produce.output_columns.is_empty() {
                node.children
                    .first()
                    .map(available_output_ids)
                    .unwrap_or_default()
            } else {
                produce
                    .output_columns
                    .iter()
                    .map(|column| column.column_id)
                    .collect()
            }
        }
        Operator::PhysicalCTEConsume(consume) => consume
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
        Operator::PhysicalCTEAnchor(_) => node
            .children
            .get(1)
            .map(available_output_ids)
            .unwrap_or_default(),
        _ => node
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect(),
    }
}

/// Compare every original value reference with the actual target inputs,
/// including multiple references to one column with different declarations.
fn binds_to_input(
    scalars: &ScalarArena,
    root: ScalarId,
    input: &OptimizedOperatorNode,
    visible: &HashSet<ColumnId>,
    passthrough: Option<&crate::optimizer::operator::ProjectOp>,
) -> bool {
    let reads_input = |id: ScalarId, column: ColumnId| {
        if column == ColumnId::UNSET || !visible.contains(&column) {
            return false;
        }
        let mut inputs = input
            .output_columns
            .iter()
            .filter(|item| item.column_id == column);
        let input_type = if let Some(item) = inputs.next() {
            if inputs.next().is_some() {
                return false;
            }
            &item.value_type
        } else {
            return repeat_virtual_output_columns(input)
                .iter()
                .find(|item| item.column_id == column)
                .is_some_and(|item| {
                    passthrough.is_none() && &item.value_type == scalars.value_type(id)
                });
        };
        if input_type != scalars.value_type(id) {
            return false;
        }

        passthrough.is_none_or(|project| {
            let mut items = project.items.iter().filter(|item| item.output_column_id == column);
            items.next().is_some_and(|item| {
                items.next().is_none()
                    && matches!(scalars.node(item.expr), ScalarNode::ColumnRef(source) if *source == column)
                    && scalars.value_type(item.expr) == input_type
            })
        })
    };

    walk_scalar(scalars, root, &mut |id, node| match node {
        ScalarNode::ColumnRef(column) if !reads_input(id, *column) => Visit::Stop,
        ScalarNode::AggregateCall { .. }
        | ScalarNode::WindowCall { .. }
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Lambda { .. }
        | ScalarNode::LambdaFunction { .. } => Visit::Stop,
        _ => into_shareable(node),
    })
}

fn candidates_for_input(
    scalars: &ScalarArena,
    sites: &UseSites,
    input: &OptimizedOperatorNode,
) -> Vec<ScalarId> {
    let visible = available_output_ids(input);
    sites
        .candidates(scalars)
        .into_iter()
        .filter(|&common| binds_to_input(scalars, common, input, &visible, None))
        .collect()
}

fn projection_props(
    input: &OptimizedOperatorNode,
    op: &Operator,
    scalars: &ScalarArena,
) -> super::optimized_tree::PlanExecutionProps {
    let child = &input.execution_props.output_property;
    super::optimized_tree::PlanExecutionProps {
        child_output_properties: vec![child.clone()],
        output_property: super::derive::derive_output(op, scalars, &[child]),
        required_property: input.execution_props.required_property.clone(),
        ..Default::default()
    }
}

fn append_common_stats(stats: &mut Statistics, items: &[ScalarProjectItem], scalars: &ScalarArena) {
    for item in items {
        let id = item.output_column_id;
        stats.column_statistics.insert(
            id,
            super::statistics::ColumnStatistic::for_type(scalars.data_type(item.expr)),
        );
        stats.row_layout.push(id);
    }
}

fn synthetic_project_explain_stats(
    op: &Operator,
    stats: &Statistics,
    child: &OptimizedOperatorNode,
    scalars: &ScalarArena,
    cost_options: &CostOptions,
) -> OptimizerExplainStats {
    let child_stats = [&child.stats];
    let cost_input = CostInput {
        op,
        own_stats: stats,
        child_stats: &child_stats,
        alt_kind: &crate::optimizer::derive::PropertyAlternativeKind::Default,
        scalars: Some(scalars),
        stats_input: None,
        options: cost_options,
    };
    OptimizerExplainStats {
        cost_estimate: Some(compute_cost_estimate(&cost_input).sanitized()),
        ..Default::default()
    }
}

fn rewritten_node_explain_stats(
    node: &OptimizedOperatorNode,
    scalars: &ScalarArena,
    cost_options: &CostOptions,
) -> OptimizerExplainStats {
    let child_stats = node
        .children
        .iter()
        .map(|child| &child.stats)
        .collect::<Vec<_>>();
    let cost_input = CostInput {
        op: &node.op,
        own_stats: &node.stats,
        child_stats: &child_stats,
        alt_kind: &crate::optimizer::derive::PropertyAlternativeKind::Default,
        scalars: Some(scalars),
        stats_input: None,
        options: cost_options,
    };
    OptimizerExplainStats {
        cost_estimate: Some(compute_cost_estimate(&cost_input).sanitized()),
        reorder_cost: node.explain_stats.reorder_cost.clone(),
        ..Default::default()
    }
}

fn wrap_project_around_child(
    child: &mut OptimizedOperatorNode,
    prelude: Vec<ScalarProjectItem>,
    scalars: &mut ScalarArena,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let original = child.clone();
    let available = available_output_ids(&original);
    let mut passthrough_columns = original
        .output_columns
        .iter()
        .filter(|column| available.contains(&column.column_id))
        .cloned()
        .collect::<Vec<_>>();
    let mut seen_passthrough = passthrough_columns
        .iter()
        .map(|column| column.column_id)
        .collect::<HashSet<_>>();
    for column in repeat_virtual_output_columns(&original) {
        if available.contains(&column.column_id) && seen_passthrough.insert(column.column_id) {
            passthrough_columns.push(column);
        }
    }
    let mut items = Vec::with_capacity(passthrough_columns.len() + prelude.len());
    for column in &passthrough_columns {
        let expr = scalars.intern_observed(
            ScalarNode::ColumnRef(column.column_id),
            column.value_type.clone(),
            control,
        )?;
        items.push(ScalarProjectItem {
            expr,
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        });
    }
    items.extend(prelude.iter().cloned());

    let mut output_columns = passthrough_columns;
    output_columns.extend(
        prelude
            .iter()
            .map(|item| output_column_for_project_item(scalars, item)),
    );
    let op = Operator::PhysicalProject(crate::optimizer::operator::ProjectOp {
        items,
        output_qualifier: None,
    });
    let mut stats = original.stats.clone();
    append_common_stats(&mut stats, &prelude, scalars);
    let execution_props = projection_props(&original, &op, scalars);
    let explain_stats =
        synthetic_project_explain_stats(&op, &stats, &original, scalars, cost_options);

    *child = OptimizedOperatorNode {
        op,
        stats,
        explain_stats,
        output_columns,
        execution_props,
        children: vec![original],
    };

    Ok(())
}

fn insert_or_reuse_project_below(
    child: &mut OptimizedOperatorNode,
    prelude: Vec<ScalarProjectItem>,
    scalars: &mut ScalarArena,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if prelude.is_empty() {
        return Ok(());
    }

    let can_reuse_project = match (&child.op, child.children.as_slice()) {
        (Operator::PhysicalProject(project), [input]) => {
            let visible = available_output_ids(input);
            prelude
                .iter()
                .all(|item| binds_to_input(scalars, item.expr, input, &visible, Some(project)))
        }
        _ => false,
    };
    if can_reuse_project {
        if let Operator::PhysicalProject(project) = &mut child.op {
            child.output_columns.extend(
                prelude
                    .iter()
                    .map(|item| output_column_for_project_item(scalars, item)),
            );
            append_common_stats(&mut child.stats, &prelude, scalars);
            project.items.extend(prelude);
        }
        child.explain_stats = synthetic_project_explain_stats(
            &child.op,
            &child.stats,
            &child.children[0],
            scalars,
            cost_options,
        );
        return Ok(());
    }

    wrap_project_around_child(child, prelude, scalars, cost_options, control)?;

    Ok(())
}

fn output_column_set(node: &OptimizedOperatorNode) -> HashSet<ColumnId> {
    node.output_columns
        .iter()
        .map(|column| column.column_id)
        .collect()
}

fn side_subset(scalars: &ScalarArena, id: ScalarId, side_columns: &HashSet<ColumnId>) -> bool {
    let Some(refs) = scalar_expr::collect_column_ids_strict(scalars, id) else {
        return false;
    };
    !refs.is_empty()
        && refs
            .iter()
            .all(|column_id| side_columns.contains(column_id))
}

fn rewrite_project(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let Operator::PhysicalProject(project) = &node.op else {
        return Ok(());
    };
    let roots = project
        .items
        .iter()
        .map(|item| item.expr)
        .collect::<Vec<_>>();
    let [child] = node.children.as_slice() else {
        return Ok(());
    };
    let sites = UseSites::inspect(scalars, roots.iter().copied().map(UseRoot::value), control)?;
    let commons = candidates_for_input(scalars, &sites, child);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalProject(project) = &mut node.op else {
        unreachable!("checked project operator above");
    };
    for item in &mut project.items {
        item.expr = substitution.apply(scalars, item.expr)?;
    }

    let input_refs = collect_column_refs(scalars, &roots);
    let child = node.children.remove(0);
    let mut child_project_items = input_refs
        .iter()
        .map(|&(column_id, ref value_type)| {
            let expr = scalars.intern_observed(
                ScalarNode::ColumnRef(column_id),
                value_type.clone(),
                control,
            )?;
            let child_column = child
                .output_columns
                .iter()
                .find(|column| column.column_id == column_id);
            Ok(ScalarProjectItem {
                expr,
                output_name: child_column
                    .map(|column| column.name.clone())
                    .unwrap_or_else(|| column_id.to_string()),
                output_column_id: column_id,
                expr_display: None,
            })
        })
        .collect::<Result<Vec<_>, SqlCompileError>>()?;
    let mut child_project_output_columns = input_refs
        .iter()
        .map(|&(column_id, ref value_type)| {
            let child_column = child
                .output_columns
                .iter()
                .find(|column| column.column_id == column_id);
            OutputColumn {
                column_id,
                name: child_column
                    .map(|column| column.name.clone())
                    .unwrap_or_else(|| column_id.to_string()),
                value_type: child_column
                    .map(|column| column.value_type.clone())
                    .unwrap_or_else(|| value_type.clone()),

                is_internal: child_column
                    .map(|column| column.is_internal)
                    .unwrap_or(false),
            }
        })
        .collect::<Vec<_>>();
    child_project_output_columns.extend(prelude.iter().map(|item| OutputColumn {
        column_id: item.output_column_id,
        name: item.output_name.clone(),
        value_type: scalars.value_type(item.expr).clone(),

        is_internal: true,
    }));
    child_project_items.extend(prelude);
    let stats =
        super::stats::project_statistics(scalars, child.stats.clone(), &child_project_items);
    let op = Operator::PhysicalProject(crate::optimizer::operator::ProjectOp {
        items: child_project_items,
        output_qualifier: None,
    });
    let execution_props = projection_props(&child, &op, scalars);
    let explain_stats = synthetic_project_explain_stats(&op, &stats, &child, scalars, cost_options);

    let cse_project = OptimizedOperatorNode {
        op,
        stats,
        explain_stats,
        output_columns: child_project_output_columns,
        execution_props,
        children: vec![child],
    };
    node.children.push(cse_project);
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

    Ok(())
}

fn rewrite_filter(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let Operator::PhysicalFilter(filter) = &node.op else {
        return Ok(());
    };
    let [child] = node.children.as_slice() else {
        return Ok(());
    };
    let sites = UseSites::inspect(
        scalars,
        [UseRoot::new(filter.predicate, EvaluationDemand::TruthOnly)],
        control,
    )?;
    let commons = candidates_for_input(scalars, &sites, child);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalFilter(filter) = &mut node.op else {
        unreachable!("checked filter operator above");
    };
    filter.predicate = substitution.apply(scalars, filter.predicate)?;
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;
    restore_output(node, None, scalars, cost_options, control)?;

    Ok(())
}

fn rewrite_aggregate(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 1 {
        return Ok(());
    }
    let Operator::PhysicalHashAggregate(aggregate) = &node.op else {
        return Ok(());
    };
    let mut roots = aggregate.group_by.clone();
    for (spec, state) in aggregate.aggregates.iter().zip(&aggregate.state_inputs) {
        if state.is_some() || spec.source.has_projected_inputs() {
            continue;
        }
        roots.extend(spec.source.arguments().iter().copied());
        roots.extend(spec.source.order_by().iter().map(|key| key.expr));
    }
    let sites = UseSites::inspect(scalars, roots.into_iter().map(UseRoot::value), control)?;
    let commons = candidates_for_input(scalars, &sites, &node.children[0]);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalHashAggregate(aggregate) = &mut node.op else {
        unreachable!("checked aggregate operator above");
    };
    for group_by in &mut aggregate.group_by {
        *group_by = substitution.apply(scalars, *group_by)?;
    }
    for (spec, state) in aggregate.aggregates.iter_mut().zip(&aggregate.state_inputs) {
        if state.is_some() || spec.source.has_projected_inputs() {
            continue;
        }
        spec.source.rewrite_channels(|arguments, order_by| {
            for arg in arguments {
                *arg = substitution.apply(scalars, *arg)?;
            }
            for key in order_by {
                key.expr = substitution.apply(scalars, key.expr)?;
            }
            Ok::<_, SqlCompileError>(())
        })?;
    }
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

    Ok(())
}

fn rewrite_join(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 2 {
        return Ok(());
    }
    let (kind, condition, demand) = match &node.op {
        Operator::PhysicalHashJoin(join) => (
            join.join_type,
            *join.condition.residual(),
            if join.condition.is_null_aware() {
                EvaluationDemand::Value
            } else {
                EvaluationDemand::TruthOnly
            },
        ),
        Operator::PhysicalNestLoopJoin(join) => (
            join.join_type,
            join.condition,
            if matches!(
                join.join_type,
                crate::common::JoinKind::NullAwareLeftAnti
                    | crate::common::JoinKind::LeftMark { .. }
            ) {
                EvaluationDemand::Value
            } else {
                EvaluationDemand::TruthOnly
            },
        ),
        _ => return Ok(()),
    };
    let Some(condition) = condition else {
        return Ok(());
    };

    let left_columns = output_column_set(&node.children[0]);
    let right_columns = output_column_set(&node.children[1]);
    let sites = UseSites::inspect(scalars, [UseRoot::new(condition, demand)], control)?;
    let commons = sites.candidates(scalars);
    let left_visible = available_output_ids(&node.children[0]);
    let right_visible = available_output_ids(&node.children[1]);
    let mut left_commons = Vec::new();
    let mut right_commons = Vec::new();
    for common in commons {
        match (
            side_subset(scalars, common, &left_columns),
            side_subset(scalars, common, &right_columns),
        ) {
            (true, false)
                if binds_to_input(scalars, common, &node.children[0], &left_visible, None) =>
            {
                left_commons.push(common)
            }
            (false, true)
                if binds_to_input(scalars, common, &node.children[1], &right_visible, None) =>
            {
                right_commons.push(common)
            }
            _ => {}
        }
    }
    if left_commons.is_empty() && right_commons.is_empty() {
        return Ok(());
    }

    let mut subst = HashMap::new();
    if !left_commons.is_empty() {
        let (prelude, side_subst) = build_commons(scalars, factory, &left_commons, control)?;
        subst.extend(side_subst);
        insert_or_reuse_project_below(
            &mut node.children[0],
            prelude,
            scalars,
            cost_options,
            control,
        )?;
    }
    if !right_commons.is_empty() {
        let (prelude, side_subst) = build_commons(scalars, factory, &right_commons, control)?;
        subst.extend(side_subst);
        insert_or_reuse_project_below(
            &mut node.children[1],
            prelude,
            scalars,
            cost_options,
            control,
        )?;
    }

    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let new_condition = substitution.apply(scalars, condition)?;
    match &mut node.op {
        Operator::PhysicalHashJoin(join) => *join.condition.residual_mut() = Some(new_condition),
        Operator::PhysicalNestLoopJoin(join) => join.condition = Some(new_condition),
        _ => unreachable!("checked join operator above"),
    }
    if let crate::common::JoinKind::LeftMark { .. } = kind
        && !left_commons.is_empty()
    {
        restore_output(node, kind.mark_output(), scalars, cost_options, control)?;
    } else {
        node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);
    }
    Ok(())
}

/// A pass-through operator emits its entire input. A mark join emits the
/// entire probe plus the mark. End temporary values at their last consumer
/// so that a later join or exchange sees the original public layout.
fn restore_output(
    node: &mut OptimizedOperatorNode,
    mark: Option<OutputColumn>,
    scalars: &mut ScalarArena,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut items = Vec::with_capacity(node.output_columns.len());
    for column in &node.output_columns {
        items.push(ScalarProjectItem {
            expr: scalars.intern_observed(
                ScalarNode::ColumnRef(column.column_id),
                column.value_type.clone(),
                control,
            )?,
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        });
    }
    let op = Operator::PhysicalProject(crate::optimizer::operator::ProjectOp {
        items,
        output_qualifier: None,
    });
    let execution_props = projection_props(node, &op, scalars);
    let stats = node.stats.clone();
    let mut expanded = node.children[0].output_columns.clone();
    expanded.extend(mark);
    let output_columns = std::mem::replace(&mut node.output_columns, expanded);
    node.stats.row_layout = node.output_columns.iter().map(|c| c.column_id).collect();
    for (&id, stat) in &node.children[0].stats.column_statistics {
        node.stats
            .column_statistics
            .entry(id)
            .or_insert_with(|| stat.clone());
    }
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);
    let explain_stats = synthetic_project_explain_stats(&op, &stats, node, scalars, cost_options);
    let join = std::mem::replace(
        node,
        OptimizedOperatorNode {
            op,
            stats,
            explain_stats,
            execution_props,
            output_columns,
            children: Vec::new(),
        },
    );
    node.children.push(join);
    Ok(())
}

fn rewrite_sort(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 1 {
        return Ok(());
    }
    let Operator::PhysicalSort(sort) = &node.op else {
        return Ok(());
    };
    let mut roots = sort.items.iter().map(|key| key.expr).collect::<Vec<_>>();
    roots.extend(sort.analytic_partition_exprs.iter().copied());
    let sites = UseSites::inspect(scalars, roots.into_iter().map(UseRoot::value), control)?;
    let commons = candidates_for_input(scalars, &sites, &node.children[0]);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalSort(sort) = &mut node.op else {
        unreachable!("checked sort operator above");
    };
    for key in &mut sort.items {
        key.expr = substitution.apply(scalars, key.expr)?;
    }
    for expr in &mut sort.analytic_partition_exprs {
        *expr = substitution.apply(scalars, *expr)?;
    }
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;
    restore_output(node, None, scalars, cost_options, control)?;

    Ok(())
}

fn rewrite_topn(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 1 {
        return Ok(());
    }
    let Operator::PhysicalTopN(topn) = &node.op else {
        return Ok(());
    };
    let roots = topn.items.iter().map(|key| key.expr).collect::<Vec<_>>();
    let sites = UseSites::inspect(scalars, roots.into_iter().map(UseRoot::value), control)?;
    let commons = candidates_for_input(scalars, &sites, &node.children[0]);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalTopN(topn) = &mut node.op else {
        unreachable!("checked topn operator above");
    };
    for key in &mut topn.items {
        key.expr = substitution.apply(scalars, key.expr)?;
    }
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;
    restore_output(node, None, scalars, cost_options, control)?;

    Ok(())
}

fn rewrite_window(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 1 {
        return Ok(());
    }
    let Operator::PhysicalWindow(window) = &node.op else {
        return Ok(());
    };
    let mut roots = Vec::new();
    for spec in &window.window_exprs {
        roots.extend(spec.args.iter().copied());
        roots.extend(spec.partition_by.iter().copied());
        roots.extend(spec.order_by.iter().map(|key| key.expr));
    }
    let sites = UseSites::inspect(scalars, roots.into_iter().map(UseRoot::value), control)?;
    let commons = candidates_for_input(scalars, &sites, &node.children[0]);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalWindow(window) = &mut node.op else {
        unreachable!("checked window operator above");
    };
    for spec in &mut window.window_exprs {
        for arg in &mut spec.args {
            *arg = substitution.apply(scalars, *arg)?;
        }
        for partition in &mut spec.partition_by {
            *partition = substitution.apply(scalars, *partition)?;
        }
        for key in &mut spec.order_by {
            key.expr = substitution.apply(scalars, key.expr)?;
        }
    }
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

    Ok(())
}

fn rewrite_change_event_expand(
    node: &mut OptimizedOperatorNode,
    scalars: &mut ScalarArena,
    factory: &mut ColumnRefFactory,
    cost_options: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if node.children.len() != 1 {
        return Ok(());
    }
    let Operator::PhysicalChangeEventExpand(expand) = &node.op else {
        return Ok(());
    };
    let mut roots = Vec::new();
    for event in &expand.events {
        roots.extend(
            event
                .predicate
                .map(|expr| UseRoot::new(expr, EvaluationDemand::TruthOnly)),
        );
        roots.extend(
            event
                .assignments
                .iter()
                .filter_map(|assignment| assignment.expr.map(UseRoot::selected_value)),
        );
    }
    let sites = UseSites::inspect(scalars, roots, control)?;
    let commons = candidates_for_input(scalars, &sites, &node.children[0]);
    if commons.is_empty() {
        return Ok(());
    }

    let (prelude, subst) = build_commons(scalars, factory, &commons, control)?;
    let substitution = Substitution {
        replacements: &subst,
        unchanged_arguments: sites.unchanged_call_arguments(),
        control,
    };
    let Operator::PhysicalChangeEventExpand(expand) = &mut node.op else {
        unreachable!("checked change-event expand operator above");
    };
    for event in &mut expand.events {
        if let Some(predicate) = event.predicate {
            event.predicate = Some(substitution.apply(scalars, predicate)?);
        }
        for assignment in &mut event.assignments {
            if let Some(expr) = assignment.expr {
                assignment.expr = Some(substitution.apply(scalars, expr)?);
            }
        }
    }
    insert_or_reuse_project_below(
        &mut node.children[0],
        prelude,
        scalars,
        cost_options,
        control,
    )?;

    Ok(())
}

#[cfg(test)]
mod tests;
