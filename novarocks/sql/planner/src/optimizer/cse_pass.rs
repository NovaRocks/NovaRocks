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
use crate::optimizer::cost::{CostInput, CostOptions, broadcast_decision, compute_cost_estimate};
use crate::optimizer::operator::{Operator, ScalarProjectItem};
use crate::optimizer::optimized_tree::{OptimizedOperatorNode, OptimizerExplainStats};
use crate::optimizer::options::OptimizerOptions;
use crate::optimizer::property::PhysicalPropertySet;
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
        rewrite_node(root, scalars, factory, &options.cost_options, control)?;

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

fn subtree_size(scalars: &ScalarArena, id: ScalarId) -> usize {
    1 + child_ids(scalars, id)
        .into_iter()
        .map(|child| subtree_size(scalars, child))
        .sum::<usize>()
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
    if guards.insert(id) {
        for child in child_ids(scalars, id) {
            guard_subtree(scalars, child, guards);
        }
    }
}

fn collect_cse_semantic_guard_ids(
    scalars: &ScalarArena,
    id: ScalarId,
    guards: &mut HashSet<ScalarId>,
) {
    use crate::common::BooleanOp::{ExpandedConjunction, ExpandedNegatedConjunction};

    if let ScalarNode::BooleanConnective {
        op: ExpandedConjunction | ExpandedNegatedConjunction,
        left,
        right,
    } = scalars.node(id)
    {
        // The generated comparison calls and their conjunction occupy one
        // source control position. Keep that shape even when one comparison
        // also appears independently in this operator.
        guards.extend([id, *left, *right]);
    }
    if let Some((probe, _)) = crate::common::binary_operator::scalar_in_list(scalars, id)
        && is_complex_data_type(scalars.data_type(probe))
        && !scalar_contains_column_ref(scalars, probe)
    {
        guard_subtree(scalars, probe, guards);
    }
    for child in child_ids(scalars, id) {
        collect_cse_semantic_guard_ids(scalars, child, guards);
    }
}

fn scalar_contains_column_ref(scalars: &ScalarArena, id: ScalarId) -> bool {
    match scalars.node(id) {
        ScalarNode::ColumnRef(_) => true,
        _ => child_ids(scalars, id)
            .into_iter()
            .any(|child| scalar_contains_column_ref(scalars, child)),
    }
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
        collect_column_refs_inner(scalars, root, &mut seen, &mut refs);
    }
    refs
}

fn collect_column_refs_inner(
    scalars: &ScalarArena,
    id: ScalarId,
    seen: &mut HashSet<ColumnId>,
    refs: &mut Vec<(ColumnId, novarocks_scalar_types::FunctionValueType)>,
) {
    match scalars.node(id) {
        ScalarNode::ColumnRef(column_id) => {
            if seen.insert(*column_id) {
                refs.push((*column_id, scalars.value_type(id).clone()));
            }
        }
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => {
            collect_column_refs_inner(scalars, *left, seen, refs);
            collect_column_refs_inner(scalars, *right, seen, refs);
        }
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => collect_column_refs_inner(scalars, *child, seen, refs),
        ScalarNode::FunctionCall { args, .. } => {
            for &arg in args {
                collect_column_refs_inner(scalars, arg, seen, refs);
            }
        }
        ScalarNode::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(predicate) = filter {
                collect_column_refs_inner(scalars, *predicate, seen, refs);
            }
            for &arg in args {
                collect_column_refs_inner(scalars, arg, seen, refs);
            }
            for key in order_by {
                collect_column_refs_inner(scalars, key.expr, seen, refs);
            }
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_column_refs_inner(scalars, *operand, seen, refs);
            }
            for (when, then) in when_then {
                collect_column_refs_inner(scalars, *when, seen, refs);
                collect_column_refs_inner(scalars, *then, seen, refs);
            }
            if let Some(else_expr) = else_expr {
                collect_column_refs_inner(scalars, *else_expr, seen, refs);
            }
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for &arg in args {
                collect_column_refs_inner(scalars, arg, seen, refs);
            }
            for &partition in partition_by {
                collect_column_refs_inner(scalars, partition, seen, refs);
            }
            for key in order_by {
                collect_column_refs_inner(scalars, key.expr, seen, refs);
            }
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            collect_column_refs_inner(scalars, *body, seen, refs);
        }
        ScalarNode::Literal(_)
        | ScalarNode::Constant(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_) => {}
    }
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
        Operator::PhysicalScan(scan) => {
            let required = scan
                .required_columns
                .as_ref()
                .map(|columns| columns.iter().copied().collect::<HashSet<_>>());
            scan.columns
                .iter()
                .filter(|column| match &required {
                    Some(required) => required.contains(&column.column_id),
                    None => true,
                })
                .map(|column| column.column_id)
                .collect()
        }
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
        Operator::PhysicalHashJoin(_) | Operator::PhysicalNestLoopJoin(_) => {
            let child_ids = node
                .children
                .iter()
                .flat_map(available_output_ids)
                .collect::<HashSet<_>>();
            let declared = node
                .output_columns
                .iter()
                .map(|column| column.column_id)
                .filter(|column_id| child_ids.contains(column_id))
                .collect::<HashSet<_>>();
            if declared.is_empty() {
                child_ids
            } else {
                declared
            }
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
    fn all_columns(
        scalars: &ScalarArena,
        id: ScalarId,
        visit: &impl Fn(ScalarId, ColumnId) -> bool,
    ) -> bool {
        let dependencies = match scalars.node(id) {
            ScalarNode::ColumnRef(column) => return visit(id, *column),
            ScalarNode::AggregateCall { .. }
            | ScalarNode::WindowCall { .. }
            | ScalarNode::LambdaParamRef { .. }
            | ScalarNode::Lambda { .. }
            | ScalarNode::LambdaFunction { .. } => return false,
            _ => child_ids(scalars, id),
        };
        dependencies
            .into_iter()
            .all(|child| all_columns(scalars, child, visit))
    }

    all_columns(scalars, root, &|id, column| {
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

fn synthetic_project_explain_stats(
    op: &Operator,
    stats: &Statistics,
    child: &OptimizedOperatorNode,
    output_property: &PhysicalPropertySet,
    scalars: &ScalarArena,
    cost_options: &CostOptions,
) -> OptimizerExplainStats {
    let child_stats = [&child.stats];
    let child_outputs = [&child.execution_props.output_property];
    let cost_input = CostInput {
        op,
        own_stats: stats,
        child_stats: &child_stats,
        child_outputs: &child_outputs,
        required_output: output_property,
        alt_kind: &crate::optimizer::derive::PropertyAlternativeKind::Default,
        scalars: Some(scalars),
        stats_input: None,
        options: cost_options,
    };
    OptimizerExplainStats {
        cost_estimate: Some(compute_cost_estimate(&cost_input).sanitized()),
        broadcast_decision: None,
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
    let child_outputs = node
        .children
        .iter()
        .map(|child| &child.execution_props.output_property)
        .collect::<Vec<_>>();
    let cost_input = CostInput {
        op: &node.op,
        own_stats: &node.stats,
        child_stats: &child_stats,
        child_outputs: &child_outputs,
        required_output: &node.execution_props.output_property,
        alt_kind: &crate::optimizer::derive::PropertyAlternativeKind::Default,
        scalars: Some(scalars),
        stats_input: None,
        options: cost_options,
    };
    OptimizerExplainStats {
        cost_estimate: Some(compute_cost_estimate(&cost_input).sanitized()),
        broadcast_decision: if matches!(node.op, Operator::PhysicalHashJoin(_)) {
            broadcast_decision(&cost_input)
        } else {
            None
        },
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
    let stats = original.stats.clone();
    let execution_props = original.execution_props.clone();
    let explain_stats = synthetic_project_explain_stats(
        &op,
        &stats,
        &original,
        &execution_props.output_property,
        scalars,
        cost_options,
    );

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
            project.items.extend(prelude);
        }
        child.explain_stats = synthetic_project_explain_stats(
            &child.op,
            &child.stats,
            &child.children[0],
            &child.execution_props.output_property,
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
    let op = Operator::PhysicalProject(crate::optimizer::operator::ProjectOp {
        items: child_project_items,
        output_qualifier: None,
    });
    let stats = child.stats.clone();
    let execution_props = child.execution_props.clone();
    let explain_stats = synthetic_project_explain_stats(
        &op,
        &stats,
        &child,
        &execution_props.output_property,
        scalars,
        cost_options,
    );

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
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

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
    let (condition, demand) = match &node.op {
        Operator::PhysicalHashJoin(join) => (
            *join.condition.residual(),
            if join.condition.is_null_aware() {
                EvaluationDemand::Value
            } else {
                EvaluationDemand::TruthOnly
            },
        ),
        Operator::PhysicalNestLoopJoin(join) => (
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
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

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
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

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
    node.explain_stats = rewritten_node_explain_stats(node, scalars, cost_options);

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
mod tests {
    use arrow::datatypes::{DataType, Field, Fields};
    use std::{collections::HashSet, sync::Arc};

    use crate::column_id::{ColumnId, ColumnRefFactory};
    use crate::common::OutputColumn;
    use crate::common::{BinOp, JoinKind, LiteralValue};
    use crate::optimizer::operator::{
        AggMode, AggregateOutputLayout, FilterOp, JoinDistribution, Operator,
        PhysicalDistributionOp, PhysicalHashAggregateOp, PhysicalHashJoinEqCondition,
        PhysicalHashJoinOp, PhysicalNestLoopJoinOp, ProjectOp, RepeatOp, ScalarAggregateSpec,
        ScalarProjectItem, ScalarWindowSpec, SortOp, TopNOp, TopNPhase, ValuesOp, WindowOp,
    };
    use crate::optimizer::optimized_tree::{
        OptimizedOperatorNode, OptimizerExplainStats, PlanExecutionProps,
    };
    use crate::optimizer::property::DistributionSpec;
    use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode, SortKey};
    use crate::optimizer::statistics::{CostEstimate, Statistics};

    use super::pick_commons;

    fn col(arena: &mut ScalarArena, id: u32) -> ScalarId {
        arena.intern(
            ScalarNode::ColumnRef(ColumnId(id)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        )
    }

    fn bitwise_call(
        arena: &mut ScalarArena,
        name: &str,
        left: ScalarId,
        right: ScalarId,
    ) -> ScalarId {
        use novarocks_functions::{
            FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType,
        };
        let arguments = [left, right].map(|argument| FunctionArgument::Value {
            value_type: arena.value_type(argument).clone(),
            constant: None,
        });
        let selected = test_metadata![Numeric]
            .resolve_bound_user(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 2,
                    expected_result_type: None,
                },
                crate::optimizer::test_optimizer_control(),
            )
            .expect("positive CSE fixtures select an installed total scalar call");
        let FunctionResultType::Scalar(result) = &selected.selected.result_type else {
            panic!("expected a scalar CSE fixture");
        };
        let result = result.clone();
        let volatility = selected.semantics.volatility;
        let binding = crate::binding::SqlFunctionBinding::from_plan(
            crate::optimizer::BINDING_AUTHORITY,
            selected,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        arena.intern(
            ScalarNode::FunctionCall {
                name: name.to_owned(),
                args: vec![left, right],
                binding,
                distinct: false,
                volatility,
            },
            result,
        )
    }

    fn bit_or(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
        bitwise_call(arena, "bitwise_or", left, right)
    }

    fn bit_and(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
        bitwise_call(arena, "bitwise_and", left, right)
    }

    fn lt(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
        arena.test_intern_operator(
            BinOp::Lt,
            left,
            right,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
    }

    fn call_pair(arena: &ScalarArena, expr: ScalarId, function: &str) -> [ScalarId; 2] {
        let ScalarNode::FunctionCall { args, binding, .. } = arena.node(expr) else {
            panic!("expected an installed call to {function}");
        };
        assert_eq!(binding.function_id.as_str(), function);
        args.as_slice().try_into().expect("binary original call")
    }

    fn assert_shared_comparison_input(
        arena: &ScalarArena,
        first: ScalarId,
        second: ScalarId,
        column: ColumnId,
    ) {
        let [lower_probe, _] = call_pair(arena, first, "builtin.scalar/__operator_less_than/v1");
        let [upper_probe, _] = call_pair(arena, second, "builtin.scalar/__operator_less_than/v1");
        for probe in [lower_probe, upper_probe] {
            assert!(matches!(arena.node(probe), ScalarNode::ColumnRef(id) if *id == column));
        }
    }

    fn and(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
        arena.intern(
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left,
                right,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
        )
    }

    fn int_lit(arena: &mut ScalarArena, value: i64) -> ScalarId {
        arena.intern(
            ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )
    }

    fn double_lit(arena: &mut ScalarArena, value: i64) -> ScalarId {
        arena.intern(
            ScalarNode::Literal(HashableLiteral(LiteralValue::Float(value as f64))),
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        )
    }

    fn call(
        arena: &mut ScalarArena,
        name: &str,
        args: Vec<ScalarId>,
        volatility: crate::functions::FunctionVolatility,
    ) -> ScalarId {
        let binding = crate::optimizer::scalar::test_function_binding(
            arena,
            name,
            &args,
            DataType::Float64,
            true,
            volatility,
        );
        arena.intern(
            ScalarNode::FunctionCall {
                binding,
                name: name.to_string(),
                args,
                distinct: false,
                volatility,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),
        )
    }

    fn cast(arena: &mut ScalarArena, child: ScalarId) -> ScalarId {
        arena.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child,
                target: DataType::Float64,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),
        )
    }

    fn project_item(expr: ScalarId, output_column_id: u32, output_name: &str) -> ScalarProjectItem {
        ScalarProjectItem {
            expr,
            output_name: output_name.to_string(),
            output_column_id: ColumnId(output_column_id),
            expr_display: None,
        }
    }

    fn output_column(column_id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId(column_id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }
    }

    fn values_node(columns: Vec<OutputColumn>) -> OptimizedOperatorNode {
        OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: columns.clone(),
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: columns,
            execution_props: PlanExecutionProps::default(),
        }
    }

    fn seed_factory_above_plan(factory: &mut ColumnRefFactory, root: &OptimizedOperatorNode) {
        let next_id = super::max_existing_column_id(root).saturating_add(1);
        while factory.peek_next_id() < next_id {
            let raw = factory.peek_next_id();
            factory.create(
                None,
                format!("__test_seed_{raw}"),
                novarocks_scalar_types::FunctionValueType::new(DataType::Null, true),
            );
        }
    }

    fn sort_key(expr: ScalarId) -> SortKey {
        SortKey {
            expr,
            asc: true,
            nulls_first: true,
            display: None,
        }
    }

    #[test]
    fn repeated_total_call_is_common_candidate() {
        let mut arena = ScalarArena::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let a_or_b = bit_or(&mut arena, a, b);
        let root = bit_or(&mut arena, a_or_b, a);

        assert_eq!(pick_commons(&arena, &[a_or_b, root]), vec![a_or_b]);
    }

    #[test]
    fn repeated_columns_are_not_common_candidates() {
        let mut arena = ScalarArena::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let root = bit_or(&mut arena, a, b);

        assert_eq!(pick_commons(&arena, &[a, root]), Vec::<ScalarId>::new());
    }

    #[test]
    fn volatile_functions_are_not_common_candidates() {
        let mut arena = ScalarArena::new();
        let binding = crate::optimizer::scalar::test_function_binding(
            &arena,
            "rand",
            &[],
            DataType::Float64,
            false,
            crate::functions::FunctionVolatility::Volatile,
        );
        let rand = arena.intern(
            ScalarNode::FunctionCall {
                binding,
                volatility: crate::functions::FunctionVolatility::Volatile,
                name: "rand".to_string(),
                args: vec![],
                distinct: false,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        );

        assert_eq!(pick_commons(&arena, &[rand, rand]), Vec::<ScalarId>::new());
    }

    #[test]
    fn repeated_current_timestamp_is_not_common_candidate() {
        let mut arena = ScalarArena::new();
        let current_timestamp = call(
            &mut arena,
            "current_timestamp",
            vec![],
            crate::functions::FunctionVolatility::Volatile,
        );

        assert_eq!(
            pick_commons(&arena, &[current_timestamp, current_timestamp]),
            Vec::<ScalarId>::new()
        );
    }

    #[test]
    fn complex_literal_in_list_lhs_is_not_common_candidate() {
        let mut arena = ScalarArena::new();
        let null = arena.intern(
            ScalarNode::Literal(HashableLiteral(LiteralValue::Null)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Null, true),
        );
        let null_array_type = DataType::List(Arc::new(Field::new("item", DataType::Null, true)));
        let binding = crate::optimizer::scalar::test_function_binding(
            &arena,
            "__array_literal",
            &[null],
            null_array_type.clone(),
            false,
            crate::functions::FunctionVolatility::Immutable,
        );
        let null_array = arena.intern(
            ScalarNode::FunctionCall {
                binding,
                volatility: crate::functions::FunctionVolatility::Immutable,
                name: "__array_literal".to_string(),
                args: vec![null],
                distinct: false,
            },
            novarocks_scalar_types::FunctionValueType::new(null_array_type, false),
        );
        let map_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Arc::new(Field::new("key", DataType::Int32, false)),
                    Arc::new(Field::new("value", DataType::Int32, true)),
                ])),
                false,
            )),
            false,
        );
        let array_map_type = DataType::List(Arc::new(Field::new("item", map_type, true)));
        let cast_null_array = arena.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child: null_array,
                target: array_map_type.clone(),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(array_map_type.clone(), false),
        );
        let candidate = arena.intern(
            ScalarNode::ColumnRef(ColumnId(10)),
            novarocks_scalar_types::FunctionValueType::new(array_map_type.clone(), true),
        );
        let in_list = crate::common::binary_operator::intern_test_predicate(
            &mut arena,
            novarocks_scalar_types::OperatorFunction::InList,
            vec![cast_null_array, candidate],
        );
        let not_in_list = crate::common::binary_operator::intern_test_predicate(
            &mut arena,
            novarocks_scalar_types::OperatorFunction::BooleanNot,
            vec![in_list],
        );

        assert_eq!(
            pick_commons(&arena, &[in_list, not_in_list]),
            Vec::<ScalarId>::new()
        );
    }

    #[test]
    fn nested_non_deterministic_expression_is_not_common_candidate() {
        let mut arena = ScalarArena::new();
        let a = arena.intern(
            ScalarNode::ColumnRef(ColumnId(1)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),
        );
        let rand = call(
            &mut arena,
            "rand",
            vec![],
            crate::functions::FunctionVolatility::Volatile,
        );
        let rand_plus_a = arena.test_intern_operator(
            BinOp::Add,
            rand,
            a,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );

        assert_eq!(
            pick_commons(&arena, &[rand_plus_a, rand_plus_a]),
            Vec::<ScalarId>::new()
        );
    }

    #[test]
    fn repeated_cast_column_ref_is_not_common_candidate() {
        let mut arena = ScalarArena::new();
        let a = col(&mut arena, 1);
        let cast_a = cast(&mut arena, a);

        assert_eq!(
            pick_commons(&arena, &[cast_a, cast_a]),
            Vec::<ScalarId>::new()
        );
    }

    #[test]
    fn equal_size_candidates_follow_first_seen_order() {
        let mut arena = ScalarArena::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let c = col(&mut arena, 3);
        let d = col(&mut arena, 4);
        let c_or_d = bit_or(&mut arena, c, d);
        let a_or_b = bit_or(&mut arena, a, b);

        assert_eq!(
            pick_commons(&arena, &[c_or_d, a_or_b, c_or_d, a_or_b]),
            vec![c_or_d, a_or_b]
        );
    }

    #[test]
    fn substitute_replaces_common_and_reinterns() {
        let mut arena = ScalarArena::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let a_or_b = bit_or(&mut arena, a, b);
        let cse_ref = arena.intern(
            ScalarNode::ColumnRef(ColumnId(99)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let mut subst = std::collections::HashMap::new();
        subst.insert(a_or_b, cse_ref);

        let root = bit_or(&mut arena, a_or_b, a);
        let rewritten = super::Substitution {
            replacements: &subst,
            unchanged_arguments: &HashSet::new(),
            control: crate::optimizer::test_optimizer_control(),
        }
        .apply(&mut arena, root)
        .unwrap();

        let [left, right] = call_pair(&arena, rewritten, "builtin.scalar/bitwise_or/v1");
        assert!(matches!(
            arena.node(left),
            ScalarNode::ColumnRef(ColumnId(99))
        ));
        assert!(matches!(
            arena.node(right),
            ScalarNode::ColumnRef(ColumnId(1))
        ));
    }

    #[test]
    fn build_commons_keeps_prelude_items_independent() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let a_or_b = bit_or(&mut arena, a, b);
        let doubled = bit_or(&mut arena, a_or_b, a_or_b);

        let (items, subst) = super::build_commons(
            &mut arena,
            &mut factory,
            &[a_or_b, doubled],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(items.len(), 2);
        let first_cse = items[0].output_column_id;
        let operands = call_pair(&arena, items[1].expr, "builtin.scalar/bitwise_or/v1");
        for operand in operands {
            assert!(!matches!(arena.node(operand), ScalarNode::ColumnRef(id) if *id == first_cse));
            assert_eq!(operand, a_or_b);
        }
        assert!(matches!(
            arena.node(*subst.get(&doubled).expect("doubled replacement")),
            ScalarNode::ColumnRef(column_id) if *column_id == items[1].output_column_id
        ));
    }

    #[test]
    fn collect_column_refs_includes_lambda_captures() {
        let mut arena = ScalarArena::new();
        let captured = col(&mut arena, 1);
        let lambda_param = arena.intern(
            ScalarNode::LambdaParamRef {
                name: "x".to_string(),
                slot_id: 7,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let body = bit_or(&mut arena, lambda_param, captured);
        let lambda = arena.intern(
            ScalarNode::Lambda {
                params: vec!["x".to_string()],
                body,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );

        let refs = super::collect_column_refs(&arena, &[lambda]);

        assert_eq!(
            refs.into_iter()
                .map(|(column_id, _)| column_id)
                .collect::<Vec<_>>(),
            vec![ColumnId(1)]
        );
    }

    #[test]
    fn rewrite_project_factors_repeated_subexpr() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let combined = bit_or(&mut arena, a_or_b, a);
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics {
                output_row_count: 42.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(101, "a"),
                output_column(102, "b"),
                OutputColumn {
                    is_internal: true,
                    ..output_column(199, "__stale_internal")
                },
            ],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![
                    project_item(a_or_b, 110, "x"),
                    project_item(combined, 111, "y"),
                ],
                output_qualifier: None,
            }),
            children: vec![child],
            stats: Statistics {
                output_row_count: 7.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(110, "x"), output_column(111, "y")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(project) = &node.op else {
            panic!("expected physical project");
        };
        assert_eq!(project.items.len(), 2);
        assert_eq!(
            project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"]
        );
        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project");
        };
        assert_eq!(cse_project.items[2].output_name, "__cse_0");
        let common_col = cse_project.items[2].output_column_id;
        assert_eq!(
            call_pair(
                &arena,
                cse_project.items[2].expr,
                "builtin.scalar/bitwise_or/v1"
            ),
            [a, b],
        );
        assert!(matches!(
            arena.node(project.items[0].expr),
            ScalarNode::ColumnRef(column_id) if *column_id == common_col
        ));
        let [shared, original] = call_pair(
            &arena,
            project.items[1].expr,
            "builtin.scalar/bitwise_or/v1",
        );
        assert!(matches!(arena.node(shared), ScalarNode::ColumnRef(id) if *id == common_col));
        assert_eq!(original, a);
        assert_eq!(
            node.output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"],
            "Project node output_columns remains the visible result contract"
        );
        assert_eq!(
            node.children[0]
                .output_columns
                .iter()
                .map(|column| (column.name.as_str(), column.is_internal))
                .collect::<Vec<_>>(),
            vec![("a", false), ("b", false), ("__cse_0", true)]
        );
        assert_eq!(node.children[0].stats.output_row_count, 42.0);
    }

    #[test]
    fn rewrite_reserves_factory_when_behind_plan_columns() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 1);
        let child = values_node(vec![output_column(10, "stale")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![project_item(a, 10, "stale")],
                output_qualifier: None,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(10, "stale")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::options::OptimizerOptions::default_settings(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(
            factory.peek_next_id(),
            11,
            "CSE should reserve ids above existing physical plan columns"
        );
    }

    #[test]
    fn rewrite_reserves_factory_for_repeat_grouping_output_ids() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let values = values_node(vec![output_column(1, "a"), output_column(2, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![vec!["a".to_string()]],
                repeat_column_ref_ids: vec![vec![ColumnId(1)]],
                grouping_ids: vec![0, 1],
                all_rollup_columns: vec!["a".to_string()],
                all_rollup_column_ids: vec![ColumnId(1)],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![("__grouping_fn_0".to_string(), vec!["a".to_string()])],
                grouping_fn_arg_ids: vec![vec![ColumnId(1)]],
                grouping_fn_ids: vec![("__grouping_fn_0".to_string(), ColumnId(50))],
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(1, "a"), output_column(2, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        super::rewrite(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::options::OptimizerOptions::default_settings(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(
            factory.peek_next_id(),
            51,
            "CSE should reserve ids above repeat-owned grouping function columns"
        );
    }

    #[test]
    fn rewrite_uses_seeded_factory_for_new_cse_columns() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 1);
        let b = col(&mut arena, 2);
        let a_or_b = bit_or(&mut arena, a, b);
        let combined = bit_or(&mut arena, a_or_b, a);
        let values = values_node(vec![output_column(1, "a"), output_column(2, "b")]);
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![vec!["a".to_string()]],
                repeat_column_ref_ids: vec![vec![ColumnId(1)]],
                grouping_ids: vec![0, 1],
                all_rollup_columns: vec!["a".to_string()],
                all_rollup_column_ids: vec![ColumnId(1)],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![("__grouping_fn_0".to_string(), vec!["a".to_string()])],
                grouping_fn_arg_ids: vec![vec![ColumnId(1)]],
                grouping_fn_ids: vec![("__grouping_fn_0".to_string(), ColumnId(50))],
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(1, "a"), output_column(2, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![project_item(a_or_b, 3, "x"), project_item(combined, 4, "y")],
                output_qualifier: None,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(3, "x"), output_column(4, "y")],
            execution_props: PlanExecutionProps::default(),
        };

        seed_factory_above_plan(&mut factory, &node);
        super::rewrite(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::options::OptimizerOptions::default_settings(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project");
        };
        let cse_id = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .output_column_id;
        assert!(
            cse_id.0 > 50,
            "CSE output id {cse_id:?} must not collide with existing plan ids"
        );
    }

    #[test]
    fn rewrite_project_preserves_lambda_capture_input() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let c = col(&mut arena, 103);
        let b_or_c = bit_or(&mut arena, b, c);
        let combined = bit_or(&mut arena, b_or_c, b);
        let lambda_param = arena.intern(
            ScalarNode::LambdaParamRef {
                name: "x".to_string(),
                slot_id: 7,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let lambda_body = bit_or(&mut arena, lambda_param, a);
        let lambda = arena.intern(
            ScalarNode::Lambda {
                params: vec!["x".to_string()],
                body: lambda_body,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![
                    output_column(101, "a"),
                    output_column(102, "b"),
                    output_column(103, "c"),
                ],
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(101, "a"),
                output_column(102, "b"),
                output_column(103, "c"),
            ],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![
                    project_item(b_or_c, 110, "x"),
                    project_item(combined, 111, "y"),
                    project_item(lambda, 112, "lambda_capture"),
                ],
                output_qualifier: None,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(110, "x"),
                output_column(111, "y"),
                output_column(112, "lambda_capture"),
            ],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(
            node.children[0]
                .output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["b", "c", "a", "__cse_0"]
        );
    }

    #[test]
    fn insert_or_reuse_project_below_wraps_non_project_child() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let (prelude, _) = super::build_commons(
            &mut arena,
            &mut factory,
            &[a_or_b],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics {
                output_row_count: 42.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut parent = OptimizedOperatorNode {
            op: Operator::PhysicalFilter(FilterOp {
                predicate: lt(&mut arena, b, a),
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::insert_or_reuse_project_below(
            &mut parent.children[0],
            prelude,
            &mut arena,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(project) = &parent.children[0].op else {
            panic!("expected inserted physical project");
        };
        assert_eq!(
            project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "__cse_0"]
        );
        assert_eq!(
            parent.children[0]
                .output_columns
                .iter()
                .map(|column| (column.name.as_str(), column.is_internal))
                .collect::<Vec<_>>(),
            vec![("a", false), ("b", false), ("__cse_0", true)]
        );
        assert_eq!(parent.children[0].children.len(), 1);
        assert_eq!(parent.children[0].stats.output_row_count, 42.0);
    }

    #[test]
    fn insert_or_reuse_project_below_drops_stale_passthrough_metadata() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let (prelude, _) = super::build_commons(
            &mut arena,
            &mut factory,
            &[a_or_b],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let values = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics {
                output_row_count: 128.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut stale_filter = OptimizedOperatorNode {
            op: Operator::PhysicalFilter(FilterOp {
                predicate: lt(&mut arena, b, a),
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(101, "a"),
                output_column(102, "b"),
                output_column(999, "stale_not_in_child_scope"),
            ],
            execution_props: PlanExecutionProps::default(),
        };

        super::insert_or_reuse_project_below(
            &mut stale_filter,
            prelude,
            &mut arena,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(project) = &stale_filter.op else {
            panic!("expected inserted physical project");
        };
        assert_eq!(
            project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "__cse_0"]
        );
        assert_eq!(
            stale_filter
                .output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "__cse_0"]
        );
    }

    #[test]
    fn insert_or_reuse_project_below_preserves_repeat_grouping_outputs() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let (prelude, _) = super::build_commons(
            &mut arena,
            &mut factory,
            &[a_or_b],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let values = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut repeat = OptimizedOperatorNode {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![vec!["a".to_string()]],
                repeat_column_ref_ids: vec![vec![ColumnId(101)]],
                grouping_ids: vec![0, 1],
                all_rollup_columns: vec!["a".to_string()],
                all_rollup_column_ids: vec![ColumnId(101)],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![("__grouping_fn_0".to_string(), vec!["a".to_string()])],
                grouping_fn_arg_ids: vec![vec![ColumnId(101)]],
                grouping_fn_ids: vec![("__grouping_fn_0".to_string(), ColumnId(109))],
            }),
            children: vec![values],
            stats: Statistics {
                output_row_count: 128.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::insert_or_reuse_project_below(
            &mut repeat,
            prelude,
            &mut arena,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(project) = &repeat.op else {
            panic!("expected inserted project above repeat");
        };
        assert_eq!(
            project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "__grouping_fn_0", "__cse_0"]
        );
        assert_eq!(
            repeat
                .output_columns
                .iter()
                .map(|column| {
                    (
                        column.column_id,
                        column.name.as_str(),
                        column.value_type.data_type().clone(),
                        column.value_type.nullable(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                (ColumnId(101), "a", DataType::Int64, true),
                (ColumnId(102), "b", DataType::Int64, true),
                (ColumnId(109), "__grouping_fn_0", DataType::Int64, false),
                (
                    project.items[3].output_column_id,
                    "__cse_0",
                    DataType::Int64,
                    true
                ),
            ]
        );
    }

    #[test]
    fn insert_or_reuse_project_below_wraps_project_when_producer_refs_project_outputs() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let x = col(&mut arena, 201);
        let y = col(&mut arena, 202);
        let x_or_y = bit_or(&mut arena, x, y);
        let (prelude, _) = super::build_commons(
            &mut arena,
            &mut factory,
            &[x_or_y],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let values = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut child_project = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![project_item(a, 201, "x"), project_item(b, 202, "y")],
                output_qualifier: None,
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "x"), output_column(202, "y")],
            execution_props: PlanExecutionProps::default(),
        };

        super::insert_or_reuse_project_below(
            &mut child_project,
            prelude,
            &mut arena,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(outer_project) = &child_project.op else {
            panic!("expected outer wrapper project");
        };
        assert_eq!(
            outer_project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y", "__cse_0"]
        );
        assert_eq!(
            child_project
                .output_columns
                .iter()
                .map(|column| (column.name.as_str(), column.is_internal))
                .collect::<Vec<_>>(),
            vec![("x", false), ("y", false), ("__cse_0", true)]
        );
        let Operator::PhysicalProject(inner_project) = &child_project.children[0].op else {
            panic!("expected original inner project");
        };
        assert_eq!(
            inner_project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"]
        );
    }

    #[test]
    fn insert_or_reuse_project_below_reuses_passthrough_project_when_producer_refs_input() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let (prelude, _) = super::build_commons(
            &mut arena,
            &mut factory,
            &[a_or_b],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let values = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut child_project = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![project_item(a, 101, "a"), project_item(b, 102, "b")],
                output_qualifier: None,
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::insert_or_reuse_project_below(
            &mut child_project,
            prelude,
            &mut arena,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(project) = &child_project.op else {
            panic!("expected reused physical project");
        };
        assert!(matches!(
            child_project.children[0].op,
            Operator::PhysicalValues(_)
        ));
        assert_eq!(
            project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "__cse_0"]
        );
        assert_eq!(
            child_project
                .output_columns
                .iter()
                .map(|column| (column.name.as_str(), column.is_internal))
                .collect::<Vec<_>>(),
            vec![("a", false), ("b", false), ("__cse_0", true)]
        );
        let estimate = child_project
            .explain_stats
            .cost_estimate
            .as_ref()
            .expect("reused CSE project should refresh explain self cost");
        assert!(
            estimate.cpu_cost > 0.0 || estimate.memory_cost > 0.0,
            "reused CSE project explain cost should be non-zero, got {estimate:?}"
        );
        let cse_expr = project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .expr;
        let [left, right] = call_pair(&arena, cse_expr, "builtin.scalar/bitwise_or/v1");
        assert!(matches!(
            arena.node(left),
            ScalarNode::ColumnRef(ColumnId(101))
        ));
        assert!(matches!(
            arena.node(right),
            ScalarNode::ColumnRef(ColumnId(102))
        ));
    }

    #[test]
    fn rewrite_filter_factors_repeated_predicate_subexpr() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let ten = int_lit(&mut arena, 10);
        let twenty = int_lit(&mut arena, 20);
        let first = lt(&mut arena, a_or_b, ten);
        let second = lt(&mut arena, a_or_b, twenty);
        let predicate = and(&mut arena, first, second);
        let stale_filter_estimate = CostEstimate {
            cpu_cost: 1.0,
            memory_cost: 2.0,
            network_cost: 3.0,
        };
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics {
                output_row_count: 128.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalFilter(FilterOp { predicate }),
            children: vec![child],
            stats: Statistics {
                output_row_count: 64.0,
                ..Statistics::default()
            },
            explain_stats: OptimizerExplainStats {
                cost_estimate: Some(stale_filter_estimate.clone()),
                broadcast_decision: None,
            },
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project");
        };
        let cse_item = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item");
        let cse_column = cse_item.output_column_id;
        assert!(
            node.children[0]
                .output_columns
                .iter()
                .any(|column| column.column_id == cse_column
                    && column.name == "__cse_0"
                    && column.is_internal)
        );
        let Operator::PhysicalFilter(filter) = &node.op else {
            panic!("expected physical filter");
        };
        let ScalarNode::BooleanConnective { left, right, .. } = arena.node(filter.predicate) else {
            panic!("expected conjunction");
        };
        assert_shared_comparison_input(&arena, *left, *right, cse_column);
        assert_eq!(
            node.output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        let estimate = node
            .explain_stats
            .cost_estimate
            .as_ref()
            .expect("rewritten filter should refresh explain self cost");
        assert!(
            estimate.cpu_cost != stale_filter_estimate.cpu_cost
                || estimate.memory_cost != stale_filter_estimate.memory_cost
                || estimate.network_cost != stale_filter_estimate.network_cost,
            "rewritten filter explain cost should not keep stale estimate {estimate:?}"
        );
        assert!(
            estimate.cpu_cost > 0.0 || estimate.memory_cost > 0.0,
            "rewritten filter explain cost should be non-zero, got {estimate:?}"
        );
    }

    #[test]
    fn cse_inserted_project_freezes_explain_self_cost() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_or_b = bit_or(&mut arena, a, b);
        let ten = int_lit(&mut arena, 10);
        let twenty = int_lit(&mut arena, 20);
        let first = lt(&mut arena, a_or_b, ten);
        let second = lt(&mut arena, a_or_b, twenty);
        let predicate = and(&mut arena, first, second);
        let child = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics {
                output_row_count: 128.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalFilter(FilterOp { predicate }),
            children: vec![child],
            stats: Statistics {
                output_row_count: 64.0,
                ..Statistics::default()
            },
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::options::OptimizerOptions::default_settings(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(_) = &node.children[0].op else {
            panic!("expected inserted CSE project");
        };
        let estimate = node.children[0]
            .explain_stats
            .cost_estimate
            .as_ref()
            .expect("CSE project should freeze explain self cost");
        assert!(
            estimate.cpu_cost > 0.0 || estimate.memory_cost > 0.0,
            "CSE project explain cost should be non-zero, got {estimate:?}"
        );
    }

    #[test]
    fn rewrite_filter_wraps_existing_project_when_predicate_refs_project_outputs() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let x = col(&mut arena, 201);
        let y = col(&mut arena, 202);
        let x_or_y = bit_or(&mut arena, x, y);
        let ten = int_lit(&mut arena, 10);
        let twenty = int_lit(&mut arena, 20);
        let first = lt(&mut arena, x_or_y, ten);
        let second = lt(&mut arena, x_or_y, twenty);
        let predicate = and(&mut arena, first, second);
        let values = OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![output_column(101, "a"), output_column(102, "b")],
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let project = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: vec![project_item(a, 201, "x"), project_item(b, 202, "y")],
                output_qualifier: None,
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "x"), output_column(202, "y")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalFilter(FilterOp { predicate }),
            children: vec![project],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "x"), output_column(202, "y")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(outer_project) = &node.children[0].op else {
            panic!("expected outer CSE project");
        };
        assert_eq!(
            outer_project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y", "__cse_0"]
        );
        let cse_item = outer_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item");
        let cse_column = cse_item.output_column_id;
        assert_eq!(
            node.children[0]
                .output_columns
                .iter()
                .map(|column| (column.name.as_str(), column.is_internal))
                .collect::<Vec<_>>(),
            vec![("x", false), ("y", false), ("__cse_0", true)]
        );
        let Operator::PhysicalProject(inner_project) = &node.children[0].children[0].op else {
            panic!("expected original inner project");
        };
        assert_eq!(
            inner_project
                .items
                .iter()
                .map(|item| item.output_name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"]
        );
        let Operator::PhysicalFilter(filter) = &node.op else {
            panic!("expected physical filter");
        };
        let ScalarNode::BooleanConnective { left, right, .. } = arena.node(filter.predicate) else {
            panic!("expected conjunction");
        };
        assert_shared_comparison_input(&arena, *left, *right, cse_column);
        assert_eq!(
            node.output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"]
        );
    }

    #[test]
    fn rewrite_aggregate_factors_repeated_aggregate_args() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: vec![],
                aggregates: vec![
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(201),
                        name: "sum".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_and_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "sum",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(202),
                        name: "avg".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_and_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "avg",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                ],
                output_layout: AggregateOutputLayout::new(
                    vec![],
                    vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                ),
                output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                state_inputs: vec![None, None],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below aggregate");
        };
        let cse_item = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item");
        assert_eq!(
            call_pair(&arena, cse_item.expr, "builtin.scalar/bitwise_and/v1"),
            [a, b],
        );
        let cse_column = cse_item.output_column_id;
        let Operator::PhysicalHashAggregate(aggregate) = &node.op else {
            panic!("expected physical aggregate");
        };
        for spec in &aggregate.aggregates {
            assert!(matches!(
                arena.node(spec.source.arguments()[0]),
                ScalarNode::ColumnRef(column_id) if *column_id == cse_column
            ));
        }
    }

    #[test]
    fn rewrite_aggregate_cse_preserves_repeat_grouping_outputs_through_distribution() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let grouping = col(&mut arena, 109);
        let a_or_b = bit_or(&mut arena, a, b);
        let values = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let repeat = OptimizedOperatorNode {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![vec!["a".to_string()]],
                repeat_column_ref_ids: vec![vec![ColumnId(101)]],
                grouping_ids: vec![0, 1],
                all_rollup_columns: vec!["a".to_string()],
                all_rollup_column_ids: vec![ColumnId(101)],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![("__grouping_fn_0".to_string(), vec!["a".to_string()])],
                grouping_fn_arg_ids: vec![vec![ColumnId(101)]],
                grouping_fn_ids: vec![("__grouping_fn_0".to_string(), ColumnId(109))],
            }),
            children: vec![values],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let distribution = OptimizedOperatorNode {
            op: Operator::PhysicalDistribution(PhysicalDistributionOp {
                spec: DistributionSpec::Gather,
            }),
            children: vec![repeat],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: vec![a, grouping],
                aggregates: vec![
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(201),
                        name: "sum".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_or_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "sum",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(202),
                        name: "avg".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_or_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "avg",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                ],
                output_layout: AggregateOutputLayout::new(
                    vec![
                        output_column(101, "a"),
                        output_column(109, "__grouping_fn_0"),
                    ],
                    vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                ),
                output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                state_inputs: vec![None, None],
            }),
            children: vec![distribution],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below aggregate");
        };
        assert!(
            cse_project
                .items
                .iter()
                .any(|item| item.output_column_id == ColumnId(109)
                    && item.output_name == "__grouping_fn_0"),
            "CSE project must pass through Repeat-generated grouping virtual columns"
        );
        assert!(
            node.children[0]
                .output_columns
                .iter()
                .any(|column| column.column_id == ColumnId(109)
                    && column.name == "__grouping_fn_0"),
            "CSE project output scope must include Repeat grouping virtual columns"
        );
    }

    #[test]
    fn rewrite_aggregate_does_not_factor_merge_aggregate_args() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![
            output_column(301, "sum_state"),
            output_column(302, "avg_state"),
        ]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Global,
                group_by: vec![],
                aggregates: vec![
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(201),
                        name: "sum".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_and_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "sum",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(202),
                        name: "avg".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a_and_b],
                            vec![],
                            crate::functions::test_resolved_aggregate(
                                "avg",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                ],
                output_layout: AggregateOutputLayout::new(
                    vec![],
                    vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                ),
                output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
                state_inputs: vec![Some(ColumnId(1)), Some(ColumnId(2))],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(201, "sum_ab"), output_column(202, "avg_ab")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
        let Operator::PhysicalHashAggregate(aggregate) = &node.op else {
            panic!("expected physical aggregate");
        };
        for spec in &aggregate.aggregates {
            assert_eq!(spec.source.arguments()[0], a_and_b);
        }
    }

    #[test]
    fn rewrite_aggregate_factors_repeated_order_by_exprs_without_rewriting_args() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: vec![],
                aggregates: vec![
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(201),
                        name: "array_agg".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![a],
                            vec![sort_key(a_and_b)],
                            crate::functions::test_resolved_aggregate(
                                "array_agg",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                    ScalarAggregateSpec {
                        output_column_id: ColumnId::new_for_test(202),
                        name: "array_agg".to_string(),
                        distinct: false,
                        source: crate::binding::AggregateArgumentSource::uncertified(
                            vec![b],
                            vec![sort_key(a_and_b)],
                            crate::functions::test_resolved_aggregate(
                                "array_agg",
                                &[DataType::Float64],
                                false,
                            ),
                        ),
                    },
                ],
                output_layout: AggregateOutputLayout::new(
                    vec![],
                    vec![
                        output_column(201, "ordered_a"),
                        output_column(202, "ordered_b"),
                    ],
                ),
                output_columns: vec![
                    output_column(201, "ordered_a"),
                    output_column(202, "ordered_b"),
                ],
                state_inputs: vec![None, None],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(201, "ordered_a"),
                output_column(202, "ordered_b"),
            ],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below aggregate");
        };
        let cse_column = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .output_column_id;
        let Operator::PhysicalHashAggregate(aggregate) = &node.op else {
            panic!("expected physical aggregate");
        };
        assert_eq!(aggregate.aggregates[0].source.arguments()[0], a);
        assert_eq!(aggregate.aggregates[1].source.arguments()[0], b);
        for spec in &aggregate.aggregates {
            assert!(matches!(
                arena.node(spec.source.order_by()[0].expr),
                ScalarNode::ColumnRef(column_id) if *column_id == cse_column
            ));
        }
    }

    #[test]
    fn rewrite_sort_factors_items_and_analytic_partition_exprs() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalSort(SortOp {
                items: vec![sort_key(a_and_b)],
                analytic_partition_exprs: vec![a_and_b],
                partition_limit: None,
                topn_type: None,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below sort");
        };
        let cse_column = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .output_column_id;
        let Operator::PhysicalSort(sort) = &node.op else {
            panic!("expected physical sort");
        };
        assert!(matches!(
            arena.node(sort.items[0].expr),
            ScalarNode::ColumnRef(column_id) if *column_id == cse_column
        ));
        assert!(matches!(
            arena.node(sort.analytic_partition_exprs[0]),
            ScalarNode::ColumnRef(column_id) if *column_id == cse_column
        ));
    }

    #[test]
    fn rewrite_topn_factors_repeated_sort_items() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalTopN(TopNOp {
                items: vec![sort_key(a_and_b), sort_key(a_and_b)],
                limit: Some(10),
                offset: None,
                phase: TopNPhase::Final,
                is_split: false,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "a"), output_column(102, "b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below topn");
        };
        let cse_column = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .output_column_id;
        let Operator::PhysicalTopN(topn) = &node.op else {
            panic!("expected physical topn");
        };
        for item in &topn.items {
            assert!(matches!(
                arena.node(item.expr),
                ScalarNode::ColumnRef(column_id) if *column_id == cse_column
            ));
        }
    }

    #[test]
    fn rewrite_window_factors_args_partition_and_order_by() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let a = col(&mut arena, 101);
        let b = col(&mut arena, 102);
        let a_and_b = bit_and(&mut arena, a, b);
        let child = values_node(vec![output_column(101, "a"), output_column(102, "b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalWindow(WindowOp {
                window_exprs: vec![ScalarWindowSpec {
                    output_column_id: ColumnId::new_for_test(201),
                    name: "sum".to_string(),
                    args: vec![a_and_b],
                    distinct: false,
                    binding: crate::optimizer::scalar::test_window_binding(
                        &arena,
                        "sum",
                        &[a_and_b],
                        DataType::Int64,
                        true,
                    ),
                    function_order_by: vec![],
                    aggregate_binding: None,
                    partition_by: vec![a_and_b],
                    order_by: vec![sort_key(a_and_b)],
                    window_frame: None,
                    ignore_nulls: false,
                }],
                output_columns: vec![output_column(201, "win_sum")],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(101, "a"),
                output_column(102, "b"),
                output_column(201, "win_sum"),
            ],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(cse_project) = &node.children[0].op else {
            panic!("expected inserted CSE project below window");
        };
        let cse_column = cse_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("CSE project item")
            .output_column_id;
        let Operator::PhysicalWindow(window) = &node.op else {
            panic!("expected physical window");
        };
        let spec = &window.window_exprs[0];
        assert!(matches!(
            arena.node(spec.args[0]),
            ScalarNode::ColumnRef(column_id) if *column_id == cse_column
        ));
        assert!(matches!(
            arena.node(spec.partition_by[0]),
            ScalarNode::ColumnRef(column_id) if *column_id == cse_column
        ));
        assert!(matches!(
            arena.node(spec.order_by[0].expr),
            ScalarNode::ColumnRef(column_id) if *column_id == cse_column
        ));
    }

    #[test]
    fn rewrite_join_factors_left_only_condition_expr_to_left_child() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let left_a = col(&mut arena, 101);
        let right_b = col(&mut arena, 201);
        let two = int_lit(&mut arena, 2);
        let ten = int_lit(&mut arena, 10);
        let masked_left_a = bit_and(&mut arena, left_a, two);
        let first = lt(&mut arena, masked_left_a, right_b);
        let upper_bound = bit_or(&mut arena, right_b, ten);
        let second = lt(&mut arena, masked_left_a, upper_bound);
        let condition = and(&mut arena, first, second);
        let left = values_node(vec![output_column(101, "left_a")]);
        let right = values_node(vec![output_column(201, "right_b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                join_type: JoinKind::Inner,
                condition: Some(condition),
            }),
            children: vec![left, right],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "left_a"), output_column(201, "right_b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        let Operator::PhysicalProject(left_project) = &node.children[0].op else {
            panic!("expected CSE project on left child");
        };
        assert!(matches!(node.children[1].op, Operator::PhysicalValues(_)));
        let cse_column = left_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("left CSE item")
            .output_column_id;
        let Operator::PhysicalNestLoopJoin(join) = &node.op else {
            panic!("expected nested loop join");
        };
        let ScalarNode::BooleanConnective { left, right, .. } =
            arena.node(join.condition.expect("join condition"))
        else {
            panic!("expected conjunction");
        };
        assert_shared_comparison_input(&arena, *left, *right, cse_column);
    }

    #[test]
    fn rewrite_join_factors_right_only_hash_join_condition_expr_to_right_child() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let left_a = col(&mut arena, 101);
        let right_b = col(&mut arena, 201);
        let right_key = col(&mut arena, 202);
        let two = int_lit(&mut arena, 2);
        let ten = int_lit(&mut arena, 10);
        let masked_right_b = bit_and(&mut arena, right_b, two);
        let first = lt(&mut arena, masked_right_b, left_a);
        let upper_bound = bit_or(&mut arena, left_a, ten);
        let second = lt(&mut arena, masked_right_b, upper_bound);
        let condition = and(&mut arena, first, second);
        let left = values_node(vec![output_column(101, "left_a")]);
        let right = values_node(vec![
            output_column(201, "right_b"),
            output_column(202, "right_k"),
        ]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
                join_type: JoinKind::Inner,
                build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
                distribution: JoinDistribution::Broadcast,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: left_a,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }],
                    residual: Some(condition),
                },
            }),
            children: vec![left, right],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                output_column(101, "left_a"),
                output_column(201, "right_b"),
                output_column(202, "right_k"),
            ],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
        let Operator::PhysicalProject(right_project) = &node.children[1].op else {
            panic!("expected CSE project on right child");
        };
        let cse_column = right_project
            .items
            .iter()
            .find(|item| item.output_name == "__cse_0")
            .expect("right CSE item")
            .output_column_id;
        let Operator::PhysicalHashJoin(join) = &node.op else {
            panic!("expected hash join");
        };
        let ScalarNode::BooleanConnective { left, right, .. } =
            arena.node(join.condition.residual().expect("join other condition"))
        else {
            panic!("expected conjunction");
        };
        assert_shared_comparison_input(&arena, *left, *right, cse_column);
    }

    #[test]
    fn rewrite_join_does_not_factor_cross_input_condition_expr() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let left_a = col(&mut arena, 101);
        let right_b = col(&mut arena, 201);
        let ten = int_lit(&mut arena, 10);
        let twenty = int_lit(&mut arena, 20);
        let left_and_right = bit_and(&mut arena, left_a, right_b);
        let first = lt(&mut arena, left_and_right, ten);
        let second = lt(&mut arena, left_and_right, twenty);
        let condition = and(&mut arena, first, second);
        let left = values_node(vec![output_column(101, "left_a")]);
        let right = values_node(vec![output_column(201, "right_b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                join_type: JoinKind::Inner,
                condition: Some(condition),
            }),
            children: vec![left, right],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "left_a"), output_column(201, "right_b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
        assert!(matches!(node.children[1].op, Operator::PhysicalValues(_)));
        let Operator::PhysicalNestLoopJoin(join) = &node.op else {
            panic!("expected nested loop join");
        };
        assert_eq!(join.condition, Some(condition));
    }

    #[test]
    fn rewrite_join_does_not_factor_ambiguous_side_expr() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let shared = col(&mut arena, 101);
        let one = int_lit(&mut arena, 1);
        let ten = int_lit(&mut arena, 10);
        let twenty = int_lit(&mut arena, 20);
        let shared_or_one = bit_or(&mut arena, shared, one);
        let first = lt(&mut arena, shared_or_one, ten);
        let second = lt(&mut arena, shared_or_one, twenty);
        let condition = and(&mut arena, first, second);
        let left = values_node(vec![output_column(101, "shared_left")]);
        let right = values_node(vec![output_column(101, "shared_right")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                join_type: JoinKind::Inner,
                condition: Some(condition),
            }),
            children: vec![left, right],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "shared")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
        assert!(matches!(node.children[1].op, Operator::PhysicalValues(_)));
        let Operator::PhysicalNestLoopJoin(join) = &node.op else {
            panic!("expected nested loop join");
        };
        assert_eq!(join.condition, Some(condition));
    }

    #[test]
    fn rewrite_join_does_not_misclassify_lambda_capture_as_single_side() {
        let mut arena = ScalarArena::new();
        let mut factory = crate::column_id::ColumnRefFactory::new();
        let left_a = col(&mut arena, 101);
        let right_b = col(&mut arena, 201);
        let ten = double_lit(&mut arena, 10);
        let twenty = double_lit(&mut arena, 20);
        let lambda_param = arena.intern(
            ScalarNode::LambdaParamRef {
                name: "x".to_string(),
                slot_id: 7,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let lambda_body = bit_or(&mut arena, lambda_param, right_b);
        let lambda = arena.intern(
            ScalarNode::Lambda {
                params: vec!["x".to_string()],
                body: lambda_body,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let binding = crate::optimizer::scalar::test_function_binding(
            &arena,
            "test_lambda_wrapper",
            &[left_a, lambda],
            DataType::Float64,
            true,
            crate::functions::FunctionVolatility::Immutable,
        );
        let captures_right = arena.intern(
            ScalarNode::FunctionCall {
                binding,
                volatility: crate::functions::FunctionVolatility::Immutable,
                name: "test_lambda_wrapper".to_string(),
                args: vec![left_a, lambda],
                distinct: false,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),
        );
        let first = lt(&mut arena, captures_right, ten);
        let second = lt(&mut arena, captures_right, twenty);
        let condition = and(&mut arena, first, second);
        let left = values_node(vec![output_column(101, "left_a")]);
        let right = values_node(vec![output_column(201, "right_b")]);
        let mut node = OptimizedOperatorNode {
            op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                join_type: JoinKind::Inner,
                condition: Some(condition),
            }),
            children: vec![left, right],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![output_column(101, "left_a"), output_column(201, "right_b")],
            execution_props: PlanExecutionProps::default(),
        };

        super::rewrite_node(
            &mut node,
            &mut arena,
            &mut factory,
            &crate::optimizer::cost::CostOptions::default(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
        assert!(matches!(node.children[1].op, Operator::PhysicalValues(_)));
        let Operator::PhysicalNestLoopJoin(join) = &node.op else {
            panic!("expected nested loop join");
        };
        assert_eq!(join.condition, Some(condition));
    }
    #[test]
    fn cse_real_project_insertion_keeps_original_control_failure_and_no_scalar_publication() {
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        struct RefuseInsertion(
            CompileControlError,
            std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        );
        impl PureCompileControl for RefuseInsertion {
            fn checkpoint(
                &self,
                phase: CompilePhase,
                units: u32,
            ) -> Result<(), CompileControlError> {
                self.1.lock().unwrap().push((phase, units));
                if phase == CompilePhase::Validate && units > 0 {
                    Err(self.0.clone())
                } else {
                    Ok(())
                }
            }
        }
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let mut arena = ScalarArena::new();
            let a = col(&mut arena, 101);
            let b = col(&mut arena, 102);
            let repeated = bit_or(&mut arena, a, b);
            let combined = bit_or(&mut arena, repeated, a);
            let mut node = OptimizedOperatorNode {
                op: Operator::PhysicalProject(ProjectOp {
                    items: vec![
                        project_item(repeated, 110, "x"),
                        project_item(combined, 111, "y"),
                    ],
                    output_qualifier: None,
                }),
                children: vec![values_node(vec![
                    output_column(101, "a"),
                    output_column(102, "b"),
                ])],
                stats: Statistics::default(),
                explain_stats: OptimizerExplainStats::default(),
                output_columns: vec![output_column(110, "x"), output_column(111, "y")],
                execution_props: PlanExecutionProps::default(),
            };
            let mut expected_arena = arena.clone();
            let control = RefuseInsertion(error.clone(), Default::default());
            let failure = super::rewrite(
                &mut node,
                &mut arena,
                &mut ColumnRefFactory::new(),
                &crate::optimizer::options::OptimizerOptions::default_settings(),
                &control,
            )
            .unwrap_err();
            assert_eq!(failure, crate::compiler::SqlCompileError::from(error));
            // The positive observation comes from actual scalar interning,
            // after discovery selected the repeated arithmetic expression.
            let observations = control.1.lock().unwrap();
            let is_insertion = |(phase, units): &(CompilePhase, u32)| {
                *phase == CompilePhase::Validate && *units > 0
            };
            assert!(observations.last().is_some_and(is_insertion));
            assert_eq!(
                observations
                    .iter()
                    .filter(|event| is_insertion(event))
                    .count(),
                1
            );
            assert!(matches!(node.children[0].op, Operator::PhysicalValues(_)));
            let Operator::PhysicalProject(project) = &node.op else {
                panic!("project must remain")
            };
            assert_eq!(project.items[0].expr, repeated);
            assert_eq!(project.items[1].expr, combined);
            let next = col(&mut arena, 999);
            assert_eq!(next, col(&mut expected_arena, 999));
        }
    }

    #[test]
    fn cse_replacement_and_passthrough_keep_complete_source_value_domain() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
        let mut arena = ScalarArena::new();
        let source_type = FunctionValueType::try_from_legacy_declared_projection(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .expect("valid temporary legacy value projection");
        let source = arena.intern(ScalarNode::ColumnRef(ColumnId(41)), source_type.clone());
        let nested = arena.intern(ScalarNode::Nested(source), source_type.clone());
        let mut factory = ColumnRefFactory::new();
        factory.reserve_until(42);
        let (items, substitutions) = super::build_commons(
            &mut arena,
            &mut factory,
            &[nested],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let replacement = substitutions[&nested];
        assert_eq!(arena.value_type(replacement), &source_type);
        assert_eq!(
            super::output_column_for_project_item(&arena, &items[0]).value_type,
            source_type
        );
        let refs = super::collect_column_refs(&arena, &[nested]);
        assert_eq!(refs, vec![(ColumnId(41), source_type.clone())]);
        let rewritten = super::Substitution {
            replacements: &std::collections::HashMap::new(),
            unchanged_arguments: &HashSet::new(),
            control: crate::optimizer::test_optimizer_control(),
        }
        .apply(&mut arena, nested)
        .unwrap();
        assert_eq!(arena.value_type(rewritten), &source_type);
    }
}

#[cfg(test)]
mod intrinsic_eligibility_tests {
    use super::*;
    use novarocks_functions::{
        FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType,
        FunctionValueType,
    };

    #[test]
    fn selected_own_error_excludes_cse_hoisting_while_caught_parse_is_eligible() {
        let mut arena = ScalarArena::with_test_catalog(sql_catalog![Json, System]);
        let catalog = test_metadata![Json, System];
        for (name, input_type, expected) in [
            ("assert_true", DataType::Boolean, false),
            ("json_parse", DataType::Utf8, false),
            ("__json_try_read_text", DataType::Utf8, true),
        ] {
            let child = arena.intern(
                ScalarNode::ColumnRef(ColumnId(1)),
                novarocks_scalar_types::FunctionValueType::new(input_type.clone(), true),
            );
            let arguments = [FunctionArgument::Value {
                value_type: FunctionValueType::new(input_type, true),
                constant: None,
            }];
            let binding = catalog
                .resolve_bound_trusted(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            catalog
                .validate_bound(
                    &binding,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            let FunctionResultType::Scalar(output) = binding.selected.result_type.clone() else {
                unreachable!()
            };
            let volatility = binding.semantics.volatility;
            let call = arena.intern(
                ScalarNode::FunctionCall {
                    name: name.into(),
                    args: vec![child],
                    distinct: false,
                    binding: crate::binding::SqlFunctionBinding::from_plan(
                        crate::binding::PlanBindingAuthority::Optimizer(
                            crate::optimizer::BindingAuthority(()),
                        ),
                        binding,
                        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                    ),
                    volatility,
                },
                output,
            );
            assert_eq!(eligible(&arena, call), expected, "{name}");
            if name == "assert_true" {
                let condition = arena.intern(
                    ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
                        crate::analysis::LiteralValue::Bool(false),
                    )),
                    novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
                );
                let branch = arena.intern(
                    ScalarNode::Case {
                        ieee_float_equality: false,
                        operand: None,
                        when_then: vec![(condition, call)],
                        else_expr: Some(child),
                    },
                    novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
                );
                assert!(!eligible(&arena, branch));
            }
        }
    }
    #[test]
    fn selected_decimal_arithmetic_cannot_be_hoisted_as_an_error_free_expression() {
        use crate::analysis::BinOp;

        let mut arena = ScalarArena::new();
        for (carrier, total) in [
            (DataType::Decimal128(38, 0), false),
            (DataType::Float64, true),
        ] {
            let child = arena.intern(
                ScalarNode::ColumnRef(ColumnId(1)),
                novarocks_scalar_types::FunctionValueType::new(carrier.clone(), true),
            );
            for op in [BinOp::Mul, BinOp::Add] {
                let expr = arena.test_intern_operator(
                    op,
                    child,
                    child,
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                );
                assert_eq!(eligible(&arena, expr), total, "{carrier:?}/{op:?}");
            }
        }
    }
}
