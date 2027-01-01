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

use super::*;
use crate::analysis::walk::{Visit, rewrite_expression, walk_expression};
use crate::planner::payload::PlanFilterNode;
use std::collections::HashSet;

mod nearest;
pub(in crate::planner::logical::build) use nearest::CandidateJoin;

pub(in crate::planner::logical::build) fn inputs<'a>(
    roots: impl IntoIterator<Item = &'a TypedExpr>,
) -> HashSet<ColumnId> {
    let mut ids = HashSet::new();
    for root in roots {
        walk_expression(root, &mut |node| {
            if let ExprKind::ColumnRef { column_id, .. } = &node.kind {
                ids.insert(*column_id);
            }
            Visit::Continue
        });
    }
    ids
}

pub(in crate::planner::logical::build) fn aggregate_inputs<'a>(
    roots: impl IntoIterator<Item = &'a TypedExpr>,
) -> HashSet<ColumnId> {
    let mut ids = HashSet::new();
    for root in roots {
        walk_expression(root, &mut |expr| {
            if matches!(expr.kind, ExprKind::AggregateCall { .. }) {
                ids.extend(inputs([expr]));
                return Visit::SkipChildren;
            }
            Visit::Continue
        });
    }
    ids
}

pub(in crate::planner::logical::build) fn place(
    mut input: LogicalPlanNode,
    pending: &mut Vec<BoundSubquery>,
    mut demand: HashSet<ColumnId>,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    for occurrence in pending.iter().rev() {
        if demand.contains(&occurrence.output_column.column_id) {
            demand.extend(inputs(occurrence.probe()));
        }
    }
    for occurrence in pending.extract_if(.., |occurrence| {
        demand.contains(&occurrence.output_column.column_id)
    }) {
        let read = context
            .read_columns
            .contains(&occurrence.output_column.column_id);
        input = if read {
            plan_occurrence(input, occurrence, context, factory, control)?
        } else {
            project_unread(input, occurrence, factory, control)?
        };
    }
    Ok(input)
}

/// Keep the result column for the expressions that name it, and leave the
/// query out of the plan.
// Design: ADR-0478 (docs/adr/ADR-0478-plan-only-subqueries-whose-results-are-read.md)
fn project_unread(
    input: LogicalPlanNode,
    occurrence: BoundSubquery,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    let null = |value_type: &FunctionValueType| TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: value_type
            .with_nullable(true)
            .expect("valid value root nullability transform"),
    };
    let output = occurrence.output_column;
    let mut items = pass_through(&plan_output_columns(&input)?);
    let expr = match occurrence.operation {
        // Several output columns make a ROW value, which itself is not NULL.
        SubqueryOperation::Scalar { mut result, .. } => {
            rewrite_expression(&mut result, &mut |node| {
                let is_output = matches!(node.kind, ExprKind::ColumnRef { .. });
                if is_output {
                    *node = null(&node.value_type);
                }
                !is_output
            });
            *result
        }
        SubqueryOperation::Exists { .. } => TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Bool(false)),
            value_type: output.value_type.clone(),
        },
        SubqueryOperation::Compare(comparison) => {
            // Later comparisons of the same CASE read this operand.
            items.extend(comparison.shared.map(AnalyzedProjectItem::into_planner));
            null(&output.value_type)
        }
    };
    items.push(ProjectItem {
        expr,
        output_name: output.name,
        output_column_id: output.column_id,
    });
    super::super::window::build_window_and_project(input, items, factory, control)
}

fn joined(left: LogicalPlanNode, right: LogicalPlanNode, join: LogicalJoinNode) -> LogicalPlanNode {
    LogicalPlanNode::new(LogicalPlanKind::Join(join), vec![left, right], None)
}

pub(in crate::planner::logical::build) fn plan_join(
    mut left: LogicalPlanNode,
    mut right: LogicalPlanNode,
    mut join: LogicalJoinNode,
    requests: Vec<BoundSubquery>,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    if requests.is_empty() {
        return Ok(joined(left, right, join));
    }
    if join.join_type == JoinKind::Inner {
        let predicate = join
            .condition
            .take()
            .ok_or("missing inner join predicate")?;
        let marks: HashSet<_> = requests
            .iter()
            .map(|request| request.output_column.column_id)
            .collect();
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: None,
            control,
        };
        let mut terms = vec![predicate];
        let mut keys = Vec::new();
        let mut remaining = Vec::new();
        while let Some(term) = terms.pop() {
            if let ExprKind::BooleanConnective {
                left,
                right,
                op: BooleanOp::And,
            } = term.kind
            {
                terms.extend([right.into_inner(), left.into_inner()]);
            } else if inputs([&term]).is_disjoint(&marks) && effects.typed(&term)?.can_share() {
                keys.push(term);
            } else {
                remaining.push(term);
            }
        }
        join.condition = keys.into_iter().reduce(quantified::and);
        if join.condition.is_none() {
            join.join_type = JoinKind::Cross;
        }
        let mut input = joined(left, right, join);
        for request in requests {
            input = plan_occurrence(input, request, context, factory, control)?;
        }
        let Some(predicate) = remaining.into_iter().reduce(quantified::and) else {
            return Ok(input);
        };
        return Ok(LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![input],
            None,
        ));
    }
    for request in requests {
        let request = plan_right(request, context, factory, control)?;
        let dependencies = inputs(request.probe());
        let reads = |plan| -> Result<bool, String> {
            let ids = plan_output_columns(plan)?
                .into_iter()
                .map(|column| column.column_id)
                .collect();
            Ok(!dependencies.is_disjoint(&ids)
                || super::super::decorrelation::reads(&request.inner, &ids))
        };
        match (reads(&left)?, reads(&right)?) {
            (true, true) => {
                return Err(SqlCompileError::Analyze(
                    crate::analyze_error::AnalyzeError::unsupported_query_shape(
                        "Subquery in outer join condition cannot read both inputs",
                        request.origin,
                    ),
                ));
            }
            (_, true) => right = attach(right, request, factory, control)?,
            (_, false) => left = attach(left, request, factory, control)?,
        }
    }
    Ok(joined(left, right, join))
}

/// Drop dependencies only after the original query has been bound and
/// checked. A discarded disjunct cannot contain an error or a volatile call.
#[recursive::recursive]
pub(super) fn simplify_filters(
    node: &mut LogicalPlanNode,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    for child in &mut node.children {
        simplify_filters(child, control)?;
    }
    if let LogicalPlanKind::Filter(filter) = &mut node.kind {
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: None,
            control,
        };
        if always_true(&filter.predicate, &effects)? {
            *node = node.children.remove(0);
        }
    }
    Ok(())
}

#[recursive::recursive]
fn always_true(
    expr: &TypedExpr,
    effects: &crate::analysis::scalar_effects::ScalarEffectQuery<'_>,
) -> Result<bool, SqlCompileError> {
    match &expr.kind {
        ExprKind::Nested(child) => always_true(child, effects),
        ExprKind::Literal(LiteralValue::Bool(true)) => Ok(true),
        ExprKind::BooleanConnective {
            left,
            op: BooleanOp::Or,
            right,
        } => Ok(
            (always_true(left, effects)? && effects.typed(right)?.can_share())
                || (always_true(right, effects)? && effects.typed(left)?.can_share()),
        ),
        _ => Ok(false),
    }
}

/// Preserve the input of a fallible probe. An earlier safe conjunct may
/// filter rows before that probe, but a later subquery cannot skip it.
#[recursive::recursive]
pub(in crate::planner::logical::build) fn plan_filter(
    mut input: LogicalPlanNode,
    predicate: TypedExpr,
    pending: &mut Vec<BoundSubquery>,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    if !pending.is_empty() {
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: None,
            control,
        };
        if let ExprKind::BooleanConnective {
            left,
            right,
            op: BooleanOp::And,
        } = &predicate.kind
        {
            let ids = inputs([right.as_ref()]);
            if pending
                .iter()
                .any(|query| ids.contains(&query.output_column.column_id))
                && effects.typed(left)?.can_share()
            {
                let ExprKind::BooleanConnective { left, right, .. } = predicate.kind else {
                    unreachable!()
                };
                input = plan_filter(input, left.into_inner(), pending, context, factory, control)?;
                return plan_filter(
                    input,
                    right.into_inner(),
                    pending,
                    context,
                    factory,
                    control,
                );
            }
        }
        input = place(
            input,
            pending,
            inputs([&predicate]),
            context,
            factory,
            control,
        )?;
    }
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![input],
        None,
    ))
}
