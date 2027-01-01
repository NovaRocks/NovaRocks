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

//! A candidate expression can consume the same occurrence twice, once in
//! MATCH and again above the join. A hidden right value must be null-extended
//! with its row. A left-only probe must never remove the preserved left row.

// Design: ADR-0486 (docs/adr/ADR-0486-rank-nearest-candidates-by-left-occurrence.md)

use super::*;
use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::planner::payload::PlanValuesNode;

pub(in crate::planner::logical::build) struct CandidateJoin<'a> {
    pub join: LogicalJoinNode,
    pub requests: Vec<BoundSubquery>,
    pub where_present: bool,
    pub ordering: &'a TypedExpr,
}

impl CandidateJoin<'_> {
    pub(in crate::planner::logical::build) fn plan(
        mut self,
        mut left: LogicalPlanNode,
        mut right: LogicalPlanNode,
        context: LogicalQueryContext<'_>,
        factory: &mut ColumnRefFactory,
        control: &dyn PureCompileControl,
    ) -> ResultPlan {
        if self.requests.is_empty() {
            return Ok(joined(left, right, self.join));
        }
        let (filter, comparison) = self.predicates()?;
        let outer = self.join.join_type == JoinKind::LeftOuter;
        let mut left_ids = column_ids(&left)?;
        let mut right_ids = column_ids(&right)?;
        // Analysis has excluded captures. Trace probes in registration order,
        // including references to the output of an earlier occurrence.
        for request in &self.requests {
            let mut used = inputs(request.probe());
            used.extend(&request.outer_columns);
            let id = request.output_column.column_id;
            if !used.is_disjoint(&left_ids) {
                left_ids.insert(id);
            }
            if !used.is_disjoint(&right_ids) {
                right_ids.insert(id);
            }
            if outer && left_ids.contains(&id) && right_ids.contains(&id) {
                return Err(SqlCompileError::Analyze(
                    crate::analyze_error::AnalyzeError::unsupported_query_shape(
                        "Subquery in outer join condition cannot read both inputs",
                        request.origin,
                    ),
                ));
            }
        }
        if statically_empty(&right) {
            // There are no pairs to demand a scalar assertion. Keep the result
            // symbols on the empty side for the ordering of the padding row.
            let mut columns = plan_output_columns(&right)?;
            columns.extend(
                self.requests
                    .iter()
                    .map(|r| r.output_column.planner_column()),
            );
            right = LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    columns,
                    rows: vec![],
                }),
                vec![],
                None,
            );
            self.join.condition = None;
            return Ok(joined(left, right, self.join));
        }

        // An input-free dependency follows its consumer. A scalar used only
        // in the comparison is driven by the candidate input too.
        let mut matched = inputs([&comparison, self.ordering]);
        for request in self.requests.iter().rev() {
            let id = request.output_column.column_id;
            if matched.contains(&id) {
                matched.extend(inputs(request.probe()));
            }
            if left_ids.contains(&id) && !right_ids.contains(&id) {
                left_ids.extend(inputs(request.probe()));
            } else if outer || matched.contains(&id) {
                right_ids.extend(inputs(request.probe()));
            }
        }
        let (candidate, retained) = match filter {
            Some(predicate) if outer => {
                split_filter(predicate, &self.requests, &left_ids, &matched, control)?
            }
            predicate => (None, predicate),
        };
        self.join.condition = Some(match retained {
            Some(predicate) => quantified::and(predicate, comparison),
            None => comparison,
        });

        let mut pairs = Vec::new();
        let mut right_requests = Vec::new();
        for request in self.requests {
            let id = request.output_column.column_id;
            if !outer
                && (!matched.contains(&id) || (left_ids.contains(&id) && right_ids.contains(&id)))
            {
                pairs.push(request);
            } else if left_ids.contains(&id) {
                left = plan_occurrence(left, request, context, factory, control)?;
            } else {
                right_requests.push(request);
            }
        }
        if let Some(predicate) = candidate {
            right = plan_filter(
                right,
                predicate,
                &mut right_requests,
                context,
                factory,
                control,
            )?;
        }
        for request in right_requests {
            right = plan_occurrence(right, request, context, factory, control)?;
        }
        plan_join(left, right, self.join, pairs, context, factory, control)
    }

    fn predicates(&mut self) -> Result<(Option<TypedExpr>, TypedExpr), SqlCompileError> {
        let on = self
            .join
            .condition
            .take()
            .ok_or("missing NEAREST condition")?;
        if !self.where_present {
            return Ok((None, on));
        }
        let ExprKind::BooleanConnective {
            left,
            op: BooleanOp::And,
            right,
        } = on.kind
        else {
            return Err("missing NEAREST WHERE and MATCH conjunction".into());
        };
        Ok((Some(left.into_inner()), right.into_inner()))
    }
}

fn column_ids(plan: &LogicalPlanNode) -> Result<HashSet<ColumnId>, String> {
    Ok(plan_output_columns(plan)?
        .into_iter()
        .map(|c| c.column_id)
        .collect())
}

/// Only a complete conjunct can become a filtering consumer. Test the
/// original probes as well as the replacement columns. In particular a later
/// filter must not suppress a preceding error or volatile evaluation.
fn split_filter(
    predicate: TypedExpr,
    requests: &[BoundSubquery],
    left: &HashSet<ColumnId>,
    matched: &HashSet<ColumnId>,
    control: &dyn PureCompileControl,
) -> Result<(Option<TypedExpr>, Option<TypedExpr>), SqlCompileError> {
    let effects = ScalarEffectQuery {
        functions: None,
        control,
    };
    let mut unsafe_results = HashSet::new();
    let mut marks = HashSet::new();
    for request in requests {
        let id = request.output_column.column_id;
        marks.insert(id);
        let mut shareable = |expr: &TypedExpr| effects.typed(expr).map(|e| e.can_share());
        let safe = match &request.operation {
            // Even an independent scalar may assert cardinality.
            SubqueryOperation::Scalar { .. } => false,
            SubqueryOperation::Exists { .. } => true,
            SubqueryOperation::Compare(comparison) => {
                let probe = request.probe().expect("comparison has a probe");
                inputs([probe]).is_disjoint(&unsafe_results)
                    && shareable(probe)?
                    && shareable(&comparison.reference)?
            }
        };
        if !safe
            || !crate::analysis::walk::try_for_each_query_expression(
                &request.inner,
                &mut shareable,
            )?
        {
            unsafe_results.insert(id);
        }
    }
    let mut terms = vec![predicate];
    let mut movable = Vec::new();
    let mut retained = Vec::new();
    let mut safe = true;
    while let Some(term) = terms.pop() {
        if let ExprKind::BooleanConnective {
            left,
            op: BooleanOp::And,
            right,
        } = term.kind
        {
            terms.extend([right.into_inner(), left.into_inner()]);
            continue;
        }
        let used = inputs([&term]);
        safe &= used.is_disjoint(&unsafe_results) && effects.typed(&term)?.can_share();
        // A regular quote column may feed both WHERE and MATCH. Only
        // consuming a shared subquery result would deprive MATCH of it.
        if safe
            && used.is_disjoint(left)
            && !used.is_disjoint(&marks)
            && !used.intersection(&marks).any(|id| matched.contains(id))
        {
            movable.push(term);
        } else {
            retained.push(term);
        }
    }
    Ok((
        movable.into_iter().reduce(quantified::and),
        retained.into_iter().reduce(quantified::and),
    ))
}

/// Limit the proof to empty VALUES and an unconditional rejection of the
/// FROM-less unit. Neither estimates nor unsuccessful comparisons imply this.
fn statically_empty(mut plan: &LogicalPlanNode) -> bool {
    loop {
        match &plan.kind {
            LogicalPlanKind::Values(values) => return values.rows.is_empty(),
            LogicalPlanKind::Project(_) | LogicalPlanKind::Sort(_) | LogicalPlanKind::Limit(_) => {}
            LogicalPlanKind::Filter(filter) => {
                if matches!(
                    filter.predicate.kind,
                    ExprKind::Literal(LiteralValue::Bool(false))
                ) && matches!(&plan.unary_input().kind, LogicalPlanKind::Values(values)
                        if values.columns.is_empty() && values.rows.len() == 1)
                {
                    return true;
                }
            }
            _ => return false,
        }
        plan = plan.unary_input();
    }
}
