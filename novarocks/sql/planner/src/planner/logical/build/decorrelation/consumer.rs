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

//! Consumption of an already bound right query. Neither consumer changes
//! the order of its DISTINCT, HAVING, ORDER BY or row limits.

use super::*;
use crate::common::binary_operator::typed_call;

/// Direct probing keeps the complete right value and its qualifying rows
/// separate. If a right result is defined per left instance, the expansion
/// supplies the indicator and the optional key for restoring that instance.
pub(in crate::planner::logical::build) enum Probe {
    Direct {
        left: LogicalPlanNode,
        right: Box<LogicalPlanNode>,
        eligibility: Option<TypedExpr>,
    },
    Rows {
        input: LogicalPlanNode,
        present: TypedExpr,
        identity: Option<OutputColumn>,
    },
}

/// Independent subqueries need neither a row identity nor ranking or
/// grouping calls. The scalar assertion checks but never synthesizes a row.
pub(in crate::planner::logical::build) fn independent_scalar(
    left: LogicalPlanNode,
    right: LogicalPlanNode,
    text: &str,
) -> Result<LogicalPlanNode> {
    let mut items = pass_through(&plan_output_columns(&left)?);
    items.extend(scalar_outputs(&plan_output_columns(&right)?));
    let exactly_one = aggregate::has_one_row(&right);
    let right = if at_most_one(&right) {
        right
    } else {
        LogicalPlanNode::new(
            LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::global_at_most_one(text)),
            vec![right],
            None,
        )
    };
    let join = LogicalJoinNode {
        join_type: if exactly_one {
            JoinKind::Cross
        } else {
            JoinKind::LeftOuter
        },
        condition: None,
        naa_author: None,
    };
    let joined = LogicalPlanNode::new(LogicalPlanKind::Join(join), vec![left, right], None);
    Ok(projected(joined, items))
}

fn scalar_outputs(columns: &[OutputColumn]) -> Vec<ProjectItem> {
    pass_through(columns)
        .into_iter()
        .map(|item| ProjectItem {
            expr: nullable(item.expr),
            ..item
        })
        .collect()
}

impl Decorrelator<'_> {
    pub(in crate::planner::logical::build) fn probe(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
    ) -> Result<Probe> {
        let left_ids = ids(&plan_output_columns(&left)?);
        if !reads(&right, &left_ids) {
            return Ok(Probe::Direct {
                left,
                right: Box::new(right),
                eligibility: None,
            });
        }
        if let Some(body) = self.decompose(right.clone(), &left_ids)?
            && let Some((right, eligibility)) = self.probe_input(body, &left_ids)?
        {
            return Ok(Probe::Direct {
                left,
                right: Box::new(right),
                eligibility: Some(eligibility),
            });
        }
        let (left, identity) = if at_most_one(&right) {
            (left, None)
        } else {
            let (numbered, key) = self.number_rows(left)?;
            (numbered, Some(key))
        };
        let mut items = pass_through(&plan_output_columns(&right)?);
        let flag = self.flag(bool_literal(true));
        let present = is_null(nullable(item_ref(&flag)), true);
        items.push(flag);
        let input = self.left_join_for(left, projected(right, items), None, identity.as_ref())?;
        Ok(Probe::Rows {
            input,
            present,
            identity,
        })
    }

    /// Keep local filters on the right and retain the columns that the
    /// qualifying predicate will read above the original projection.
    fn probe_input(
        &self,
        body: Body,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<(LogicalPlanNode, TypedExpr)>> {
        let Some(mut base) = body.base else {
            return Ok(None);
        };
        let mut correlated = Vec::new();
        for filter in body.filters.into_iter().flat_map(split) {
            if expression_reads(&filter.expr, left_ids)
                || filter.volatile
                || self.may_fail(&filter.expr)?
            {
                correlated.push(filter);
            } else {
                base = filtered(base, Some(filter.expr));
            }
        }
        let Some(eligibility) = conjunction(correlated) else {
            return Ok(None);
        };
        let mut items = pass_through(&plan_output_columns(&base)?);
        let mut available: HashSet<_> = items.iter().map(|item| item.output_column_id).collect();
        for output in body.outputs {
            if expression_reads(&output.item.expr, left_ids)
                || output.volatile
                || self.may_fail(&output.item.expr)?
            {
                return Ok(None);
            }
            if available.insert(output.item.output_column_id) {
                items.push(output.item);
            }
        }
        Ok(Some((projected(base, items), eligibility)))
    }

    pub(in crate::planner::logical::build) fn scalar(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        text: &str,
    ) -> Result<LogicalPlanNode> {
        let outer = plan_output_columns(&left)?;
        if !reads(&right, &ids(&outer)) {
            return independent_scalar(left, right, text);
        }
        let inner = plan_output_columns(&right)?;
        let mut items = pass_through(&outer);
        let mut outputs = scalar_outputs(&inner);
        let joined = if at_most_one(&right) {
            self.left_join(left, right, None)?
        } else {
            // Count every row once, including rows whose values are all NULL.
            // Only the joined rows can fail the check, so duplicate keys that
            // the outer relation never references cannot raise an error.
            let cardinality = self
                .bindings
                .scalar
                .clone()
                .ok_or("missing scalar bindings")?;
            let one = TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Int(1)),
                value_type: FunctionValueType::new(DataType::Int64, false),
            };
            let mut aggregate = LogicalAggregateNode {
                group_by: Vec::new(),
                aggregates: Vec::new(),
                output_columns: Vec::new(),
                already_pushed: false,
                empty_groups: Vec::new(),
                determined_keys: Vec::new(),
            };
            let count =
                self.internal_call(&mut aggregate, "count", one.clone(), cardinality.count)?;
            for (item, column) in outputs.iter_mut().zip(&inner) {
                item.expr = column_ref(&self.any_value(&mut aggregate, column)?);
            }
            // The global aggregate restores a missing count to zero before
            // this assertion. The same check covers the per-instance path.
            let joined = self.push_aggregate(left, right, aggregate)?;
            let allowed = typed_call(self.bindings.at_most.clone(), vec![column_ref(&count), one]);
            let binding = cardinality.assertion;
            let assertion = TypedExpr {
                value_type: FunctionValueType::new(DataType::Boolean, false),
                kind: ExprKind::FunctionCall {
                    name: "assert_scalar_subquery".into(),
                    volatility: binding.semantics.volatility,
                    args: vec![allowed].into(),
                    distinct: false,
                    binding,
                },
            };
            let mut checks = pass_through(&plan_output_columns(&joined)?);
            checks.push(self.item("__subquery_assertion", assertion));
            projected(joined, checks)
        };
        items.extend(outputs);
        Ok(projected(joined, items))
    }
}

#[recursive::recursive]
pub(super) fn at_most_one(right: &LogicalPlanNode) -> bool {
    match &right.kind {
        LogicalPlanKind::Values(values) => values.rows.len() <= 1,
        LogicalPlanKind::Filter(_) | LogicalPlanKind::Project(_) | LogicalPlanKind::Sort(_) => {
            at_most_one(&right.children[0])
        }
        LogicalPlanKind::Limit(limit) => {
            (!limit.with_ties && matches!(limit.limit, Some(0 | 1)))
                || at_most_one(&right.children[0])
        }
        LogicalPlanKind::CTEAnchor(_) => at_most_one(&right.children[1]),
        _ => aggregate::has_one_row(right),
    }
}
