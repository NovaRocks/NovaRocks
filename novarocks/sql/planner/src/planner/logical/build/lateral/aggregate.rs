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

//! Aggregates in a LATERAL query.
//!
//! Below an inner join, each left row gets a unique key and the aggregate
//! groups by it. A global aggregate also has a group for a left row without
//! input rows, so its input is a left join whose padding no call may see.
//!
//! A left join over groups cannot get a left row back once HAVING removes its
//! groups. There the aggregate runs over all rows, grouped by the inner sides
//! of the equalities with the left row as well, and the join follows it.

use std::collections::HashSet;

use super::*;

impl LateralPlanner<'_> {
    pub(super) fn push_aggregate(
        &mut self,
        left: LogicalPlanNode,
        input: LogicalPlanNode,
        mut aggregate: LogicalAggregateNode,
    ) -> Result<LogicalPlanNode> {
        if !aggregate.empty_groups.is_empty() {
            return Err(self.unsupported());
        }
        let columns = plan_output_columns(&left)?;
        let (numbered, key) = self.number_rows(left)?;

        let input = if aggregate.group_by.is_empty() {
            let input = self.mark_input_rows(input, &mut aggregate)?;
            self.left_join(numbered, input, None)?
        } else {
            self.push(numbered, input)?
        };

        // Each group has one left row. A group key that is itself a left column
        // is already there.
        let present = ids(&aggregate.output_columns);
        let left_ids = ids(&columns);
        let mut keys = vec![key];
        let mut items = pass_through(&columns);
        for column in columns {
            if present.contains(&column.column_id) {
                continue;
            }
            if !is_group_key_type(&column.value_type) {
                return Err(self.unsupported());
            }
            aggregate.determined_keys.push(column.column_id);
            keys.push(column);
        }
        let outputs: Vec<_> = aggregate
            .output_columns
            .iter()
            .filter(|column| !left_ids.contains(&column.column_id))
            .cloned()
            .collect();
        items.extend(pass_through(&outputs));
        aggregate.group_by.splice(0..0, keys.iter().map(column_ref));
        aggregate.output_columns.splice(0..0, keys);
        let grouped =
            LogicalPlanNode::new(LogicalPlanKind::Aggregate(aggregate), vec![input], None);
        Ok(projected(grouped, items))
    }

    /// Flag the rows of `input` and let the calls read only flagged rows. The
    /// arguments are computed here, so padding rows do not evaluate them.
    fn mark_input_rows(
        &mut self,
        input: LogicalPlanNode,
        aggregate: &mut LogicalAggregateNode,
    ) -> Result<LogicalPlanNode> {
        let columns = plan_output_columns(&input)?;
        let mut items = pass_through(&columns);
        let flag = self.flag(bool_literal(true));
        let is_input_row = nullable(item_ref(&flag));
        let flag_id = flag.output_column_id;
        items.push(flag);
        for call in &mut aggregate.aggregates {
            let source = &call.source;
            // A projected FILTER is NULL in padding rows, so it rejects them.
            let filter = source.filter_input();
            let selected = columns
                .iter()
                .find(|column| Some(column.column_id) == filter)
                .map(column_ref);
            let mut project = |expr: &TypedExpr, projected: Option<ColumnId>| {
                if projected.is_some()
                    || matches!(
                        expr.kind,
                        ExprKind::ColumnRef { .. }
                            | ExprKind::Literal(_)
                            | ExprKind::Constant(_)
                            | ExprKind::LambdaFunction { .. }
                    )
                {
                    return projected;
                }
                let value = match &selected {
                    Some(selected) => when(selected.clone(), expr.clone(), None),
                    None => expr.clone(),
                };
                let item = self.item("__lateral_argument", value);
                let id = item.output_column_id;
                items.push(item);
                Some(id)
            };
            let arguments = source
                .arguments()
                .iter()
                .enumerate()
                .map(|(ordinal, expr)| project(expr, source.projected_argument(ordinal)))
                .collect();
            let order_by = source
                .order_by()
                .iter()
                .enumerate()
                .map(|(ordinal, key)| project(&key.expr, source.projected_order_key(ordinal)))
                .collect();
            if filter.is_none() {
                call.source.set_filter(Some(&is_input_row));
            }
            call.source
                .set_projected_inputs(arguments, order_by, filter.or(Some(flag_id)));
        }
        Ok(projected(input, items))
    }

    /// `right` gives each left row one row. `condition` keeps or clears it.
    pub(super) fn left_join_one_row(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        condition: Option<TypedExpr>,
    ) -> Result<LogicalPlanNode> {
        let left_columns = plan_output_columns(&left)?;
        let right_columns = plan_output_columns(&right)?;
        let joined = self.push(left, right)?;
        let Some(condition) = condition.filter(|expr| !is_true(expr)) else {
            return Ok(joined);
        };
        let mut items = pass_through(&left_columns);
        items.extend(pass_through(&right_columns));
        let flag = self.flag(condition);
        let matched = item_ref(&flag);
        items.push(flag);
        let flagged = projected(joined, items);
        let mut items = pass_through(&left_columns);
        items.extend(
            pass_through(&right_columns)
                .into_iter()
                .map(|item| ProjectItem {
                    expr: when(matched.clone(), item.expr, None),
                    ..item
                }),
        );
        Ok(projected(flagged, items))
    }

    pub(super) fn decompose_aggregate(
        &mut self,
        input: LogicalPlanNode,
        mut aggregate: LogicalAggregateNode,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Body> {
        if aggregate.group_by.is_empty() || !aggregate.empty_groups.is_empty() {
            return Err(self.unsupported());
        }
        let KeyedBody {
            base,
            keys,
            equalities,
            correlated,
            ..
        } = {
            let body = self.decompose(input, left_ids)?;
            self.keyed_body(body, left_ids)?
        };
        let outputs = outputs(pass_through(&aggregate.output_columns));
        aggregate.group_by.extend(keys.iter().map(column_ref));
        aggregate.output_columns.extend(keys);
        let kind = LogicalPlanKind::Aggregate(aggregate);
        if node_reads(&kind, &correlated) {
            return Err(self.unsupported());
        }
        Ok(Body {
            base: Some(LogicalPlanNode::new(kind, vec![base], None)),
            filters: equalities,
            outputs,
        })
    }
}

/// Whether `plan` has one row whatever its input is.
#[recursive::recursive]
pub(super) fn has_one_row(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Aggregate(aggregate) => {
            aggregate.group_by.is_empty() && aggregate.empty_groups.is_empty()
        }
        LogicalPlanKind::Sort(sort) if is_relation_order(sort) => has_one_row(&plan.children[0]),
        LogicalPlanKind::Limit(limit) => {
            limit::keeps_first_row(limit) && has_one_row(&plan.children[0])
        }
        LogicalPlanKind::Project(_) => has_one_row(&plan.children[0]),
        _ => false,
    }
}

/// Types whose values compare, see the check of written GROUP BY keys.
fn is_group_key_type(value_type: &FunctionValueType) -> bool {
    let logical = value_type.logical_type();
    let value_type = value_type.value_type();
    value_type.non_comparable_leaf().is_none()
        && (!value_type.contains_json_leaf()
            || logical == novarocks_scalar_types::ValueLogicalType::Json)
}
