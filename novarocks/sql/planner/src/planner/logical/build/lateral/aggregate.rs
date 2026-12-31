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

//! Aggregate right rows by their equality keys when every outer instance
//! with the same keys sees the same group. Otherwise group after the join,
//! retaining the identity of each outer row.

use super::*;
use crate::binding::{AggregateArgumentSource, SqlFunctionBinding};
use novarocks_functions::{AggregateSemantics, FunctionResultType};

impl Decorrelator<'_> {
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
        let global = aggregate.group_by.is_empty();
        if let Some(grouped) =
            self.grouped_by_correlation(input.clone(), aggregate.clone(), &ids(&columns))?
        {
            return self.join_groups(left, grouped, aggregate, global);
        }
        let (numbered, key) = self.number_rows(left)?;
        let input = if global {
            let input = self.mark_input_rows(input, &mut aggregate)?;
            self.left_join_for(numbered, input, None, Some(&key))?
        } else {
            self.push(numbered, input)?
        };
        self.regroup(input, key, &columns, aggregate)
    }

    /// Preserve one copy of each left column without treating a repeated
    /// business key as a row identity. A payload with no grouping equality
    /// is constant within the UUID group, even on a padding row.
    pub(in crate::planner::logical::build) fn regroup(
        &mut self,
        input: LogicalPlanNode,
        key: OutputColumn,
        columns: &[OutputColumn],
        mut aggregate: LogicalAggregateNode,
    ) -> Result<LogicalPlanNode> {
        let present = ids(&aggregate.output_columns);
        let left_ids = ids(columns);
        let mut keys = vec![key];
        let mut items = pass_through(columns);
        let outputs: Vec<_> = aggregate
            .output_columns
            .iter()
            .filter(|column| !left_ids.contains(&column.column_id))
            .cloned()
            .collect();
        for (item, column) in items.iter_mut().zip(columns) {
            if present.contains(&column.column_id) || column.column_id == keys[0].column_id {
                continue;
            }
            if Lateral::can_group(&column.value_type) {
                aggregate.determined_keys.push(column.column_id);
                keys.push(column.clone());
            } else {
                let carried = self.any_value(&mut aggregate, column)?;
                // Every group has a physical row. The hidden aggregate state
                // is nullable but the left value retains its declaration.
                item.expr.kind = column_ref(&carried).kind;
            }
        }
        items.extend(pass_through(&outputs));
        aggregate.group_by.splice(0..0, keys.iter().map(column_ref));
        aggregate.output_columns.splice(0..0, keys);
        let grouped =
            LogicalPlanNode::new(LogicalPlanKind::Aggregate(aggregate), vec![input], None);
        Ok(projected(grouped, items))
    }

    pub(super) fn any_value(
        &mut self,
        aggregate: &mut LogicalAggregateNode,
        column: &OutputColumn,
    ) -> Result<OutputColumn> {
        let binding = self
            .bindings
            .any_value
            .get(&column.value_type)
            .ok_or("missing aggregate binding for a carried column")?
            .clone();
        self.internal_call(aggregate, "any_value", column_ref(column), binding)
    }

    pub(super) fn internal_call(
        &mut self,
        aggregate: &mut LogicalAggregateNode,
        name: &str,
        argument: TypedExpr,
        binding: SqlFunctionBinding,
    ) -> Result<OutputColumn> {
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            return Err("an internal aggregate must return a scalar".into());
        };
        let output = OutputColumn {
            column_id: self.factory.create(None, name.into(), result.clone()),
            name: name.into(),
            value_type: result.clone(),
            is_internal: false,
        };
        aggregate.aggregates.push(AggregateCall {
            name: name.into(),
            distinct: false,
            result_type: result.clone(),
            output_column_id: output.column_id,
            source: AggregateArgumentSource::logical_update(vec![argument], vec![], binding),
        });
        aggregate.output_columns.push(output.clone());
        Ok(output)
    }

    /// Flag the rows of `input` and let the calls read only flagged rows. The
    /// arguments are computed here, so padding rows do not evaluate them.
    pub(super) fn mark_input_rows(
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
        aggregate: LogicalAggregateNode,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<Body>> {
        // A global aggregate creates a row even when the key has no match.
        // It must first join to the left input and restore the empty result.
        if aggregate.group_by.is_empty() {
            return Ok(None);
        }
        self.grouped_by_correlation(input, aggregate, left_ids)
    }

    fn grouped_by_correlation(
        &mut self,
        input: LogicalPlanNode,
        mut aggregate: LogicalAggregateNode,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<Body>> {
        if !aggregate.empty_groups.is_empty() {
            return Ok(None);
        }
        for call in &aggregate.aggregates {
            if aggregate.group_by.is_empty() && !call.result_type.nullable() && !empty_zero(call) {
                return Ok(None);
            }
            // Preaggregation also visits right keys with no consumer.
            // Keep fallible arguments on the joined rows.
            for input in call
                .source
                .arguments()
                .iter()
                .chain(call.source.filter())
                .chain(call.source.order_by().iter().map(|key| &key.expr))
            {
                if is_volatile(input) || self.may_fail(input)? {
                    return Ok(None);
                }
            }
        }
        let Some(body) = self.decompose(input, left_ids)? else {
            return Ok(None);
        };
        let Some(KeyedBody {
            base,
            keys,
            equalities,
            correlated,
            ..
        }) = self.keyed_body(body, left_ids)?
        else {
            return Ok(None);
        };
        if keys.is_empty() {
            return Ok(None);
        }
        let outputs = outputs(pass_through(&aggregate.output_columns));
        aggregate.output_columns.splice(
            aggregate.group_by.len()..aggregate.group_by.len(),
            keys.iter().cloned(),
        );
        aggregate.group_by.extend(keys.iter().map(column_ref));
        let kind = LogicalPlanKind::Aggregate(aggregate);
        if node_reads(&kind, &correlated) {
            return Ok(None);
        }
        Ok(Some(Body {
            base: Some(LogicalPlanNode::new(kind, vec![base], None)),
            filters: equalities,
            outputs,
        }))
    }

    /// The original aggregate's projection and HAVING have not run yet.
    /// Restore the empty group here so all consumers see its value.
    fn join_groups(
        &mut self,
        left: LogicalPlanNode,
        grouped: Body,
        aggregate: LogicalAggregateNode,
        global: bool,
    ) -> Result<LogicalPlanNode> {
        let mut items = pass_through(&plan_output_columns(&left)?);
        let mut right = grouped.base.ok_or("missing keyed aggregate")?;
        let mut outputs = pass_through(&aggregate.output_columns);
        let missing = if global && aggregate.aggregates.iter().any(empty_zero) {
            // The nullable intermediate and the restored expression have
            // different definitions. Keep the old id for the latter alone.
            let LogicalPlanKind::Aggregate(group) = &mut right.kind else {
                return Err("expected a grouped right relation".into());
            };
            for (i, call) in group.aggregates.iter_mut().enumerate() {
                if empty_zero(call) {
                    let column = &mut group.output_columns[group.group_by.len() + i];
                    let id =
                        self.factory
                            .create(None, column.name.clone(), call.result_type.clone());
                    call.output_column_id = id;
                    column.column_id = id;
                    outputs[i].expr = column_ref(column);
                }
            }
            let flag = self.flag(bool_literal(true));
            let missing = is_null(nullable(item_ref(&flag)), false);
            let mut projected_items = pass_through(&plan_output_columns(&right)?);
            projected_items.push(flag);
            right = projected(right, projected_items);
            Some(missing)
        } else {
            None
        };
        let join = LogicalJoinNode {
            join_type: if global {
                JoinKind::LeftOuter
            } else {
                JoinKind::Inner
            },
            condition: conjunction(grouped.filters),
            naa_author: None,
        };
        let joined = LogicalPlanNode::new(LogicalPlanKind::Join(join), vec![left, right], None);
        if global {
            for (item, call) in outputs.iter_mut().zip(&aggregate.aggregates) {
                let value = nullable(item.expr.clone());
                item.expr = if let Some(missing) = &missing
                    && empty_zero(call)
                {
                    let zero = TypedExpr {
                        kind: ExprKind::Literal(LiteralValue::Int(0)),
                        value_type: call.result_type.clone(),
                    };
                    when(missing.clone(), zero, Some(value))
                } else {
                    value
                };
            }
        }
        items.extend(outputs);
        Ok(projected(joined, items))
    }
}

fn empty_zero(call: &AggregateCall) -> bool {
    matches!(
        call.source.binding().aggregate_semantics(),
        Some(
            AggregateSemantics::Count
                | AggregateSemantics::CountIf
                | AggregateSemantics::DistinctCount
                | AggregateSemantics::VariantDistinctCount
                | AggregateSemantics::ApproximateDistinct { .. }
        )
    )
}

/// Whether `plan` has one row whatever its input is.
#[recursive::recursive]
pub(super) fn has_one_row(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Values(values) => values.rows.len() == 1,
        LogicalPlanKind::Aggregate(aggregate) => {
            aggregate.group_by.is_empty() && aggregate.empty_groups.is_empty()
        }
        LogicalPlanKind::Sort(sort) if is_relation_order(sort) => has_one_row(&plan.children[0]),
        LogicalPlanKind::Limit(limit) => {
            limit::keeps_first_row(limit) && has_one_row(&plan.children[0])
        }
        LogicalPlanKind::Project(_) => has_one_row(&plan.children[0]),
        LogicalPlanKind::CTEAnchor(_) => has_one_row(&plan.children[1]),
        _ => false,
    }
}
