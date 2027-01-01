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

//! ORDER BY with LIMIT, OFFSET and FETCH in a LATERAL query.
//!
//! A limit counts the qualifying rows of one left instance. Rank by the
//! equality keys before the join when each instance of a key sees the same
//! ordered rows, or by the identity of the left row after the join.
//!
//! A left join with an expansion of left arrays keeps one padding row for a
//! left row without elements. The padding is alone in its partition, so every
//! limit keeps it.

use std::collections::HashSet;

use super::*;
use novarocks_functions::FunctionResultType;

use crate::binding::SqlFunctionBinding;
use crate::common::binary_operator::typed_call;
use crate::planner::logical::build::window::build_window_and_project;

impl Decorrelator<'_> {
    pub(super) fn push_limit(
        &mut self,
        left: LogicalPlanNode,
        input: LogicalPlanNode,
        limit: PlanLimitNode,
    ) -> Result<LogicalPlanNode> {
        if keeps_first_row(&limit) && aggregate::has_one_row(&input) {
            return self.push(left, input);
        }
        let mut columns = plan_output_columns(&left)?;
        if let Some(Body {
            base: Some(base),
            filters,
            outputs,
        }) = self.decompose_limit(input.clone(), limit.clone(), &ids(&columns))?
        {
            let condition = conjunction(filters);
            let join = LogicalJoinNode {
                join_type: if condition.is_some() {
                    JoinKind::Inner
                } else {
                    JoinKind::Cross
                },
                condition,
                naa_author: None,
            };
            let joined = LogicalPlanNode::new(LogicalPlanKind::Join(join), vec![left, base], None);
            let mut items = pass_through(&columns);
            items.extend(outputs.into_iter().map(|output| output.item));
            return Ok(projected(joined, items));
        }
        columns.extend(plan_output_columns(&input)?);
        let (left, key) = self.number_rows(left)?;
        let (input, order) = ordered_input(input, &limit);
        let joined = self.push(left, input)?;
        let limited = self.limit_rows(joined, &[key], order, limit)?;
        Ok(projected(limited, pass_through(&columns)))
    }

    pub(super) fn decompose_limit(
        &mut self,
        input: LogicalPlanNode,
        limit: PlanLimitNode,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<Body>> {
        let (input, order) = ordered_input(input, &limit);
        let Some(mut body) = self.decompose(input, left_ids)? else {
            return Ok(None);
        };
        if body.base.is_none() {
            // There is one row at most.
            if !keeps_first_row(&limit) {
                body.filters.push(Predicate {
                    expr: bool_literal(false),
                    volatile: false,
                });
            }
            return Ok(Some(body));
        }
        let Some(body) = self.keyed_body(body, left_ids)? else {
            return Ok(None);
        };
        for key in &order {
            if expression_reads(&key.expr, &body.correlated)
                || is_volatile(&key.expr)
                || self.may_fail(&key.expr)?
            {
                return Ok(None);
            }
        }
        Ok(Some(Body {
            base: Some(self.limit_rows(body.base, &body.keys, order, limit)?),
            filters: body.equalities,
            outputs: body.outputs,
        }))
    }

    /// `left LEFT JOIN right ON TRUE`, see `expands_left`.
    pub(super) fn left_join_expansion(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
    ) -> Result<LogicalPlanNode> {
        let mut items = pass_through(&plan_output_columns(&left)?);
        items.extend(
            pass_through(&plan_output_columns(&right)?)
                .into_iter()
                .map(|item| ProjectItem {
                    expr: nullable(item.expr),
                    ..item
                }),
        );
        let (joined, _) = self.expand(left, right)?;
        Ok(projected(joined, items))
    }

    /// The columns of `left` and `right`, and one that tells an element from
    /// padding.
    #[recursive::recursive]
    fn expand(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
    ) -> Result<(LogicalPlanNode, OutputColumn)> {
        let mut items = pass_through(&plan_output_columns(&left)?);
        let right_columns = plan_output_columns(&right)?;
        let LogicalPlanNode {
            kind, mut children, ..
        } = right;
        let input = children.remove(0);
        match kind {
            LogicalPlanKind::TableFunction(mut function) => {
                let position = match function.ordinality {
                    Some(id) => id,
                    None => {
                        let position =
                            output_column(&self.item("__lateral_ordinality", position(0)));
                        let id = position.column_id;
                        function.output_columns.push(position);
                        function.ordinality = Some(id);
                        id
                    }
                };
                function.is_left_join = true;
                for column in &mut function.output_columns {
                    column.value_type = nullable(column_ref(column)).value_type;
                }
                let columns = function.output_columns.clone();
                let Some(position) = columns.iter().find(|column| column.column_id == position)
                else {
                    return Err("UNNEST does not output its ordinality".into());
                };
                let flag = self.flag(TypedExpr {
                    kind: ExprKind::IsNull {
                        expr: AstBox::new(column_ref(position)),
                        negated: true,
                    },
                    value_type: FunctionValueType::new(DataType::Boolean, false),
                });
                let matched = output_column(&flag);
                items.extend(pass_through(&columns));
                items.push(flag);
                let expanded = LogicalPlanNode::new(
                    LogicalPlanKind::TableFunction(function),
                    vec![left],
                    None,
                );
                Ok((projected(expanded, items), matched))
            }
            LogicalPlanKind::Project(project) => {
                let (input, matched) = self.expand(left, input)?;
                items.extend(project.items.into_iter().map(|item| ProjectItem {
                    expr: when(column_ref(&matched), item.expr, None),
                    ..item
                }));
                items.extend(pass_through(std::slice::from_ref(&matched)));
                Ok((projected(input, items), matched))
            }
            LogicalPlanKind::Sort(_) => self.expand(left, input),
            LogicalPlanKind::Limit(limit) => {
                let (left, key) = self.number_rows(left)?;
                let (input, order) = ordered_input(input, &limit);
                let (joined, matched) = self.expand(left, input)?;
                items.extend(
                    pass_through(&right_columns)
                        .into_iter()
                        .map(|item| ProjectItem {
                            expr: nullable(item.expr),
                            ..item
                        }),
                );
                items.extend(pass_through(std::slice::from_ref(&matched)));
                let limited = self.limit_rows(joined, &[key], order, limit)?;
                Ok((projected(limited, items), matched))
            }
            _ => Err(self.unsupported()),
        }
    }

    /// The rows of `input` that `limit` keeps for each value of `keys`.
    pub(in crate::planner::logical::build) fn limit_rows(
        &mut self,
        input: LogicalPlanNode,
        keys: &[OutputColumn],
        order: Vec<SortItem>,
        limit: PlanLimitNode,
    ) -> Result<LogicalPlanNode> {
        if keys.is_empty() {
            let input = if order.is_empty() {
                input
            } else {
                LogicalPlanNode::new(
                    LogicalPlanKind::Sort(PlanSortNode {
                        for_window: false,
                        items: order,
                        analytic_partition_by: vec![],
                        output_columns: vec![],
                        offset: None,
                        partition_limit: None,
                        topn_type: None,
                        distributed: false,
                    }),
                    vec![input],
                    None,
                )
            };
            return Ok(LogicalPlanNode::new(
                LogicalPlanKind::Limit(limit),
                vec![input],
                None,
            ));
        }
        let (ranked, kept) = self.rank_rows(input, keys, order, limit)?;
        Ok(filtered(ranked, kept))
    }

    pub(super) fn rank_rows(
        &mut self,
        input: LogicalPlanNode,
        keys: &[OutputColumn],
        order: Vec<SortItem>,
        limit: PlanLimitNode,
    ) -> Result<(LogicalPlanNode, Option<TypedExpr>)> {
        let mut items = pass_through(&plan_output_columns(&input)?);
        let mut kept = Vec::new();
        let offset = limit.offset.unwrap_or(0);
        if offset > 0 {
            let call = window_call("row_number", &self.bindings.row_number, keys, &order);
            let row = self.item("__lateral_position", call);
            kept.push(self.at_most(position(offset.saturating_add(1)), item_ref(&row)));
            items.push(row);
        }
        if let Some(rows) = limit.limit {
            // Rows equal to the last one have its rank or a smaller one.
            let call = if limit.with_ties {
                window_call("rank", &self.bindings.rank, keys, &order)
            } else {
                window_call("row_number", &self.bindings.row_number, keys, &order)
            };
            let row = self.item("__lateral_position", call);
            kept.push(self.at_most(item_ref(&row), position(rows.saturating_add(offset))));
            items.push(row);
        }
        let ranked = build_window_and_project(input, items, self.factory, self.control)?;
        Ok((ranked, conjunction(kept)))
    }

    fn at_most(&self, left: TypedExpr, right: TypedExpr) -> Predicate {
        Predicate {
            expr: typed_call(self.bindings.at_most.clone(), vec![left, right]),
            volatile: false,
        }
    }
}

pub(super) fn keeps_first_row(limit: &PlanLimitNode) -> bool {
    limit.offset.unwrap_or(0) == 0 && limit.limit != Some(0)
}

/// Whether `plan` only projects and limits an expansion of left arrays.
#[recursive::recursive]
pub(super) fn expands_left(plan: &LogicalPlanNode, left_ids: &HashSet<ColumnId>) -> bool {
    let input = |kept: bool| kept && expands_left(&plan.children[0], left_ids);
    match &plan.kind {
        LogicalPlanKind::TableFunction(_) => is_unit(&plan.children[0]) && reads(plan, left_ids),
        LogicalPlanKind::Project(_) => input(true),
        LogicalPlanKind::Sort(sort) => input(is_relation_order(sort)),
        LogicalPlanKind::Limit(limit) => input(keeps_first_row(limit)),
        _ => false,
    }
}

/// The input of `limit` and the order that the limit reads.
pub(super) fn ordered_input(
    input: LogicalPlanNode,
    limit: &PlanLimitNode,
) -> (LogicalPlanNode, Vec<SortItem>) {
    let LogicalPlanNode {
        kind,
        mut children,
        required_output_columns,
    } = input;
    match kind {
        LogicalPlanKind::Sort(sort) if limit.requires_order => (children.remove(0), sort.items),
        kind => (
            LogicalPlanNode::new(kind, children, required_output_columns),
            vec![],
        ),
    }
}

fn position(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: FunctionValueType::new(DataType::Int64, false),
    }
}

fn window_call(
    name: &str,
    binding: &SqlFunctionBinding,
    partition: &[OutputColumn],
    order: &[SortItem],
) -> TypedExpr {
    let FunctionResultType::Scalar(value_type) = &binding.selected.result_type else {
        unreachable!("a ranking function returns one value")
    };
    TypedExpr {
        value_type: value_type.clone(),
        kind: ExprKind::WindowCall {
            key_sources: WindowKeySources::default(),
            name: name.to_owned(),
            args: vec![].into(),
            distinct: false,
            binding: binding.clone(),
            function_order_by: vec![].into(),
            aggregate_binding: None,
            partition_by: partition.iter().map(column_ref).collect::<Vec<_>>().into(),
            order_by: order.to_vec().into(),
            window_frame: None,
            ignore_nulls: false,
        },
    }
}
