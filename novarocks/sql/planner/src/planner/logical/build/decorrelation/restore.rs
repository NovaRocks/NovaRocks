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

//! Retain one padding row when a filter or an offset removes the entire
//! right result for a left instance. Stages that already supply one row
//! (including global aggregates) need no ranking to do this.

use super::*;

struct Rows {
    input: LogicalPlanNode,
    /// TRUE on a real right row, NULL on its replacement.
    present: OutputColumn,
}

impl Decorrelator<'_> {
    pub(super) fn restore_left(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        condition: Option<TypedExpr>,
        identity: Option<&OutputColumn>,
    ) -> Result<LogicalPlanNode> {
        let left_columns = plan_output_columns(&left)?;
        let right_columns = plan_output_columns(&right)?;
        let (left, key) = if let Some(key) = identity {
            (left, Some(key.clone()))
        } else if needs_key(&right) {
            let (left, key) = self.number_rows(left)?;
            (left, Some(key))
        } else {
            (left, None)
        };
        let mut rows = self.padded_rows(left, right, key.as_ref())?;
        if let Some(predicate) = condition {
            rows = self.select_rows(rows, predicate, key.as_ref())?;
        }
        let mut items = pass_through(&left_columns);
        items.extend(
            pass_through(&right_columns)
                .into_iter()
                .map(|item| ProjectItem {
                    expr: when(column_ref(&rows.present), item.expr, None),
                    ..item
                }),
        );
        Ok(projected(rows.input, items))
    }

    #[recursive::recursive]
    fn padded_rows(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        key: Option<&OutputColumn>,
    ) -> Result<Rows> {
        self.control.checkpoint(CompilePhase::LowerProgram, 1)?;
        let columns = plan_output_columns(&left)?;
        let left_ids = ids(&columns);
        if aggregate::has_one_row(&right)
            || limit::expands_left(&right, &left_ids)
            || self.decompose(right.clone(), &left_ids)?.is_some()
        {
            let mut items = pass_through(&plan_output_columns(&right)?);
            let real = self.flag(bool_literal(true));
            let mut present = output_column(&real);
            present.value_type = nullable(item_ref(&real)).value_type;
            items.push(real);
            let input = self.left_join_for(left, projected(right, items), None, key)?;
            return Ok(Rows { input, present });
        }
        let LogicalPlanNode {
            kind, mut children, ..
        } = right;
        match kind {
            LogicalPlanKind::Project(project) => {
                let rows = self.padded_rows(left, children.remove(0), key)?;
                let mut items = pass_through(&columns);
                items.extend(project.items.into_iter().map(|item| ProjectItem {
                    expr: when(column_ref(&rows.present), item.expr, None),
                    ..item
                }));
                items.extend(pass_through(std::slice::from_ref(&rows.present)));
                Ok(Rows {
                    input: projected(rows.input, items),
                    present: rows.present,
                })
            }
            LogicalPlanKind::Filter(filter) => {
                let rows = self.padded_rows(left, children.remove(0), key)?;
                self.select_rows(rows, filter.predicate, key)
            }
            LogicalPlanKind::Sort(sort) if is_relation_order(&sort) => {
                self.padded_rows(left, children.remove(0), key)
            }
            LogicalPlanKind::CTEAnchor(_) if !reads(&children[0], &left_ids) => {
                let rows = self.padded_rows(left, children.remove(1), key)?;
                children.push(rows.input);
                Ok(Rows {
                    input: LogicalPlanNode::new(kind, children, None),
                    present: rows.present,
                })
            }
            LogicalPlanKind::Limit(limit) => {
                let (input, order) = limit::ordered_input(children.remove(0), &limit);
                if consumer::at_most_one(&input) {
                    let rows = self.padded_rows(left, input, key)?;
                    return if limit::keeps_first_row(&limit) {
                        Ok(rows)
                    } else {
                        self.select_rows(rows, bool_literal(false), None)
                    };
                }
                let key = key.ok_or("missing left identity for a correlated limit")?;
                let rows = self.padded_rows(left, input, Some(key))?;
                let (input, kept) =
                    self.rank_rows(rows.input, std::slice::from_ref(key), order, limit)?;
                let rows = Rows {
                    input,
                    present: rows.present,
                };
                match kept {
                    Some(predicate) => self.select_rows(rows, predicate, Some(key)),
                    None => Ok(rows),
                }
            }
            LogicalPlanKind::Aggregate(mut aggregate) if aggregate.empty_groups.is_empty() => {
                let key = key.ok_or("missing left identity for correlated grouping")?;
                let input = self.mark_input_rows(children.remove(0), &mut aggregate)?;
                let rows = self.padded_rows(left, input, Some(key))?;
                // A padding row is the only row of its instance. Keep it
                // apart from a real group whose keys happen to be NULL.
                aggregate.group_by.insert(0, column_ref(&rows.present));
                aggregate.output_columns.insert(0, rows.present.clone());
                let input = self.regroup(rows.input, key.clone(), &columns, aggregate)?;
                Ok(Rows {
                    input,
                    present: rows.present,
                })
            }
            _ => Err(self.unsupported()),
        }
    }

    /// Rank accepted rows first. If there are none, the first rejected row
    /// provides the single replacement, with no exposed right values.
    fn select_rows(
        &mut self,
        rows: Rows,
        predicate: TypedExpr,
        key: Option<&OutputColumn>,
    ) -> Result<Rows> {
        let mut items = pass_through(&plan_output_columns(&rows.input)?);
        let accepted = when(column_ref(&rows.present), predicate, None);
        let flag = self.flag(when(accepted, bool_literal(true), None));
        let present = output_column(&flag);
        items.push(flag);
        let mut input = projected(rows.input, items);
        if let Some(key) = key {
            let order = vec![SortItem {
                expr: column_ref(&present),
                asc: false,
                nulls_first: false,
            }];
            let first = PlanLimitNode {
                requires_order: true,
                limit: Some(1),
                offset: None,
                with_ties: false,
            };
            let (ranked, first) = self.rank_rows(input, std::slice::from_ref(key), order, first)?;
            let kept = TypedExpr {
                value_type: FunctionValueType::new(DataType::Boolean, false),
                kind: ExprKind::BooleanConnective {
                    left: AstBox::new(is_null(column_ref(&present), true)),
                    op: BooleanOp::Or,
                    right: AstBox::new(first.ok_or("missing first row predicate")?),
                },
            };
            input = filtered(ranked, Some(kept));
        }
        Ok(Rows { input, present })
    }
}

#[recursive::recursive]
fn needs_key(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Project(_)
        | LogicalPlanKind::Filter(_)
        | LogicalPlanKind::Sort(_)
        | LogicalPlanKind::Limit(_) => needs_key(&plan.children[0]),
        LogicalPlanKind::CTEAnchor(_) => needs_key(&plan.children[1]),
        _ => !consumer::at_most_one(plan),
    }
}
