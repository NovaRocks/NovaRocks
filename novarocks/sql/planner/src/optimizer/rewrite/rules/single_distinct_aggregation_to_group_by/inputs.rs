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

//! Bind positions to a stable sequence of unique input values. Allocate real
//! column IDs only once every call is known to use the same set of positions.

use std::collections::{HashMap, HashSet};

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::compiler::SqlCompileError;
use crate::optimizer::logical_props::make_column_ref_expr;
use crate::optimizer::operator::{
    AggregateOutputLayout, LogicalAggregateOp, Operator, ProjectOp, ScalarProjectItem,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

use super::super::utils::opt_output_columns;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Input {
    Column(ColumnId),
    Expression(ScalarId),
}

pub(super) struct Inputs {
    values: Vec<Input>,
    groups: Vec<usize>,
    calls: Vec<Vec<usize>>,
}

impl Inputs {
    pub(super) fn bind(agg: &LogicalAggregateOp, arena: &ScalarArena) -> Option<Self> {
        let mut values = Vec::new();
        let mut positions = HashMap::new();
        let mut bind = |&id: &ScalarId| {
            let value = match arena.node(id) {
                ScalarNode::ColumnRef(column) => Input::Column(*column),
                _ => Input::Expression(id),
            };
            // Every whole argument is demanded on the same child row, after
            // filtering and NULL extension. A row error still occurs here.
            let effects = arena.effects(id);
            if !effects.has_internal_assertion
                && effects.expression.permits_same_row_kernel_replay()
            {
                if let Some(&slot) = positions.get(&value) {
                    return slot;
                }
                positions.insert(value, values.len());
            }
            values.push(value);
            values.len() - 1
        };
        let groups = agg.group_by.iter().map(&mut bind).collect();
        let mut calls = Vec::with_capacity(agg.aggregates.len());
        let mut shared = None;
        for call in &agg.aggregates {
            let args = call
                .source
                .arguments()
                .iter()
                .map(&mut bind)
                .collect::<Vec<_>>();
            let set = args.iter().copied().collect::<HashSet<_>>();
            if shared.as_ref().is_some_and(|first| *first != set) {
                return None;
            }
            shared = Some(set);
            calls.push(args);
        }
        Some(Self {
            values,
            groups,
            calls,
        })
    }

    pub(super) fn project(
        self,
        child: OptExpr,
        upper: &mut LogicalAggregateOp,
        arena: &mut ScalarArena,
        ctx: &RewriteContext<'_>,
    ) -> Result<OptExpr, SqlCompileError> {
        let available = opt_output_columns(&child, arena)
            .map_err(SqlCompileError::Compilation)?
            .into_iter()
            .map(|column| (column.column_id, column))
            .collect::<HashMap<_, _>>();
        let needs_project = self
            .values
            .iter()
            .any(|v| matches!(v, Input::Expression(_)));
        let mut items = Vec::new();
        let mut keys = Vec::with_capacity(self.values.len());
        let mut refs = Vec::with_capacity(self.values.len());
        let control = ctx.control_view();
        for (index, input) in self.values.into_iter().enumerate() {
            let column = match input {
                Input::Column(id) => available.get(&id).cloned().ok_or_else(|| {
                    SqlCompileError::Compilation(format!(
                        "DISTINCT grouping input column {id} is missing"
                    ))
                })?,
                Input::Expression(id) => {
                    let factory = ctx.column_ref_factory().ok_or_else(|| {
                        SqlCompileError::Compilation(
                            "DISTINCT input projection requires a column factory".into(),
                        )
                    })?;
                    let mut factory = factory.borrow_mut();
                    factory.try_reserve_columns(1)?;
                    let name = format!("distinct_input_{index}");
                    let value_type = arena.value_type(id).clone();
                    let column_id = factory.create(None, name.clone(), value_type.clone());
                    OutputColumn {
                        column_id,
                        name,
                        value_type,
                        is_internal: false,
                    }
                }
            };
            let reference = make_column_ref_expr(arena, &column, &control)?;
            if needs_project {
                items.push(ScalarProjectItem {
                    expr: match input {
                        Input::Column(_) => reference,
                        Input::Expression(id) => id,
                    },
                    output_name: column.name.clone(),
                    output_column_id: column.column_id,
                    expr_display: None,
                });
            }
            keys.push(column);
            refs.push(reference);
        }
        upper.group_by = self.groups.into_iter().map(|i| refs[i]).collect();
        for (call, positions) in upper.aggregates.iter_mut().zip(self.calls) {
            let args = positions.into_iter().map(|i| refs[i]).collect();
            *call = super::binding::ordinary_call(call, args, arena, ctx)?;
        }
        let input = if items.is_empty() {
            child
        } else {
            OptExpr::new(
                Operator::LogicalProject(ProjectOp {
                    items,
                    output_qualifier: None,
                }),
                vec![child],
            )
        };
        let lower = LogicalAggregateOp::single(
            refs,
            Vec::new(),
            AggregateOutputLayout::new(keys.clone(), Vec::new()),
            keys,
        );
        Ok(OptExpr::new(Operator::LogicalAggregate(lower), vec![input]))
    }
}
