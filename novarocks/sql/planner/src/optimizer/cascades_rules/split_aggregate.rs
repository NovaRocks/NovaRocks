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

use novarocks_scalar_types::FunctionValueType;

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{
    AggStage, AggregateOutputLayout, LogicalAggregateOp, Operator, ScalarAggregateSpec,
};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;

pub(crate) struct SplitAggregateRule;

impl Rule for SplitAggregateRule {
    fn name(&self) -> &str {
        "SplitAggregateRule"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalAggregate(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalAggregate(agg) = &expr.op else {
            return Ok(Vec::new());
        };
        if !is_eligible(agg, &memo.scalars, control)? {
            return Ok(Vec::new());
        }

        let local_output_columns = local_output_columns(agg, &memo.scalars);
        let local_output_layout = AggregateOutputLayout::new(
            local_output_columns
                .iter()
                .take(agg.group_by.len())
                .cloned()
                .collect(),
            local_output_columns
                .iter()
                .skip(agg.group_by.len())
                .cloned()
                .collect(),
        )
        .with_empty_groups(agg.output_layout.empty_groups.clone());
        remember_group_key_output_displays(&mut memo.scalars, &agg.group_by, &local_output_columns);
        let local_group_by = aggregate_group_key_output_ref(
            &mut memo.scalars,
            &local_output_columns,
            agg.group_by.len(),
            control,
        )?;
        remember_group_key_output_displays(
            &mut memo.scalars,
            &local_group_by,
            &agg.output_layout.group_key_columns,
        );
        // The local stage starts the empty groups, on every task. The global
        // stage merges them with the rows of other tasks.
        let global_output_layout = agg.output_layout.clone().with_empty_groups(Vec::new());
        let state_inputs = local_output_layout
            .aggregate_columns
            .iter()
            .map(|column| Some(column.column_id))
            .collect();
        let local = LogicalAggregateOp::staged(
            AggStage::Local,
            agg.group_by.clone(),
            agg.aggregates.clone(),
            local_output_layout,
            local_output_columns,
            vec![None; agg.aggregates.len()],
            true,
        );
        let local_op = Operator::LogicalAggregate(local);
        let local_group = find_existing_logical_group(memo, &local_op, &expr.children)
            .unwrap_or_else(|| {
                let local_id = memo.next_expr_id();
                memo.new_group(MExpr {
                    id: local_id,
                    op: local_op,
                    children: expr.children.clone(),
                })
            });
        let global = LogicalAggregateOp::staged(
            AggStage::Global,
            local_group_by,
            agg.aggregates.clone(),
            global_output_layout,
            agg.output_columns.clone(),
            state_inputs,
            true,
        );
        Ok(vec![NewExpr {
            op: Operator::LogicalAggregate(global),
            children: vec![local_group],
        }])
    }
}

fn remember_group_key_output_displays(
    scalars: &mut ScalarArena,
    group_by: &[ScalarId],
    output_columns: &[OutputColumn],
) {
    for (scalar_id, output) in group_by.iter().zip(output_columns.iter()) {
        scalars.remember_column_display_from_scalar(output.column_id, *scalar_id);
    }
}

fn is_eligible(
    agg: &LogicalAggregateOp,
    arena: &ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    use crate::agg_mergeability::{AggMergeability, scalar_aggregate_mergeability};

    if agg.stage != AggStage::Single
        || agg.is_split
        || agg.state_inputs.iter().any(Option::is_some)
        || (agg.aggregates.is_empty() && agg.group_by.is_empty())
    {
        return Ok(false);
    }
    for call in &agg.aggregates {
        if scalar_aggregate_mergeability(call, arena, control)? != AggMergeability::TwoPhase {
            return Ok(false);
        }
    }
    Ok(true)
}

fn local_output_columns(agg: &LogicalAggregateOp, arena: &ScalarArena) -> Vec<OutputColumn> {
    let mut columns = Vec::with_capacity(agg.group_by.len() + agg.aggregates.len());
    columns.extend(agg.group_by.iter().enumerate().map(|(idx, expr)| {
        let layout_column = agg
            .output_layout
            .group_key_columns
            .get(idx)
            .filter(|output| output.column_id != ColumnId::UNSET);
        let name = layout_column
            .map(|output| output.name.clone())
            .unwrap_or_else(|| scalar_expr::scalar_display_name(arena, *expr));
        let column_id = layout_column
            .map(|output| output.column_id)
            .unwrap_or_else(|| {
                group_key_output_column_id(
                    arena,
                    *expr,
                    &name,
                    &agg.output_layout.group_key_columns,
                )
            });
        OutputColumn {
            column_id,
            name,
            value_type: arena.value_type(*expr).clone(),

            is_internal: layout_column
                .map(|output| output.is_internal)
                .unwrap_or(false),
        }
    }));
    columns.extend(agg.aggregates.iter().enumerate().map(|(idx, call)| {
        let name = scalar_expr::aggregate_display_name(
            arena,
            &call.name,
            call.source.arguments(),
            call.distinct,
            call.source.order_by(),
        );
        let source_output = aggregate_output_column(agg, idx);
        OutputColumn {
            column_id: aggregate_output_column_id(&name, source_output),
            name,
            value_type: local_aggregate_intermediate_type(call),

            is_internal: true,
        }
    }));
    columns
}

fn local_aggregate_intermediate_type(call: &ScalarAggregateSpec) -> FunctionValueType {
    // The phase produces its selected state contract. Widening only this
    // planner column would disagree with the producer's frozen ValueDef and
    // give the two sides of an exchange different complete declarations.
    crate::functions::aggregate_selection(call.source.binding())
        .intermediate_type
        .clone()
}

pub(crate) fn group_key_output_column_id(
    arena: &ScalarArena,
    expr: ScalarId,
    display_name: &str,
    existing_outputs: &[OutputColumn],
) -> ColumnId {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => *column_id,
        _ => existing_outputs
            .iter()
            .find(|output| output.name == display_name)
            .map(|output| output.column_id)
            .unwrap_or(ColumnId::UNSET),
    }
}

fn aggregate_output_column_id(
    display_name: &str,
    source_output: Option<&OutputColumn>,
) -> ColumnId {
    source_output
        .filter(|output| output.name == display_name || output.column_id != ColumnId::UNSET)
        .map(|output| output.column_id)
        .unwrap_or(ColumnId::UNSET)
}

fn aggregate_output_column(
    agg: &LogicalAggregateOp,
    aggregate_idx: usize,
) -> Option<&OutputColumn> {
    agg.output_layout.aggregate_columns.get(aggregate_idx)
}

pub(crate) fn aggregate_group_key_output_ref(
    arena: &mut ScalarArena,
    local_output_columns: &[OutputColumn],
    group_by_len: usize,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarId>, crate::compiler::SqlCompileError> {
    local_output_columns
        .iter()
        .take(group_by_len)
        .map(|output| {
            arena.remember_project_output_display(output.column_id, None, output.name.clone());
            arena.intern_observed(
                ScalarNode::ColumnRef(output.column_id),
                output.value_type.clone(),
                control,
            )
        })
        .collect()
}

pub(crate) fn find_existing_logical_group(
    memo: &Memo,
    op: &Operator,
    children: &[usize],
) -> Option<usize> {
    let op_debug = format!("{op:?}");
    memo.groups.iter().position(|group| {
        group
            .logical_exprs
            .iter()
            .any(|expr| expr.children == children && format!("{:?}", expr.op) == op_debug)
    })
}

#[cfg(test)]
mod tests;
