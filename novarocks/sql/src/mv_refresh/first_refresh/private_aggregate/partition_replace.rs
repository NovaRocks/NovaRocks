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

//! Rebuild exactly the complete groups of a proved identity partition slice.

use super::*;
use crate::{
    analysis::JoinKind,
    planner::{
        logical::{LogicalJoinNode, LogicalUnionNode},
        payload::PlanValuesNode,
    },
};
use novarocks_spi::connector::{
    ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
    read_stack::ConnectorExactSourcePartitionSlice,
};
use novarocks_type_contract::{CompileCheckpoints, CompilePhase, OperatorFunction};

pub(crate) struct PartitionReplacement {
    pub(in crate::mv_refresh::first_refresh) sources:
        Vec<super::super::SqlMvPartitionSourceBinding>,
    pub(in crate::mv_refresh::first_refresh) target: SqlMvContentApplyTarget,
    pub(in crate::mv_refresh::first_refresh) group_key_ordinals: Vec<usize>,
    pub(in crate::mv_refresh::first_refresh) affected: ConnectorExactSourcePartitionSlice,
}

#[expect(
    clippy::too_many_arguments,
    reason = "The native rebuild and signed state publication share the original independent planning owners"
)]
pub(super) fn rewrite(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    scope: &PartitionReplacement,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let fields = scope.affected.fields();
    if scope.sources.len() != 1
        || fields.len() != scope.group_key_ordinals.len()
        || scope.affected.keys().is_empty()
        || fields
            .iter()
            .any(|field| field.transform != ConnectorChangePartitionTransform::Identity)
    {
        return Err(invalid(
            "private partition replacement requires its complete exact identity slice",
        ));
    }
    let mut seen = HashSet::new();
    let state_key_columns = scope
        .group_key_ordinals
        .iter()
        .map(|ordinal| {
            let key = relation
                .group_keys
                .get(*ordinal)
                .ok_or_else(|| invalid("private partition slice is not an original group key"))?;
            let declaration = &layout.state_columns[key.column].value_type;
            if !seen.insert(*ordinal)
                || !matches!(declaration.value_type().kind(), ValueKind::String)
            {
                return Err(invalid(
                    "private partition slice requires distinct ordinary VARCHAR identity keys",
                ));
            }
            Ok(key.column)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut original = input.clone();
    super::super::partition_sources::bind_private_aggregate_partition_sources(
        &mut original,
        &scope.sources,
        control,
    )?;
    let new = build_state(
        &original, layout, factory, installed, overflow, constants, control,
    )?;
    let old = read_fixed_state(factory, layout, &scope.target)?;
    let old = select_old_scope(
        old,
        &state_key_columns,
        &scope.affected,
        factory,
        installed,
        overflow,
        control,
    )?;
    let old = signed_side(old, ImvActionColumn::DELETE_VALUE, factory)?;
    let new = signed_side(new, ImvActionColumn::INSERT_VALUE, factory)?;
    let old_fields = crate::planner::plan_output_columns(&old)?;
    let new_fields = crate::planner::plan_output_columns(&new)?;
    if old_fields.len() != new_fields.len()
        || old_fields.iter().zip(&new_fields).any(|(old, new)| {
            old.value_type != new.value_type
                || old.name != new.name
                || old.is_internal != new.is_internal
        })
    {
        return Err(invalid(
            "private partition rebuild does not match its old state declaration",
        ));
    }
    let output_columns = old_fields
        .into_iter()
        .map(|mut field| {
            field.column_id = factory.create(None, field.name.clone(), field.value_type.clone());
            field
        })
        .collect();
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns,
        }),
        vec![old, new],
        None,
    ))
}

fn select_old_scope(
    old: LogicalPlanNode,
    indices: &[usize],
    affected: &ConnectorExactSourcePartitionSlice,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let old_columns = crate::planner::plan_output_columns(&old)?;
    let keys = indices
        .iter()
        .map(|index| {
            let mut field = old_columns[*index].clone();
            field.column_id = factory.create(None, field.name.clone(), field.value_type.clone());
            field
        })
        .collect::<Vec<_>>();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut rows = Vec::with_capacity(affected.keys().len());
    for values in affected.keys() {
        let mut row = Vec::with_capacity(keys.len());
        for (value, key) in values.iter().zip(&keys) {
            work.step()?;
            let kind = match value {
                ConnectorChangePartitionValue::Null if key.value_type.nullable() => {
                    ExprKind::Literal(LiteralValue::Null)
                }
                ConnectorChangePartitionValue::Null => {
                    return Err(invalid(
                        "private partition slice has NULL for a required key",
                    ));
                }
                ConnectorChangePartitionValue::String(value) => {
                    ExprKind::Literal(LiteralValue::String(value.to_string()))
                }
            };
            row.push(TypedExpr {
                kind,
                value_type: key.value_type.clone(),
            });
        }
        rows.push(row);
    }
    work.finish()?;
    let mut condition = None;
    for (index, key) in indices.iter().zip(&keys) {
        let args = vec![column(&old_columns[*index]), column(key)];
        let arguments = kernel_args(&args);
        let operator = OperatorFunction::Identical;
        let binding = installed
            .metadata()
            .resolve_bound_trusted_by_id(
                &FunctionId::try_new(operator.function_id_text())
                    .expect("static identity comparator"),
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                control,
            )
            .map_err(SqlCompileError::from)?;
        let exact = scalar(binding, operator.catalog_name(), args, overflow)?;
        condition = Some(match condition {
            Some(previous) => TypedExpr {
                value_type: exact.value_type.clone(),
                kind: ExprKind::BooleanConnective {
                    left: ast::AstBox::new(previous),
                    op: crate::common::BooleanOp::And,
                    right: ast::AstBox::new(exact),
                },
            },
            None => exact,
        });
    }
    let keys = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows,
            columns: keys,
        }),
        Vec::new(),
        None,
    );
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::LeftSemi,
            condition,
        }),
        vec![old, keys],
        None,
    ))
}

fn signed_side(
    input: LogicalPlanNode,
    weight: i8,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut fields = crate::planner::plan_output_columns(&input)?;
    let action = ImvActionColumn::output_column(factory.create(
        None,
        ImvActionColumn::NAME.to_owned(),
        FunctionValueType::new(DataType::Int8, false),
    ));
    let values = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![vec![TypedExpr {
                value_type: action.value_type.clone(),
                kind: ExprKind::Literal(LiteralValue::Int(i64::from(weight))),
            }]],
            columns: vec![action.clone()],
        }),
        Vec::new(),
        None,
    );
    fields.push(action);
    let signed = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![input, values],
        None,
    );
    let expressions = fields
        .iter()
        .map(|field| (field.name.clone(), column(field)))
        .collect();
    Ok(project(signed, expressions, factory))
}
