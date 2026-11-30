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

//! Complete state for an ordered UNION ALL of aggregate SELECT branches.

use super::{
    LogicalPlanKind, LogicalPlanNode, MvFirstRefreshPhysicalQuery, SqlMvFirstRefreshArtifact,
    SqlMvSnapshotPin, build_state_branch, column, complete_select_shape, invalid, pin_state_sql,
    prepare_state_select, relation,
};
use crate::{
    analysis::{ExprKind, LiteralValue, ProjectItem, TypedExpr},
    column_id::ColumnRefFactory,
    common::OutputColumn,
    compiler::SqlCompileError,
    mv_refresh::VisibleAggregateOutput,
    planner::{logical::LogicalUnionNode, payload::PlanProjectNode},
    planning::mv_aggregate_layout::{
        AGGREGATE_UNION_BRANCH_COLUMN, SqlMvAggregateStateColumn, SqlMvAggregateStateTableLayout,
        aggregate_union_branch_identity,
    },
};
use arrow::datatypes::DataType;
use novarocks_functions::{ConstantValidation, PureEngineFunctionCatalog};
use novarocks_parser::ast;
use novarocks_type_contract::{DecimalOverflowPolicy, FunctionValueType, PureCompileControl};

pub(super) struct CompleteShape {
    pub(super) branches: usize,
    pub(super) visible_outputs: Vec<VisibleAggregateOutput>,
}

pub(super) fn complete_shape(
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> Result<CompleteShape, String> {
    let selects = collect_selects(query)?;
    let branches = selects.len();
    if branches < 2 || i32::try_from(branches - 1).is_err() {
        return Err("private aggregate UNION ALL requires exact INTEGER branch ordinals".into());
    }

    let relation = relation(layout).map_err(|error| error.to_string())?;
    let Some(branch_key) = relation.group_keys.first() else {
        return Err("private aggregate UNION ALL layout is missing its branch key".into());
    };
    let column = &layout.state_columns[branch_key.column];
    if branch_key.expression_identity != aggregate_union_branch_identity(branches)
        || column.ddl.name != AGGREGATE_UNION_BRANCH_COLUMN
        || column.value_type != FunctionValueType::new(DataType::Int32, false)
        || !layout
            .hash
            .supports_partition_value_type(&column.value_type)
    {
        return Err("private aggregate UNION ALL differs from its bound branch key".into());
    }

    // One exact scan of T can finish these branches because all of them expose
    // identical visible state ordinals. Original operands remain branch-local.
    let mut outputs = selects.into_iter().map(|select| {
        complete_select_shape(select, layout, relation, 1)
            .map(|(_, outputs)| outputs)
            .ok_or_else(|| {
                "private aggregate UNION ALL has an unsupported SELECT branch".to_owned()
            })
    });
    let mut visible_outputs = outputs.next().expect("at least two branches")?;
    if visible_outputs.len() != layout.visible_columns.len() {
        return Err(
            "private aggregate UNION ALL visible width differs from its bound layout".into(),
        );
    }
    for next in outputs {
        if next? != visible_outputs {
            return Err(
                "private aggregate UNION ALL branches project different state ordinals".into(),
            );
        }
    }
    for output in &mut visible_outputs {
        if let VisibleAggregateOutput::GroupKey(ordinal) = output {
            *ordinal += 1;
        }
    }
    Ok(CompleteShape {
        branches,
        visible_outputs,
    })
}

fn query_body(query: &ast::Query) -> Result<&ast::SetExpr, String> {
    if query.with.is_some()
        || !query.modifiers.is_empty()
        || !query.session_properties.is_empty()
        || !query.functions.is_empty()
    {
        return Err("private aggregate UNION ALL has unsupported query clauses".into());
    }
    Ok(query.body.as_ref())
}

fn collect_selects(query: &ast::Query) -> Result<Vec<&ast::Select>, String> {
    let mut pending = vec![query_body(query)?];
    let mut selects = Vec::new();
    while let Some(body) = pending.pop() {
        match body {
            ast::SetExpr::SetOperation(set)
                if matches!(set.operator, ast::SetOperator::Union)
                    && !set.distinct
                    && set.corresponding.is_none()
                    && set.inputs.len() >= 2 =>
            {
                pending.extend(set.inputs.iter().rev());
            }
            ast::SetExpr::Query(query) => pending.push(query_body(query.query.as_ref())?),
            ast::SetExpr::Select(select) => selects.push(select.as_ref()),
            _ => {
                return Err(
                    "private aggregate UNION ALL requires aggregate SELECT branches".into(),
                );
            }
        }
    }
    Ok(selects)
}

pub(super) fn prepare_build(
    query: &ast::Query,
    pin: &SqlMvSnapshotPin,
    layout: &SqlMvAggregateStateTableLayout,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let CompleteShape { branches, .. } = complete_shape(query, layout)?;
    let mut query = pin_state_sql(query, pin, current_catalog, current_database)?;
    let mut pending = vec![query.body.as_mut()];
    while let Some(body) = pending.pop() {
        match body {
            ast::SetExpr::SetOperation(set) => pending.extend(set.inputs.iter_mut().rev()),
            ast::SetExpr::Query(query) => pending.push(query.query.body.as_mut()),
            ast::SetExpr::Select(select) => prepare_state_select(select, layout, 1)?,
            _ => return Err("private aggregate UNION ALL lost its original SELECT branch".into()),
        }
    }
    let mut artifact = SqlMvFirstRefreshArtifact::from_physical(MvFirstRefreshPhysicalQuery {
        query: Box::new(query),
        root_hash_column: layout.state_columns[layout.group_hash_column]
            .ddl
            .name
            .clone(),
    });
    artifact.captured_sources = pin.uses_captured_sources();
    artifact.private_aggregate = Some(super::PrivateAggregateComputation::BuildUnion {
        layout: layout.clone(),
        branches,
    });
    Ok(artifact)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each branch uses the same original state and compilation owners"
)]
pub(super) fn rewrite(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    branches: usize,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut pending = vec![input];
    let mut leaves = Vec::new();
    while let Some(input) = pending.pop() {
        match &input.kind {
            LogicalPlanKind::Union(union) if union.all && input.children.len() >= 2 => {
                pending.extend(input.children.iter().rev());
            }
            LogicalPlanKind::Project(_) => leaves.push(input),
            _ => {
                return Err(invalid(
                    "private aggregate UNION ALL lost its bound SELECT branches",
                ));
            }
        }
    }
    if leaves.len() != branches || branches < 2 {
        return Err(invalid(
            "private aggregate UNION ALL branch count changed during binding",
        ));
    }
    let children = leaves
        .into_iter()
        .enumerate()
        .map(|(ordinal, leaf)| {
            let branch = i32::try_from(ordinal).map_err(|_| {
                invalid("private aggregate UNION ALL branch ordinal exceeds INTEGER")
            })?;
            build_state_branch(
                leaf,
                layout,
                Some(branch),
                factory,
                installed,
                overflow,
                constants,
                control,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Each branch has independently checked every output against the same T
    // declaration. Mint new slots for the bag union's positional outputs.
    let output_columns = layout
        .state_columns
        .iter()
        .map(|field| {
            let name = field.ddl.name.clone();
            let value_type = field.value_type.clone();
            OutputColumn {
                column_id: factory.create(None, name.clone(), value_type.clone()),
                name,
                value_type,
                is_internal: false,
            }
        })
        .collect();
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns,
        }),
        children,
        None,
    ))
}

pub(super) fn project_branch_key(
    input: LogicalPlanNode,
    key: &SqlMvAggregateStateColumn,
    branch: i32,
    factory: &mut ColumnRefFactory,
) -> Result<(LogicalPlanNode, OutputColumn), SqlCompileError> {
    let mut items = crate::planner::plan_output_columns(&input)?
        .into_iter()
        .map(|field| ProjectItem {
            output_column_id: field.column_id,
            output_name: field.name.clone(),
            expr: column(&field),
        })
        .collect::<Vec<_>>();
    let name = key.ddl.name.clone();
    let value_type = key.value_type.clone();
    let declaration = OutputColumn {
        column_id: factory.create(None, name.clone(), value_type.clone()),
        name,
        value_type,
        is_internal: false,
    };
    items.push(ProjectItem {
        output_column_id: declaration.column_id,
        output_name: declaration.name.clone(),
        expr: TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(i64::from(branch))),
            value_type: declaration.value_type.clone(),
        },
    });
    Ok((
        LogicalPlanNode::new(
            LogicalPlanKind::Project(PlanProjectNode {
                items,
                output_qualifier: None,
            }),
            vec![input],
            None,
        ),
        declaration,
    ))
}
