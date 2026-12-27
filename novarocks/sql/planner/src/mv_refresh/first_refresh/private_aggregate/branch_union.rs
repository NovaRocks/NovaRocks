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
    SqlMvSnapshotPin, build_state_branch, column, complete_select_shape, invalid,
    join_delta_source::SqlMvPrivateAggregateSourceWindow, pin_state_sql, prepare_state_select,
    relation,
};
use crate::{
    analysis::{ExprKind, LiteralValue, ProjectItem, TypedExpr},
    column_id::ColumnRefFactory,
    common::OutputColumn,
    compiler::{SqlCompileError, SqlFunctionCatalog},
    mv_refresh::VisibleAggregateOutput,
    planner::{logical::LogicalUnionNode, payload::PlanProjectNode},
    planning::mv::{IncrementalMvShape, SqlMvPersistenceUnionBranchFacts},
    planning::mv_aggregate_layout::{
        AGGREGATE_UNION_BRANCH_COLUMN, SqlMvAggregateStateColumn, SqlMvAggregateStateTableLayout,
        aggregate_union_branch_identity,
    },
};
use arrow::datatypes::DataType;
use novarocks_functions::AggregateSemantics;
use novarocks_functions::{ConstantValidation, PureEngineFunctionCatalog};
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, PureCompileControl};
use novarocks_sql_parser::{ast, build};

/// One ordered aggregate arm's original source windows. Unchanged arms keep
/// their occurrence census and produce no signed T rows.
#[derive(Clone, Debug)]
pub enum SqlMvPrivateAggregateBranchWindow {
    Single(SqlMvPrivateAggregateSourceWindow),
    Join([SqlMvPrivateAggregateSourceWindow; 2]),
}

impl SqlMvPrivateAggregateBranchWindow {
    pub fn sources(&self) -> &[SqlMvPrivateAggregateSourceWindow] {
        match self {
            Self::Single(source) => std::slice::from_ref(source),
            Self::Join(sources) => sources,
        }
    }

    pub fn has_delta(&self) -> bool {
        self.sources().iter().any(|source| source.has_delta)
    }
}

/// Admit the original grouped numeric SELECT/INNER JOIN arms only when they
/// match the exact bound UNION roster. Connector windows remain FE-owned.
pub fn private_aggregate_union_incremental_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
    roster: &[SqlMvPersistenceUnionBranchFacts],
) -> bool {
    let Ok(shape) = complete_shape(functions, query, layout) else {
        return false;
    };
    let Ok(relation) = relation(layout) else {
        return false;
    };
    let Ok(selects) = collect_selects(query) else {
        return false;
    };
    if roster.len() != shape.branches
        || relation.group_keys.len() <= 1
        || relation.calls.iter().any(|call| {
            !matches!(
                call.contract.semantics(),
                AggregateSemantics::Count | AggregateSemantics::Sum
            ) || !super::incremental::admits_call(call)
        })
    {
        return false;
    }
    let mut seen = std::collections::BTreeSet::new();
    selects
        .into_iter()
        .zip(roster)
        .enumerate()
        .all(|(ordinal, (select, branch))| {
            if usize::try_from(branch.branch_ordinal()).ok() != Some(ordinal)
                || !branch
                    .relation_occurrence_ids()
                    .iter()
                    .all(|occurrence| seen.insert(*occurrence))
            {
                return false;
            }
            let Some((calls, _)) = complete_select_shape(functions, select, layout, relation, 1)
            else {
                return false;
            };
            if !super::has_exact_incremental_operands(&calls, &relation.calls) {
                return false;
            }
            match select.from.as_ref() {
                Some(source) if branch.relation_occurrence_ids().len() == 1 => {
                    crate::planning::mv::plain_table(source).is_some_and(|(table, _)| {
                        table.query_period.is_none() && table.branch.is_none()
                    })
                }
                Some(ast::Relation::Join(join))
                    if branch.relation_occurrence_ids().len() == 2
                        && join.kind == ast::JoinType::Inner =>
                {
                    let query =
                        build::query(ast::SetExpr::Select(ast::AstBox::new(select.clone())));
                    matches!(
                        crate::planning::mv::classify_incremental_mv_query(functions, &query),
                        Ok(IncrementalMvShape::JoinAggregate(_)),
                    )
                }
                _ => false,
            }
        })
}

pub(super) fn validate_windows(
    windows: &[SqlMvPrivateAggregateBranchWindow],
) -> Result<(), SqlCompileError> {
    let mut seen = std::collections::BTreeSet::new();
    if !windows
        .iter()
        .any(SqlMvPrivateAggregateBranchWindow::has_delta)
        || !windows
            .iter()
            .flat_map(SqlMvPrivateAggregateBranchWindow::sources)
            .all(|window| {
                seen.insert(window.occurrence)
                    && !window.qualifier.is_empty()
                    && window.from_snapshot >= 0
                    && window.to_snapshot >= 0
                    && window
                        .equivalent_context_from
                        .is_none_or(|from| from == window.from_snapshot)
                    && if window.has_delta {
                        window.from_snapshot != window.to_snapshot
                            && window.equivalent_context_from.is_none()
                    } else {
                        window.from_snapshot == window.to_snapshot
                            || window.equivalent_context_from == Some(window.from_snapshot)
                    }
            })
    {
        return Err(invalid(
            "private signed UNION lost its distinct original source windows",
        ));
    }
    Ok(())
}

pub(super) struct CompleteShape {
    pub(super) branches: usize,
    pub(super) visible_outputs: Vec<VisibleAggregateOutput>,
}

pub(super) fn complete_shape(
    functions: &dyn SqlFunctionCatalog,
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
        complete_select_shape(functions, select, layout, relation, 1)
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
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    pin: &SqlMvSnapshotPin,
    layout: &SqlMvAggregateStateTableLayout,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let CompleteShape { branches, .. } = complete_shape(functions, query, layout)?;
    let mut query = pin_state_sql(query, pin, current_catalog, current_database)?;
    let mut pending = vec![query.body.as_mut()];
    while let Some(body) = pending.pop() {
        match body {
            ast::SetExpr::SetOperation(set) => pending.extend(set.inputs.iter_mut().rev()),
            ast::SetExpr::Query(query) => pending.push(query.query.body.as_mut()),
            ast::SetExpr::Select(select) => prepare_state_select(functions, select, layout, 1)?,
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
    let leaves = bound_leaves(input, branches)?;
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

    combine_bag(children, factory)
}

pub(super) fn bound_leaves(
    input: &LogicalPlanNode,
    branches: usize,
) -> Result<Vec<&LogicalPlanNode>, SqlCompileError> {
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
    Ok(leaves)
}

pub(super) fn combine_bag(
    mut children: Vec<LogicalPlanNode>,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let Some(first) = children.first() else {
        return Err(invalid("private aggregate UNION has no produced arm"));
    };
    let mut output_columns = crate::planner::plan_output_columns(first)?;
    for child in &children[1..] {
        let fields = crate::planner::plan_output_columns(child)?;
        if fields.len() != output_columns.len()
            || fields
                .iter()
                .zip(&output_columns)
                .any(|(actual, expected)| {
                    actual.name != expected.name
                        || actual.value_type != expected.value_type
                        || actual.is_internal != expected.is_internal
                })
        {
            return Err(invalid(
                "private aggregate UNION arms produced different exact rows",
            ));
        }
    }
    if children.len() == 1 {
        return Ok(children.pop().expect("one arm already verified"));
    }
    for field in &mut output_columns {
        field.column_id = factory.create(None, field.name.clone(), field.value_type.clone());
    }
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns,
        }),
        children,
        None,
    ))
}

pub(super) fn branch_literal(key: &SqlMvAggregateStateColumn, ordinal: i32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(i64::from(ordinal))),
        value_type: key.value_type.clone(),
    }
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
        expr: branch_literal(key, branch),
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
