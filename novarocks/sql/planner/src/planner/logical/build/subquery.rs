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

use super::decorrelation::{Decorrelator, Probe};
use super::output::{column_ref, pass_through};
use crate::analysis::*;
use crate::binding::AggregateArgumentSource;
use crate::column_id::ColumnId;
use crate::column_id::ColumnRefFactory;
use crate::common::{BooleanOp, binary_operator::typed_call};
use crate::planner::payload::AggregateCall;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{FunctionValueType, KeyRelation};

mod placement;
mod quantified;
mod scalar;
use crate::compiler::SqlCompileError;
use crate::planner::logical::*;
use crate::planner::payload::PlanProjectNode;
use novarocks_scalar_types::PureCompileControl;
pub(super) use placement::{
    CandidateJoin, aggregate_inputs, inputs, place, plan_filter, plan_join,
};

use super::output::plan_output_columns;
use super::query::{LogicalQueryContext, plan_scoped_query};

fn append_mark_projection(
    input: LogicalPlanNode,
    projection: ProjectItem,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut items: Vec<_> = plan_output_columns(&input)?
        .into_iter()
        .map(|field| ProjectItem {
            expr: TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: field.column_id,
                    qualifier: None,
                    column: field.name.clone(),
                },
                value_type: field.value_type,
            },
            output_name: field.name,
            output_column_id: field.column_id,
        })
        .collect();
    items.push(projection);
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    ))
}

/// Project a typed JSON value using its original hidden binding.
/// The RHS query has finished its own DISTINCT/ORDER/LIMIT semantics first.
fn project_mark_key(
    input: LogicalPlanNode,
    source: TypedExpr,
    binding: crate::binding::SqlFunctionBinding,
    name: String,
    factory: &mut ColumnRefFactory,
    preserve_input: bool,
) -> Result<(LogicalPlanNode, TypedExpr), SqlCompileError> {
    let novarocks_functions::FunctionResultType::Scalar(value_type) = &binding.selected.result_type
    else {
        return Err("JSON key normalization binding is not scalar".into());
    };
    if value_type.data_type() != &arrow::datatypes::DataType::Binary
        || value_type.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
    {
        return Err("JSON key normalization binding must produce ordinary Binary".into());
    }
    let value_type = value_type.clone();
    let column_id = factory.create(None, name.clone(), value_type.clone());
    let mut items = if preserve_input {
        plan_output_columns(&input)?
            .into_iter()
            .map(|column| ProjectItem {
                expr: TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: column.column_id,
                        qualifier: None,
                        column: column.name.clone(),
                    },
                    value_type: column.value_type,
                },
                output_name: column.name,
                output_column_id: column.column_id,
            })
            .collect()
    } else {
        Vec::new()
    };
    let key = TypedExpr {
        value_type: value_type.clone(),
        kind: ExprKind::FunctionCall {
            name: novarocks_functions::json_canonical::FUNCTION_NAME.into(),
            volatility: binding.semantics.volatility,
            binding,
            args: (vec![source]).into(),
            distinct: false,
        },
    };
    items.push(ProjectItem {
        expr: key,
        output_name: name.clone(),
        output_column_id: column_id,
    });
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    );
    Ok((
        plan,
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier: None,
                column: name,
            },
            value_type,
        },
    ))
}

type ResultPlan = Result<LogicalPlanNode, SqlCompileError>;

fn project(
    input: LogicalPlanNode,
    mut items: Vec<ProjectItem>,
    field: &AnalyzedOutputField,
    expr: TypedExpr,
) -> LogicalPlanNode {
    items.push(ProjectItem {
        expr,
        output_name: field.name.clone(),
        output_column_id: field.column_id,
    });
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    )
}

fn plan_right(
    request: BoundSubquery,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<BoundSubquery<LogicalPlanNode>, SqlCompileError> {
    let mut inner = plan_scoped_query(request.inner, context, factory, control)?;
    placement::simplify_filters(&mut inner, control)?;
    Ok(BoundSubquery {
        inner,
        origin: request.origin,
        update_target: request.update_target,
        output_column: request.output_column,
        aliases: request.aliases,
        outer_columns: request.outer_columns,
        bindings: request.bindings,
        operation: request.operation,
    })
}

fn plan_occurrence(
    left: LogicalPlanNode,
    request: BoundSubquery,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    let request = plan_right(request, context, factory, control)?;
    attach(left, request, factory, control)
}

fn attach(
    mut left: LogicalPlanNode,
    request: BoundSubquery<LogicalPlanNode>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> ResultPlan {
    let BoundSubquery {
        inner: right,
        update_target,
        bindings,
        operation,
        output_column,
        aliases,
        ..
    } = request;
    if let SubqueryOperation::Compare(comparison) = &operation
        && let Some(shared) = &comparison.shared
    {
        let mut items = pass_through(&plan_output_columns(&left)?);
        items.push(shared.clone().into_planner());
        left = super::window::build_window_and_project(left, items, factory, control)?;
    }
    let outer = plan_output_columns(&left)?;
    for (id, field) in aliases {
        left = append_mark_projection(
            left,
            ProjectItem {
                expr: field.column_ref(),
                output_name: field.name,
                output_column_id: id,
            },
        )?;
    }

    let mark = output_column.column_id;
    match operation {
        SubqueryOperation::Scalar { result, text } => {
            let mut d = bindings.map(|b| Decorrelator::new(*b, factory, control));
            scalar::plan(d.as_mut(), left, right, *result, &text, &output_column)
        }
        SubqueryOperation::Exists { count } => {
            let mut d = bindings.map(|b| Decorrelator::new(*b, factory, control));
            match probe_rows(&mut d, left, right)? {
                Probe::Direct {
                    left,
                    right,
                    eligibility,
                } => Ok(LogicalPlanNode::new(
                    LogicalPlanKind::Join(LogicalJoinNode {
                        naa_author: None,
                        join_type: JoinKind::LeftMark {
                            mark,
                            nullable: false,
                        },
                        condition: eligibility,
                    }),
                    vec![left, *right],
                    None,
                )),
                Probe::Rows {
                    input,
                    present,
                    identity,
                } => quantified::combine(
                    d.as_mut().ok_or("missing correlation")?,
                    input,
                    identity,
                    &outer,
                    &output_column,
                    *count.ok_or("missing match count")?,
                    present,
                    None,
                ),
            }
        }
        SubqueryOperation::Compare(comparison) => {
            let SetComparison {
                shared: _,
                probe,
                probe_column,
                mut reference,
                reference_column,
                reduction,
            } = *comparison;
            scalar::bind_fields(&mut reference, &right)?;
            // A direct member can probe on the existing channel. Keeping
            // its identity lets a CTE producer hash directly to the join.
            // Bounds, in contrast, already bind the dedicated probe field.
            let (left, member_probe) = if matches!(reduction, Reduction::Membership { .. })
                && matches!(probe.kind, ExprKind::ColumnRef { .. })
            {
                (left, probe)
            } else {
                let mut visible = pass_through(&plan_output_columns(&left)?);
                visible.push(ProjectItem {
                    expr: probe,
                    output_name: probe_column.name.clone(),
                    output_column_id: probe_column.column_id,
                });
                (
                    super::window::build_window_and_project(left, visible, factory, control)?,
                    probe_column.column_ref(),
                )
            };
            let right = project(right, Vec::new(), &reference_column, reference);
            match reduction {
                Reduction::Bounds { aggregates, result } => {
                    let right = quantified::summarize(right, aggregates)?;
                    let join = LogicalJoinNode {
                        naa_author: None,
                        join_type: JoinKind::Cross,
                        condition: None,
                    };
                    let joined = match bindings {
                        Some(b) => {
                            Decorrelator::new(*b, factory, control).plan_join(left, right, join)?
                        }
                        None => LogicalPlanNode::new(
                            LogicalPlanKind::Join(join),
                            vec![left, right],
                            None,
                        ),
                    };
                    Ok(project(
                        joined,
                        pass_through(&outer),
                        &output_column,
                        result,
                    ))
                }
                Reduction::Membership {
                    equality,
                    identical,
                    count,
                    canonical,
                } => {
                    let mut probe = member_probe;
                    let mut member = reference_column.column_ref();
                    let (mut left, mut right) = (left, right);
                    let canonical_json = canonical.is_some();
                    if let Some(keys) = canonical {
                        let [a, b] = *keys;
                        (left, probe) =
                            project_mark_key(left, probe, a, "__probe_key".into(), factory, true)?;
                        (right, member) = project_mark_key(
                            right,
                            member,
                            b,
                            "__member_key".into(),
                            factory,
                            false,
                        )?;
                    }
                    let mut d = bindings.map(|b| Decorrelator::new(*b, factory, control));
                    match probe_rows(&mut d, left, right)? {
                        Probe::Direct {
                            left,
                            right,
                            eligibility,
                        } => {
                            let (member_relation, binding) = if eligibility.is_some() {
                                (KeyRelation::Equal, equality)
                            } else {
                                (KeyRelation::Identical, identical)
                            };
                            let comparison = typed_call(binding, vec![probe, member]);
                            let condition = match &eligibility {
                                Some(guard) => quantified::and(guard.clone(), comparison.clone()),
                                None => comparison.clone(),
                            };
                            let author = crate::common::naa::NaaAuthorFacts {
                                update_target,
                                canonical_json,
                                comparison,
                                eligibility,
                                member_relation,
                            };
                            Ok(LogicalPlanNode::new(
                                LogicalPlanKind::Join(LogicalJoinNode {
                                    naa_author: Some(Box::new(author)),
                                    join_type: JoinKind::LeftMark {
                                        mark,
                                        nullable: true,
                                    },
                                    condition: Some(condition),
                                }),
                                vec![left, *right],
                                None,
                            ))
                        }
                        Probe::Rows {
                            input,
                            present,
                            identity,
                        } => {
                            let hit = typed_call(equality, vec![probe.clone(), member.clone()]);
                            let unknown = quantified::top_level_null(probe, member);
                            quantified::combine(
                                d.as_mut().ok_or("missing correlation")?,
                                input,
                                identity,
                                &outer,
                                &output_column,
                                *count.ok_or("missing match count")?,
                                quantified::and(present.clone(), hit),
                                Some(quantified::and(present, unknown)),
                            )
                        }
                    }
                }
            }
        }
    }
}

fn probe_rows(
    d: &mut Option<Decorrelator<'_>>,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
) -> Result<Probe, SqlCompileError> {
    match d {
        Some(d) => d.probe(left, right),
        None => Ok(Probe::Direct {
            left,
            right: Box::new(right),
            eligibility: None,
        }),
    }
}
