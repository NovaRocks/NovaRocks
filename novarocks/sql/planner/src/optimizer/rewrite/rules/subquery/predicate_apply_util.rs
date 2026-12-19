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

//! Shared helpers for the EXISTS/IN to-join rules (ExistentialApplyToJoin,
//! QuantifiedApplyToJoin). Locates the inner subquery's correlated WHERE and
//! lifts it into a join ON condition, leaving an outer-reference-free `right`
//! subtree.

use std::collections::HashSet;

use super::scalar_utils;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

pub(super) struct LiftedInnerOpt {
    pub right: OptExpr,
    pub on_predicate: Option<ScalarId>,
}

// A rejected candidate short-circuits separately from a typed control failure.
macro_rules! candidate_or_none {
    ($candidate:expr) => {
        match $candidate {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

pub(super) fn lift_correlated_inner_opt(
    inner: OptExpr,
    outer_correlation_column_ids: &[ColumnId],
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<LiftedInnerOpt>, crate::compiler::SqlCompileError> {
    let OptExpr {
        op,
        mut children,
        required_output_columns,
    } = inner;
    Ok(match op {
        Operator::LogicalProject(project) => {
            if children.len() != 1 {
                return Ok(None);
            }
            let filter_plan = children.remove(0);
            let OptExpr {
                op,
                mut children,
                required_output_columns: _,
            } = filter_plan;
            let Operator::LogicalFilter(filter) = op else {
                return Ok(None);
            };
            if children.len() != 1 {
                return Ok(None);
            }
            let input = children.remove(0);
            let predicate = filter.predicate;
            let items = candidate_or_none!(expose_predicate_inner_columns_opt(
                arena,
                project.items,
                predicate,
                &input,
                outer_correlation_column_ids,
                control
            )?);
            let mut right = OptExpr::new(
                Operator::LogicalProject(ProjectOp {
                    items,
                    output_qualifier: project.output_qualifier,
                }),
                vec![input],
            );
            right.required_output_columns = required_output_columns;
            Some(LiftedInnerOpt {
                right,
                on_predicate: Some(predicate),
            })
        }
        Operator::LogicalFilter(filter) => {
            if children.len() != 1 {
                return Ok(None);
            }
            let input = children.remove(0);
            let predicate = filter.predicate;
            if !candidate_or_none!(predicate_inner_refs_available_opt(
                arena,
                predicate,
                &input,
                outer_correlation_column_ids
            )) {
                return Ok(None);
            }
            Some(LiftedInnerOpt {
                right: input,
                on_predicate: Some(predicate),
            })
        }
        _ => None,
    })
}

fn expose_predicate_inner_columns_opt(
    arena: &mut ScalarArena,
    mut items: Vec<ScalarProjectItem>,
    predicate: ScalarId,
    child: &OptExpr,
    outer_correlation_column_ids: &[ColumnId],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<ScalarProjectItem>>, crate::compiler::SqlCompileError> {
    let outer_ids: HashSet<ColumnId> = outer_correlation_column_ids.iter().copied().collect();
    let projected_ids: HashSet<ColumnId> = items.iter().map(|item| item.output_column_id).collect();
    let mut missing_project_ids: HashSet<ColumnId> =
        scalar_utils::collect_column_ids(arena, predicate)
            .into_iter()
            .filter(|column_id| !outer_ids.contains(column_id))
            .filter(|column_id| !projected_ids.contains(column_id))
            .collect();
    if missing_project_ids.is_empty() {
        return Ok(Some(items));
    }

    for output in candidate_or_none!(scalar_utils::opt_output_columns(child, arena).ok()) {
        if missing_project_ids.remove(&output.column_id) {
            items.push(scalar_utils::project_item_for_column(
                arena, &output, control,
            )?);
        }
    }

    Ok(if missing_project_ids.is_empty() {
        Some(items)
    } else {
        None
    })
}

fn predicate_inner_refs_available_opt(
    arena: &ScalarArena,
    predicate: ScalarId,
    child: &OptExpr,
    outer_correlation_column_ids: &[ColumnId],
) -> Option<bool> {
    let outer_ids: HashSet<ColumnId> = outer_correlation_column_ids.iter().copied().collect();
    let inner_ids: HashSet<ColumnId> = scalar_utils::collect_column_ids(arena, predicate)
        .into_iter()
        .filter(|column_id| !outer_ids.contains(column_id))
        .collect();
    if inner_ids.is_empty() {
        return Some(true);
    }

    let child_output_ids: HashSet<ColumnId> = scalar_utils::opt_output_columns(child, arena)
        .ok()?
        .into_iter()
        .map(|output| output.column_id)
        .collect();
    Some(
        inner_ids
            .into_iter()
            .all(|column_id| child_output_ids.contains(&column_id)),
    )
}

#[cfg(test)]
mod legacy {
    use std::collections::HashSet;

    use arrow::datatypes::DataType;

    use crate::analysis::{BinOp, ExprKind, LiteralValue, ProjectItem, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;
    use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
    use crate::planner::payload::PlanProjectNode;
    use crate::planner::plan_output_columns;

    /// Result of lifting a correlated subquery's WHERE into a join ON.
    #[allow(dead_code)] // Consumed by unregistered Task 4/Task 5 rules until Task 6.
    pub(super) struct LiftedInner {
        /// The outer subtree's right child for the join (no outer references).
        pub right: LogicalPlanNode,
        /// The predicate lifted out of the inner Filter (correlation + residual),
        /// or None when the inner had no Filter to lift.
        pub on_predicate: Option<TypedExpr>,
    }

    /// For a correlated Apply.right of shape `[Project?] Filter(<rel>)`, return the
    /// `<rel>` (with the Project re-applied if present) plus the Filter predicate to
    /// move into the ON. Returns None if the expected shape is absent or if the
    /// projected right side cannot expose the inner columns referenced by the lifted
    /// predicate (caller -> Unchanged). For an uncorrelated inner, callers should
    /// NOT call this - they keep `right` intact and build the ON from the IN key /
    /// `true`.
    #[allow(dead_code)] // Consumed by unregistered Task 4/Task 5 rules until Task 6.
    pub(super) fn lift_correlated_inner(
        inner: LogicalPlanNode,
        outer_correlation_column_ids: &[ColumnId],
    ) -> Option<LiftedInner> {
        let LogicalPlanNode {
            kind,
            mut children,
            required_output_columns,
        } = inner;
        match kind {
            LogicalPlanKind::Project(p) => {
                if children.len() != 1 {
                    return None;
                }
                let filter_plan = children.remove(0);
                let LogicalPlanNode {
                    kind,
                    mut children,
                    required_output_columns: _,
                } = filter_plan;
                let LogicalPlanKind::Filter(f) = kind else {
                    return None;
                };
                if children.len() != 1 {
                    return None;
                }
                let input = children.remove(0);
                let predicate = f.predicate;
                let items = expose_predicate_inner_columns(
                    p.items,
                    &predicate,
                    &input,
                    outer_correlation_column_ids,
                )?;
                Some(LiftedInner {
                    right: LogicalPlanNode::new(
                        LogicalPlanKind::Project(PlanProjectNode {
                            items,
                            output_qualifier: p.output_qualifier,
                        }),
                        vec![input],
                        required_output_columns,
                    ),
                    on_predicate: Some(predicate),
                })
            }
            LogicalPlanKind::Filter(f) => {
                if children.len() != 1 {
                    return None;
                }
                let input = children.remove(0);
                let predicate = f.predicate;
                if !predicate_inner_refs_available(
                    &predicate,
                    &input,
                    outer_correlation_column_ids,
                )? {
                    return None;
                }
                Some(LiftedInner {
                    right: input,
                    on_predicate: Some(predicate),
                })
            }
            _ => None,
        }
    }

    fn expose_predicate_inner_columns(
        mut items: Vec<ProjectItem>,
        predicate: &TypedExpr,
        child: &LogicalPlanNode,
        outer_correlation_column_ids: &[ColumnId],
    ) -> Option<Vec<ProjectItem>> {
        let outer_ids: HashSet<ColumnId> = outer_correlation_column_ids.iter().copied().collect();
        let projected_ids: HashSet<ColumnId> =
            items.iter().map(|item| item.output_column_id).collect();
        let mut missing_project_ids: HashSet<ColumnId> = collect_column_id_refs(predicate)
            .into_iter()
            .filter(|column_id| !outer_ids.contains(column_id))
            .filter(|column_id| !projected_ids.contains(column_id))
            .collect();

        if missing_project_ids.is_empty() {
            return Some(items);
        }

        for output in plan_output_columns(child).ok()? {
            if missing_project_ids.remove(&output.column_id) {
                items.push(ProjectItem {
                    expr: TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id: output.column_id,
                            qualifier: None,
                            column: output.name.clone(),
                        },
                        value_type: output.value_type.clone(),
                    },
                    output_name: output.name,
                    output_column_id: output.column_id,
                });
            }
        }

        if missing_project_ids.is_empty() {
            Some(items)
        } else {
            None
        }
    }

    fn predicate_inner_refs_available(
        predicate: &TypedExpr,
        child: &LogicalPlanNode,
        outer_correlation_column_ids: &[ColumnId],
    ) -> Option<bool> {
        let outer_ids: HashSet<ColumnId> = outer_correlation_column_ids.iter().copied().collect();
        let inner_ids: HashSet<ColumnId> = collect_column_id_refs(predicate)
            .into_iter()
            .filter(|column_id| !outer_ids.contains(column_id))
            .collect();
        if inner_ids.is_empty() {
            return Some(true);
        }

        let child_output_ids: HashSet<ColumnId> = plan_output_columns(child)
            .ok()?
            .into_iter()
            .map(|output| output.column_id)
            .collect();
        Some(
            inner_ids
                .into_iter()
                .all(|column_id| child_output_ids.contains(&column_id)),
        )
    }

    /// `Literal(true)` Boolean expr (uncorrelated EXISTS join ON).
    #[allow(dead_code)] // Consumed by unregistered Task 4 rule until Task 6.
    pub(super) fn literal_true() -> TypedExpr {
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Bool(true)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        }
    }

    /// Build a bare `Eq` Boolean predicate `left = right` (the IN join key).
    #[allow(dead_code)]
    pub(super) fn eq(left: TypedExpr, right: TypedExpr) -> TypedExpr {
        crate::common::binary_operator::test_operator(
            BinOp::Eq,
            left,
            right,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
    }
}

#[cfg(test)]
use legacy::lift_correlated_inner;

#[cfg(test)]
mod tests;
