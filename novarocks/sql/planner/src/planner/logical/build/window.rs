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

use crate::analysis::walk::{Visit, walk_expression};
use crate::analysis::*;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::planner::logical::*;
use crate::planner::optimizer_bridge::property::ordering_spec_from_sort_items;
use crate::planner::ordering::OrderingSpec;
use crate::planner::payload::*;

use super::output::plan_output_columns;

/// Check if an expression contains any WindowCall.
/// Build Window + Project nodes if the projection contains window functions,
/// otherwise just a Project node.
pub(super) fn build_window_and_project(
    input: LogicalPlanNode,
    project_items: Vec<ProjectItem>,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, String> {
    let project_items = dedup_project_item_output_ids(project_items, factory)?;
    let has_window = project_items.iter().any(|item| has_window_call(&item.expr));
    if has_window {
        let mut output_columns = plan_output_columns(&input)?;
        let input_width = output_columns.len();
        let (mut window_exprs, rewritten_items) =
            extract_window_calls(&project_items, &mut output_columns, factory);
        let input = project_window_inputs(
            input,
            &mut window_exprs,
            &mut output_columns,
            input_width,
            factory,
        )?;
        // The analytic operator requires input sorted by (partition_by, order_by).
        // Insert a Sort node before the Window node using the first window
        // function's sort keys.  When window functions have different
        // partition/order signatures, `build_distributed_plan` splits them into
        // separate Sort + Analytic nodes in planner/distributed/build/lowering.rs.
        let first_win = &window_exprs[0];
        let mut sort_items = Vec::new();
        for p in &first_win.partition_by {
            sort_items.push(SortItem {
                expr: p.clone(),
                asc: true,
                nulls_first: true,
            });
        }
        for ob in &first_win.order_by {
            sort_items.push(ob.clone());
        }
        // Tag the Sort with the window's partition columns so the optimizer
        // can require Hash(partition_by) distribution from the child instead
        // of forcing Gather — letting the sort run locally per analytic
        // partition. This mirrors StarRocks's
        // `TSortNode.analytic_partition_exprs` mechanism.
        let analytic_partition_by = first_win.partition_by.clone();
        let input_already_ordered =
            logical_plan_satisfies_window_ordering(&input, &sort_items, &analytic_partition_by);
        let sorted_input = if sort_items.is_empty() || input_already_ordered {
            input
        } else {
            LogicalPlanNode::new(
                LogicalPlanKind::Sort(PlanSortNode {
                    items: sort_items,
                    analytic_partition_by,
                    output_columns: vec![],
                    offset: None,
                    partition_limit: None,
                    topn_type: None,
                }),
                vec![input],
                None,
            )
        };

        let windowed = LogicalPlanNode::new(
            LogicalPlanKind::Window(PlanWindowNode {
                window_exprs,
                output_columns,
            }),
            vec![sorted_input],
            None,
        );
        Ok(LogicalPlanNode::new(
            LogicalPlanKind::Project(PlanProjectNode {
                items: rewritten_items,
                output_qualifier: None,
            }),
            vec![windowed],
            None,
        ))
    } else if !project_items.is_empty() {
        Ok(LogicalPlanNode::new(
            LogicalPlanKind::Project(PlanProjectNode {
                items: project_items,
                output_qualifier: None,
            }),
            vec![input],
            None,
        ))
    } else {
        Ok(input)
    }
}

fn dedup_project_item_output_ids(
    mut project_items: Vec<ProjectItem>,
    factory: &mut ColumnRefFactory,
) -> Result<Vec<ProjectItem>, String> {
    let mut seen = std::collections::HashSet::new();
    for item in &mut project_items {
        if item.output_column_id != ColumnId::UNSET && seen.insert(item.output_column_id) {
            continue;
        }
        let original_id = item.output_column_id;
        item.output_column_id =
            factory.create(None, item.output_name.clone(), item.expr.value_type.clone());
        if original_id != ColumnId::UNSET {
            factory
                .transfer_value_occurrence(original_id, item.output_column_id)
                .map_err(str::to_owned)?;
        }
        seen.insert(item.output_column_id);
    }
    Ok(project_items)
}

/// Sort, peer detection and RANGE arithmetic must all read the same
/// evaluation, even for a volatile key. Assign a fresh slot per occurrence.
fn project_window_inputs(
    input: LogicalPlanNode,
    windows: &mut [WindowExpr],
    output: &mut Vec<OutputColumn>,
    input_width: usize,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, String> {
    let mut computed = Vec::new();
    let mut project_input = |key: &mut TypedExpr, label: &str| {
        let name = format!("__window_{label}_{}", computed.len());
        let column_id = factory.create(None, name.clone(), key.value_type.clone());
        let projected = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier: None,
                column: name.clone(),
            },
            value_type: key.value_type.clone(),
        };
        computed.push(ProjectItem {
            expr: std::mem::replace(key, projected),
            output_name: name,
            output_column_id: column_id,
        });
    };
    for window in windows {
        for key in window
            .partition_by
            .iter_mut()
            .chain(window.order_by.iter_mut().map(|item| &mut item.expr))
        {
            if matches!(key.kind, ExprKind::ColumnRef { .. }) {
                continue;
            }
            project_input(key, "key");
        }
        if let Some(frame) = &mut window.window_frame {
            for bound in [&mut frame.start, &mut frame.end] {
                let (WindowBound::Preceding(offset) | WindowBound::Following(offset)) = bound
                else {
                    continue;
                };
                if let novarocks_scalar_types::WindowFrameOffset::Range {
                    boundary,
                    comparison_key,
                } = offset
                {
                    let [key] = window.order_by.as_slice() else {
                        return Err("missing RANGE key".into());
                    };
                    let ExprKind::FunctionCall { args, .. } = &mut boundary.kind else {
                        return Err("missing RANGE arithmetic".into());
                    };
                    let [left, distance] = &mut args[..] else {
                        return Err("expected two RANGE operands".into());
                    };
                    // A strict arithmetic call can skip its second argument when
                    // the sort key is NULL. Validate the offset independently so
                    // even a NULL peer group observes invalid frame distances.
                    project_input(distance, "distance");
                    replace_range_key(left, &key.expr)?;
                    replace_range_key(comparison_key, &key.expr)?;
                }
            }
        }
    }
    if computed.is_empty() {
        return Ok(input);
    }
    let mut items = output[..input_width]
        .iter()
        .map(|column| ProjectItem {
            expr: TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: column.column_id,
                    qualifier: None,
                    column: column.name.clone(),
                },
                value_type: column.value_type.clone(),
            },
            output_name: column.name.clone(),
            output_column_id: column.column_id,
        })
        .collect::<Vec<_>>();
    output.splice(
        input_width..input_width,
        computed.iter().map(|item| OutputColumn {
            column_id: item.output_column_id,
            name: item.output_name.clone(),
            value_type: item.expr.value_type.clone(),
            is_internal: true,
        }),
    );
    items.extend(computed);
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    ))
}

/// Preserve the independently selected coercion of each key use.
fn replace_range_key(mut operand: &mut TypedExpr, key: &TypedExpr) -> Result<(), String> {
    while operand.value_type != key.value_type {
        let ExprKind::Cast { expr, .. } = &mut operand.kind else {
            return Err("unexpected RANGE key coercion".into());
        };
        operand = expr;
    }
    *operand = key.clone();
    Ok(())
}

fn logical_plan_satisfies_window_ordering(
    input: &LogicalPlanNode,
    required_items: &[SortItem],
    partition_by: &[TypedExpr],
) -> bool {
    match &input.kind {
        LogicalPlanKind::Project(project) if project_preserves_column_identity(project) => {
            logical_plan_satisfies_window_ordering(
                input.unary_input(),
                required_items,
                partition_by,
            )
        }
        LogicalPlanKind::Sort(sort) => {
            logical_sort_satisfies_window_ordering(sort, required_items, partition_by)
        }
        _ => false,
    }
}

fn project_preserves_column_identity(project: &PlanProjectNode) -> bool {
    project.items.iter().all(|item| {
        matches!(
            &item.expr.kind,
            ExprKind::ColumnRef { column_id, .. } if item.output_column_id == *column_id
        )
    })
}

fn logical_sort_satisfies_window_ordering(
    sort: &PlanSortNode,
    required_items: &[SortItem],
    partition_by: &[TypedExpr],
) -> bool {
    let required = ordering_spec_from_sort_items(required_items);
    let provided = ordering_spec_from_sort_items(&sort.items);
    if matches!(required, OrderingSpec::Any) || !provided.satisfies(&required) {
        return false;
    }
    // A regular ORDER BY Sort gathers globally. That is enough only for
    // non-partitioned windows; partitioned windows need the analytic-partition
    // tag unless the child Sort already has an equivalent tag.
    partition_by.is_empty()
        || ordering_spec_from_sort_items(
            &sort
                .analytic_partition_by
                .iter()
                .map(|expr| SortItem {
                    expr: expr.clone(),
                    asc: true,
                    nulls_first: true,
                })
                .collect::<Vec<_>>(),
        )
        .satisfies(&ordering_spec_from_sort_items(
            &partition_by
                .iter()
                .map(|expr| SortItem {
                    expr: expr.clone(),
                    asc: true,
                    nulls_first: true,
                })
                .collect::<Vec<_>>(),
        ))
}

fn has_window_call(expr: &TypedExpr) -> bool {
    !walk_expression(expr, &mut |expr| match &expr.kind {
        ExprKind::WindowCall { .. } => Visit::Stop,
        ExprKind::Lambda { .. } | ExprKind::LambdaFunction { .. } => Visit::SkipChildren,
        _ => Visit::Continue,
    })
}

/// Extract window function calls from the projection items.
/// Returns (window_exprs, rewritten_projection_items).
/// Each window call is replaced with a ColumnRef to its output name.
/// Window calls may be nested inside expressions (e.g., `sum(x) * 100 / sum(sum(x)) OVER (...)`).
fn extract_window_calls(
    items: &[ProjectItem],
    output_columns: &mut Vec<OutputColumn>,
    factory: &mut ColumnRefFactory,
) -> (Vec<WindowExpr>, Vec<ProjectItem>) {
    let mut window_exprs = Vec::new();
    let mut rewritten = Vec::new();

    for item in items {
        if has_window_call(&item.expr) {
            let mut counter = 0usize;
            let mut output_ids = WindowOutputIdAllocator {
                factory,
                output_columns,
                visible_output_column_id: item.output_column_id,
                reuse_visible_output_id: is_exact_window_call(&item.expr),
                visible_output_id_used: false,
            };
            let new_expr = rewrite_window_calls(
                &item.expr,
                &item.output_name,
                &mut output_ids,
                &mut window_exprs,
                &mut counter,
            );
            rewritten.push(ProjectItem {
                expr: new_expr,
                output_name: item.output_name.clone(),
                output_column_id: item.output_column_id,
            });
        } else {
            rewritten.push(item.clone());
        }
    }

    (window_exprs, rewritten)
}

struct WindowOutputIdAllocator<'a> {
    factory: &'a mut ColumnRefFactory,
    output_columns: &'a mut Vec<OutputColumn>,
    visible_output_column_id: ColumnId,
    reuse_visible_output_id: bool,
    visible_output_id_used: bool,
}

impl WindowOutputIdAllocator<'_> {
    fn allocate(&mut self, output_name: &str, value_type: &FunctionValueType) -> ColumnId {
        let reuse_visible_output_id = self.reuse_visible_output_id
            && !self.visible_output_id_used
            && self.visible_output_column_id != ColumnId::UNSET;
        let column_id = if reuse_visible_output_id {
            self.visible_output_id_used = true;
            self.visible_output_column_id
        } else {
            self.factory
                .create(None, output_name.to_string(), value_type.clone())
        };
        self.output_columns.push(OutputColumn {
            column_id,
            name: output_name.to_string(),
            value_type: value_type.clone(),

            is_internal: !reuse_visible_output_id,
        });
        column_id
    }
}

fn is_exact_window_call(mut expr: &TypedExpr) -> bool {
    while let ExprKind::Nested(inner) = &expr.kind {
        expr = inner;
    }
    matches!(expr.kind, ExprKind::WindowCall { .. })
}

/// Recursively rewrite an expression tree, replacing each WindowCall node
/// with a ColumnRef that points to the window function's output column.
#[recursive::recursive]
fn rewrite_window_calls(
    expr: &TypedExpr,
    base_name: &str,
    output_ids: &mut WindowOutputIdAllocator<'_>,
    window_exprs: &mut Vec<WindowExpr>,
    counter: &mut usize,
) -> TypedExpr {
    match &expr.kind {
        ExprKind::WindowCall {
            name,
            args,
            distinct,
            binding,
            function_order_by,
            aggregate_binding,
            partition_by,
            order_by,
            window_frame,
            ignore_nulls,
        } => {
            let win_output_name = if *counter == 0 {
                base_name.to_string()
            } else {
                format!("{}__win{}", base_name, counter)
            };
            *counter += 1;

            // Grouping has consumed the original ORDER BY dependencies. The
            // installed aggregate receives only the channels selected by the FE.
            let function_order_by = if binding
                .aggregate_semantics()
                .is_some_and(novarocks_functions::AggregateSemantics::ignores_input_order)
            {
                Vec::new()
            } else {
                function_order_by.clone().into_inner()
            };
            let output_column_id = output_ids.allocate(&win_output_name, &expr.value_type);

            window_exprs.push(WindowExpr {
                name: name.clone(),
                args: args.clone().into_inner(),
                distinct: *distinct,
                binding: binding.clone(),
                function_order_by,
                aggregate_binding: aggregate_binding.clone(),
                partition_by: partition_by.clone().into_inner(),
                order_by: order_by.clone().into_inner(),
                window_frame: window_frame.as_deref().cloned(),
                result_type: expr.value_type.data_type().clone(),
                output_name: win_output_name.clone(),
                output_column_id,
                ignore_nulls: *ignore_nulls,
            });
            TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: output_column_id,
                    qualifier: None,
                    column: win_output_name,
                },
                value_type: expr.value_type.clone(),
            }
        }
        ExprKind::Let {
            binding,
            initializer,
            body,
        } => TypedExpr {
            value_type: expr.value_type.clone(),
            kind: ExprKind::Let {
                binding: *binding,
                initializer: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    initializer,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
                body: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    body,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
            },
        },
        ExprKind::BooleanConnective { left, right, op } => TypedExpr {
            kind: ExprKind::BooleanConnective {
                left: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    left,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
                op: *op,
                right: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    right,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => TypedExpr {
            kind: ExprKind::FunctionCall {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|arg| {
                        rewrite_window_calls(arg, base_name, output_ids, window_exprs, counter)
                    })
                    .collect(),
                distinct: *distinct,
                binding: binding.clone(),
                volatility: *volatility,
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::AggregateCall {
            name,
            args,
            distinct,
            order_by,
            resolved,
            occurrence,
            filter,
        } => TypedExpr {
            kind: ExprKind::AggregateCall {
                occurrence: occurrence.clone(),
                filter: filter.clone(),
                name: name.clone(),
                args: args
                    .iter()
                    .map(|arg| {
                        rewrite_window_calls(arg, base_name, output_ids, window_exprs, counter)
                    })
                    .collect(),
                distinct: *distinct,
                order_by: order_by
                    .iter()
                    .map(|item| SortItem {
                        expr: rewrite_window_calls(
                            &item.expr,
                            base_name,
                            output_ids,
                            window_exprs,
                            counter,
                        ),
                        asc: item.asc,
                        nulls_first: item.nulls_first,
                    })
                    .collect(),
                resolved: resolved.clone(),
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::Cast {
            cast_mode,
            expr: inner,
            target,
            decimal_overflow_policy,
        } => TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: *cast_mode,
                expr: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    inner,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
                target: target.clone(),
                decimal_overflow_policy: *decimal_overflow_policy,
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::IsNull {
            expr: inner,
            negated,
        } => TypedExpr {
            kind: ExprKind::IsNull {
                expr: novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                    inner,
                    base_name,
                    output_ids,
                    window_exprs,
                    counter,
                )),
                negated: *negated,
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => TypedExpr {
            kind: ExprKind::Case {
                ieee_float_equality: *ieee_float_equality,
                operand: operand.as_ref().map(|inner| {
                    novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                        inner,
                        base_name,
                        output_ids,
                        window_exprs,
                        counter,
                    ))
                }),
                when_then: when_then
                    .iter()
                    .map(|(when, then)| {
                        (
                            rewrite_window_calls(
                                when,
                                base_name,
                                output_ids,
                                window_exprs,
                                counter,
                            ),
                            rewrite_window_calls(
                                then,
                                base_name,
                                output_ids,
                                window_exprs,
                                counter,
                            ),
                        )
                    })
                    .collect(),
                else_expr: else_expr.as_ref().map(|inner| {
                    novarocks_sql_parser::ast::AstBox::new(rewrite_window_calls(
                        inner,
                        base_name,
                        output_ids,
                        window_exprs,
                        counter,
                    ))
                }),
            },
            value_type: expr.value_type.clone(),
        },
        ExprKind::Nested(inner) => TypedExpr {
            kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(
                rewrite_window_calls(inner, base_name, output_ids, window_exprs, counter),
            )),
            value_type: expr.value_type.clone(),
        },
        // For any other node types, return as-is (no window calls inside)
        _ => expr.clone(),
    }
}
