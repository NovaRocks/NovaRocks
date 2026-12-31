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

use crate::analysis::expr_identity::{expression_can_share_evaluation, typed_expr_semantically_eq};
use crate::compiler::SqlCompileError;
use novarocks_scalar_types::{FunctionValueType, PureCompileControl};
use std::collections::{BTreeMap, HashMap};

use crate::analysis::walk::{Visit, walk_expression};
use crate::analysis::*;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::planner::logical::*;
use crate::planner::optimizer_bridge::property::ordering_spec_from_sort_items;
use crate::planner::ordering::OrderingSpec;
use crate::planner::payload::*;

use super::output::plan_output_columns;

fn row_producer(item: &ProjectItem, factory: &ColumnRefFactory) -> Option<ColumnId> {
    // GROUP BY ordinals may have replaced the entire field access with a key.
    // A projected key already contains the field value.
    if matches!(item.expr.kind, ExprKind::ColumnRef { .. }) {
        return None;
    }
    factory.row_producers.get(&item.output_column_id).copied()
}

/// Build Window + Project nodes if the projection contains window functions,
/// otherwise just a Project node.
pub(super) fn build_window_and_project(
    input: LogicalPlanNode,
    project_items: Vec<ProjectItem>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut project_items = dedup_project_item_output_ids(project_items, factory)?;
    if !project_items
        .iter()
        .any(|item| row_producer(item, factory).is_some())
    {
        return project_with_windows(input, project_items, factory, control);
    }
    // Select each ROW once after aggregation and window extraction. Two
    // occurrences have distinct symbols even when their syntax is identical.
    let mut producers = std::collections::HashSet::new();
    let mut inner = Vec::new();
    for item in &mut project_items {
        if let Some(id) = row_producer(item, factory) {
            let ExprKind::FunctionCall { args, .. } = &mut item.expr.kind else {
                return Err("ROW projection lost its field expression".to_owned().into());
            };
            let source = std::mem::replace(&mut args[0], projection_reference(id, "row", factory));
            if producers.insert(id) {
                inner.push(ProjectItem {
                    expr: source,
                    output_name: "row".into(),
                    output_column_id: id,
                });
            }
        } else {
            let reference = projection_reference(item.output_column_id, &item.output_name, factory);
            inner.push(ProjectItem {
                expr: std::mem::replace(&mut item.expr, reference),
                output_name: item.output_name.clone(),
                output_column_id: item.output_column_id,
            });
        }
    }
    let input = project_with_windows(input, inner, factory, control)?;
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: project_items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    ))
}

fn projection_reference(id: ColumnId, name: &str, factory: &ColumnRefFactory) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_owned(),
        },
        value_type: factory.get(id).value_type.clone(),
    }
}

fn project_with_windows(
    input: LogicalPlanNode,
    project_items: Vec<ProjectItem>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let has_window = project_items.iter().any(|item| has_window_call(&item.expr));
    if has_window {
        let mut output_columns = plan_output_columns(&input)?;
        let input_width = output_columns.len();
        let (mut window_exprs, rewritten_items) =
            extract_window_calls(&project_items, &mut output_columns, factory);
        let input = project_window_keys(
            input,
            &mut window_exprs,
            &mut output_columns,
            input_width,
            factory,
            control,
        )?;
        let windowed = build_groups(input, window_exprs, output_columns)?;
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

/// Column ordinals are local to this SELECT and assigned before reordering.
/// A frame belongs to a call, so it cannot split calls sharing one row order.
#[derive(Eq, PartialEq, Ord, PartialOrd)]
struct WindowGroup {
    singleton: bool,
    partition: Vec<usize>,
    order: Vec<(usize, bool, bool)>,
}

// Design: ADR-0406 (docs/adr/ADR-0406-share-typed-ordering-and-preserve-window-frames.md)
fn build_groups(
    mut input: LogicalPlanNode,
    calls: Vec<(WindowExpr, WindowKeySources)>,
    mut columns: Vec<OutputColumn>,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let outputs = columns.split_off(columns.len() - calls.len());
    let constants: std::collections::HashSet<_> = match &input.kind {
        LogicalPlanKind::Project(project) => project
            .items
            .iter()
            .filter(|item| item.expr.is_constant_value())
            .map(|item| item.output_column_id)
            .collect(),
        _ => Default::default(),
    };
    let mut ordinals = HashMap::new();
    let mut ordinal = |expr: &TypedExpr| -> Result<usize, SqlCompileError> {
        let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
            return Err("window key is missing its projected input".into());
        };
        let next = ordinals.len();
        Ok(*ordinals.entry(*column_id).or_insert(next))
    };
    let mut groups = BTreeMap::new();
    for ((call, _), output) in calls.into_iter().zip(outputs) {
        let group = WindowGroup {
            singleton: call
                .partition_by
                .iter()
                .all(|key| matches!(key.value_type.data_type(), arrow::datatypes::DataType::Null) || matches!(key.kind, ExprKind::ColumnRef { column_id, .. } if constants.contains(&column_id))),
            partition: call
                .partition_by
                .iter()
                .map(&mut ordinal)
                .collect::<Result<_, _>>()?,
            order: call
                .order_by
                .iter()
                .map(|key| {
                    Ok::<_, SqlCompileError>((ordinal(&key.expr)?, key.asc, key.nulls_first))
                })
                .collect::<Result<_, _>>()?,
        };
        groups
            .entry(group)
            .or_insert_with(Vec::new)
            .push((call, output));
    }
    let layer = groups
        .values()
        .next()
        .map(|group| group[0].0.output_column_id);
    for group in groups.into_values() {
        let (window_exprs, results): (Vec<_>, Vec<_>) = group.into_iter().unzip();
        let first = &window_exprs[0];
        let partition = &first.partition_by;
        let items = partition
            .iter()
            .map(|expr| SortItem {
                expr: expr.clone(),
                asc: true,
                nulls_first: true,
            })
            .chain(first.order_by.iter().cloned())
            .collect::<Vec<_>>();
        // A partitioned precursor carries the exact ranking signature until
        // pruning and predicate pushdown finish. The local planner chooses
        // the actual order after the optimizer has selected remote edges.
        let owns_sort = !partition.is_empty()
            || (!items.is_empty() && !logical_plan_satisfies_window_ordering(&input, &items));
        if owns_sort {
            input = LogicalPlanNode::new(
                LogicalPlanKind::Sort(PlanSortNode {
                    for_window: true,
                    items,
                    analytic_partition_by: partition.clone(),
                    output_columns: vec![],
                    offset: None,
                    partition_limit: None,
                    topn_type: None,
                    distributed: false,
                }),
                vec![input],
                None,
            );
        }
        columns.extend(results);
        input = LogicalPlanNode::new(
            LogicalPlanKind::Window(PlanWindowNode {
                planning: WindowPlanning {
                    layer,
                    ..Default::default()
                },
                local: None,
                owns_sort,
                window_exprs,
                output_columns: columns.clone(),
            }),
            vec![input],
            None,
        );
    }
    Ok(input)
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
/// evaluation, even for a volatile named key.
fn project_window_keys(
    input: LogicalPlanNode,
    windows: &mut [(WindowExpr, WindowKeySources)],
    output: &mut Vec<OutputColumn>,
    input_width: usize,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut computed: Vec<ProjectItem> = Vec::new();
    // Named keys are the same occurrence even when volatile. Independent
    // occurrences additionally require a shareable evaluation in this scope.
    let mut named = HashMap::<(_, usize), usize>::new();
    let mut reusable = Vec::<usize>::new();
    let mut project_key = |key: &mut TypedExpr,
                           source: Option<(&std::sync::Arc<()>, usize)>|
     -> Result<(), SqlCompileError> {
        let source = source.map(|(id, index)| (std::sync::Arc::as_ptr(id), index));
        let mut existing = source.and_then(|id| named.get(&id).copied());
        if existing.is_none() && expression_can_share_evaluation(key, control)? {
            for &index in &reusable {
                if typed_expr_semantically_eq(&computed[index].expr, key, control)? {
                    existing = Some(index);
                    break;
                }
            }
            if existing.is_none() {
                reusable.push(computed.len());
            }
        }
        if let Some(id) = source {
            named.insert(id, existing.unwrap_or(computed.len()));
        }
        if let Some(index) = existing {
            let item = &computed[index];
            key.kind = ExprKind::ColumnRef {
                column_id: item.output_column_id,
                qualifier: None,
                column: item.output_name.clone(),
            };
            return Ok(());
        }
        let name = format!("__window_key_{}", computed.len());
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
        Ok(())
    };
    for (window, sources) in windows {
        for (i, key) in window.partition_by.iter_mut().enumerate() {
            if !matches!(key.kind, ExprKind::ColumnRef { .. }) {
                project_key(key, sources.partition.as_ref().map(|s| (s, i)))?;
            }
        }
        for (i, item) in window.order_by.iter_mut().enumerate() {
            if !matches!(item.expr.kind, ExprKind::ColumnRef { .. }) {
                project_key(&mut item.expr, sources.order.as_ref().map(|s| (s, i)))?;
            }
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
                    let [left, _] = &mut args[..] else {
                        return Err("expected two RANGE operands".into());
                    };
                    // Keep the distance and its bound check together until
                    // demand is known and the group can stage the two endpoints.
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
        operand = match &mut operand.kind {
            ExprKind::Cast { expr, .. } => expr,
            ExprKind::FunctionCall { args, binding, .. }
                if crate::common::expr::range_operand_conversion(binding) && args.len() == 1 =>
            {
                &mut args[0]
            }
            _ => return Err("unexpected RANGE key coercion".into()),
        };
    }
    *operand = key.clone();
    Ok(())
}

fn logical_plan_satisfies_window_ordering(
    input: &LogicalPlanNode,
    required_items: &[SortItem],
) -> bool {
    match &input.kind {
        LogicalPlanKind::Project(project) if project_preserves_column_identity(project) => {
            logical_plan_satisfies_window_ordering(input.unary_input(), required_items)
        }
        LogicalPlanKind::Sort(sort) => logical_sort_satisfies_window_ordering(sort, required_items),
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
) -> bool {
    let required = ordering_spec_from_sort_items(required_items);
    let provided = ordering_spec_from_sort_items(&sort.items);
    !matches!(required, OrderingSpec::Any) && provided.satisfies(&required)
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
) -> (Vec<(WindowExpr, WindowKeySources)>, Vec<ProjectItem>) {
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
    window_exprs: &mut Vec<(WindowExpr, WindowKeySources)>,
    counter: &mut usize,
) -> TypedExpr {
    match &expr.kind {
        ExprKind::WindowCall {
            key_sources,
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

            window_exprs.push((
                WindowExpr {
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
                },
                key_sources.clone(),
            ));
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
