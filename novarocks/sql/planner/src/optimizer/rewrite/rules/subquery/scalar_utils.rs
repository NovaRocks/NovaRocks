#![allow(dead_code)] // Staged while subquery rules migrate to OptExpr one by one.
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

use std::collections::HashSet;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::common::{BinOp, LiteralValue};
use crate::optimizer::operator::{FilterOp, Operator, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode, SortKey};

pub(crate) use crate::optimizer::rewrite::rules::utils::opt_output_columns;

pub(super) fn column_ref(
    arena: &mut ScalarArena,
    column: &OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.remember_project_output_display(column.column_id, None, column.name.clone());
    arena.intern_observed(
        ScalarNode::ColumnRef(column.column_id),
        column.value_type.clone(),
        control,
    )
}

pub(crate) fn project_item_for_column(
    arena: &mut ScalarArena,
    column: &OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarProjectItem, crate::compiler::SqlCompileError> {
    Ok(ScalarProjectItem {
        expr: column_ref(arena, column, control)?,
        output_name: column.name.clone(),
        output_column_id: column.column_id,
        expr_display: None,
    })
}

pub(super) fn bool_literal(
    arena: &mut ScalarArena,
    value: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.intern_observed(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Bool(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        control,
    )
}

pub(super) fn combine_and(
    arena: &mut ScalarArena,
    exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    crate::optimizer::scalar_expr::combine_conjuncts(arena, exprs, control)
}

pub(super) fn split_and(arena: &ScalarArena, expr: ScalarId) -> Vec<ScalarId> {
    let mut out = Vec::new();
    crate::optimizer::scalar_expr::split_conjuncts(arena, expr, &mut out);
    out
}

pub(super) fn collect_column_ids(arena: &ScalarArena, expr: ScalarId) -> HashSet<ColumnId> {
    crate::optimizer::scalar_expr::collect_column_ids_strict(arena, expr).unwrap_or_default()
}

pub(super) fn scalar_refs_any(
    arena: &ScalarArena,
    expr: ScalarId,
    columns: &HashSet<ColumnId>,
) -> bool {
    !collect_column_ids(arena, expr).is_disjoint(columns)
}

pub(super) fn orient_eq(
    arena: &ScalarArena,
    conjunct: ScalarId,
    corr_ids: &HashSet<ColumnId>,
) -> Option<(ScalarId, ScalarId)> {
    let (BinOp::Eq, [left, right]) =
        crate::common::binary_operator::scalar_comparison(arena, conjunct)?
    else {
        return None;
    };
    let left_outer = scalar_refs_any(arena, left, corr_ids);
    let right_outer = scalar_refs_any(arena, right, corr_ids);
    match (left_outer, right_outer) {
        (true, false) => Some((left, right)),
        (false, true) => Some((right, left)),
        _ => None,
    }
}

#[recursive::recursive]
pub(super) fn is_column_ref(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        ScalarNode::Nested(inner) => is_column_ref(arena, *inner),
        _ => None,
    }
}

macro_rules! candidate_or_none {
    ($candidate:expr) => {
        match $candidate {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

#[recursive::recursive]
pub(super) fn replace_column_ref(
    arena: &mut ScalarArena,
    expr: ScalarId,
    target: ColumnId,
    replacement: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    if matches!(arena.node(expr), ScalarNode::ColumnRef(column_id) if *column_id == target) {
        return Ok(replacement);
    }
    rewrite_scalar_children(
        arena,
        expr,
        &mut |arena, child| replace_column_ref(arena, child, target, replacement, control),
        control,
    )
}
#[recursive::recursive]
pub(super) fn remap_column_refs<F>(
    arena: &mut ScalarArena,
    expr: ScalarId,
    remap: &mut F,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>
where
    F: FnMut(
        &mut ScalarArena,
        ColumnId,
    ) -> Result<Option<Option<ScalarId>>, crate::compiler::SqlCompileError>,
{
    if let ScalarNode::ColumnRef(column_id) = arena.node(expr) {
        let Some(mapped) = remap(arena, *column_id)? else {
            return Ok(None);
        };
        if let Some(mapped) = mapped {
            return Ok(Some(mapped));
        }
    }
    rewrite_scalar_children_result(
        arena,
        expr,
        &mut |arena, child| remap_column_refs(arena, child, remap, control),
        control,
    )
}
pub(crate) fn rewrite_scalar_children<F>(
    arena: &mut ScalarArena,
    expr: ScalarId,
    rewrite: &mut F,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError>
where
    F: FnMut(&mut ScalarArena, ScalarId) -> Result<ScalarId, crate::compiler::SqlCompileError>,
{
    Ok(rewrite_scalar_children_result(
        arena,
        expr,
        &mut |arena, child| Ok(Some(rewrite(arena, child)?)),
        control,
    )?
    .unwrap_or(expr))
}
fn rewrite_scalar_children_result<F>(
    arena: &mut ScalarArena,
    expr: ScalarId,
    rewrite: &mut F,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>
where
    F: FnMut(
        &mut ScalarArena,
        ScalarId,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>,
{
    let node = arena.node(expr).clone();
    let value_type = arena.value_type(expr).clone();
    let rebuilt = match node {
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => ScalarNode::Let {
            binding,
            initializer: candidate_or_none!(rewrite(arena, initializer)?),
            body: candidate_or_none!(rewrite(arena, body)?),
        },
        ScalarNode::BooleanConnective { op, left, right } => ScalarNode::BooleanConnective {
            op,
            left: candidate_or_none!(rewrite(arena, left)?),
            right: candidate_or_none!(rewrite(arena, right)?),
        },
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => ScalarNode::FunctionCall {
            name,
            args: candidate_or_none!(rewrite_vec(arena, args, rewrite, control)?),
            distinct,
            binding,
            volatility,
        },
        ScalarNode::LambdaFunction { params, body } => ScalarNode::LambdaFunction {
            params,
            body: candidate_or_none!(rewrite(arena, body)?),
        },
        ScalarNode::AggregateCall {
            occurrence,
            filter,
            name,
            args,
            distinct,
            order_by,
            resolved,
        } => ScalarNode::AggregateCall {
            occurrence,
            filter: match filter {
                Some(id) => Some(candidate_or_none!(rewrite(arena, id)?)),
                None => None,
            },
            name,
            args: candidate_or_none!(rewrite_vec(arena, args, rewrite, control)?),
            distinct,
            order_by: candidate_or_none!(rewrite_sort_keys(arena, order_by, rewrite, control)?),
            resolved,
        },
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => ScalarNode::Cast {
            cast_mode,
            child: candidate_or_none!(rewrite(arena, child)?),
            target,
            decimal_overflow_policy,
        },
        ScalarNode::IsNull { child, negated } => ScalarNode::IsNull {
            child: candidate_or_none!(rewrite(arena, child)?),
            negated,
        },
        ScalarNode::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => ScalarNode::Case {
            ieee_float_equality,
            operand: match operand {
                Some(item) => Some(candidate_or_none!(rewrite(arena, item)?)),
                None => None,
            },
            when_then: {
                let mut pairs = Vec::with_capacity(when_then.len());
                for (when, then) in when_then {
                    let when = candidate_or_none!(rewrite(arena, when)?);
                    let then = candidate_or_none!(rewrite(arena, then)?);
                    pairs.push((when, then));
                }
                pairs
            },
            else_expr: match else_expr {
                Some(item) => Some(candidate_or_none!(rewrite(arena, item)?)),
                None => None,
            },
        },
        ScalarNode::Nested(child) => ScalarNode::Nested(candidate_or_none!(rewrite(arena, child)?)),
        ScalarNode::WindowCall {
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
        } => ScalarNode::WindowCall {
            name,
            args: candidate_or_none!(rewrite_vec(arena, args, rewrite, control)?),
            distinct,
            binding,
            function_order_by: candidate_or_none!(rewrite_sort_keys(
                arena,
                function_order_by,
                rewrite,
                control
            )?),
            aggregate_binding,
            partition_by: candidate_or_none!(rewrite_vec(arena, partition_by, rewrite, control)?),
            order_by: candidate_or_none!(rewrite_sort_keys(arena, order_by, rewrite, control)?),
            window_frame: {
                let mut frame = window_frame;
                for root in frame.iter_mut().flat_map(|f| f.inputs_mut()) {
                    *root = candidate_or_none!(rewrite(arena, *root)?);
                }
                frame
            },
            ignore_nulls,
        },
        ScalarNode::Lambda { params, body } => ScalarNode::Lambda {
            params,
            body: candidate_or_none!(rewrite(arena, body)?),
        },
        ScalarNode::ColumnRef(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {
            return Ok(Some(expr));
        }
    };
    Ok(Some(arena.intern_observed(rebuilt, value_type, control)?))
}

fn rewrite_vec<F>(
    arena: &mut ScalarArena,
    exprs: Vec<ScalarId>,
    rewrite: &mut F,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<ScalarId>>, crate::compiler::SqlCompileError>
where
    F: FnMut(
        &mut ScalarArena,
        ScalarId,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>,
{
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        work.step()?;
        let Some(expr) = rewrite(arena, expr)? else {
            work.finish()?;
            return Ok(None);
        };
        out.push(expr);
    }
    work.finish()?;
    Ok(Some(out))
}

fn rewrite_sort_keys<F>(
    arena: &mut ScalarArena,
    keys: Vec<SortKey>,
    rewrite: &mut F,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<SortKey>>, crate::compiler::SqlCompileError>
where
    F: FnMut(
        &mut ScalarArena,
        ScalarId,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>,
{
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        work.step()?;
        let Some(expr) = rewrite(arena, key.expr)? else {
            work.finish()?;
            return Ok(None);
        };
        out.push(SortKey {
            expr,
            asc: key.asc,
            nulls_first: key.nulls_first,
            display: key.display,
        });
    }
    work.finish()?;
    Ok(Some(out))
}

#[cfg(test)]
pub(crate) fn assert_scalar_subquery(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arena: &mut ScalarArena,
    condition: ScalarId,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    let args = vec![condition];
    let arguments = args
        .iter()
        .map(|id| crate::optimizer::scalar::function_argument(arena, *id, control))
        .collect::<Result<Vec<_>, _>>()?;
    let selected = crate::functions::bind_assertion(
        function_catalog,
        crate::functions::ASSERT_SCALAR_SUBQUERY_ID,
        &arguments,
        control,
    )?;
    let binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        selected,
        policy,
    );
    arena.intern_observed(
        ScalarNode::FunctionCall {
            volatility: crate::functions::FunctionVolatility::Immutable,
            name: "assert_scalar_subquery".to_string(),
            args,
            distinct: false,
            binding,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        control,
    )
}

pub(super) fn sort_key(expr: ScalarId) -> SortKey {
    SortKey {
        expr,
        asc: true,
        nulls_first: true,
        display: None,
    }
}

pub(super) fn left_project_items(
    left: &OptExpr,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarProjectItem>, crate::compiler::SqlCompileError> {
    let columns =
        opt_output_columns(left, arena).map_err(crate::compiler::SqlCompileError::Compilation)?;
    columns
        .iter()
        .map(|column| project_item_for_column(arena, column, control))
        .collect()
}

pub(super) fn simple_project(child: OptExpr, items: Vec<ScalarProjectItem>) -> OptExpr {
    OptExpr::new(
        Operator::LogicalProject(crate::optimizer::operator::ProjectOp {
            items,
            output_qualifier: None,
        }),
        vec![child],
    )
}

pub(super) fn filter(child: OptExpr, predicate: ScalarId) -> OptExpr {
    OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![child])
}

#[cfg(test)]
mod tests;
