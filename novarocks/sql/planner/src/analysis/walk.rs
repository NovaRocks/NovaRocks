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

//! Stack-safe read-only traversal of analyzed expressions.
//!
//! Every child position is listed once here. A caller that changes scope on
//! the way down, or that reads only some children, returns
//! [`Visit::SkipChildren`] and walks the positions it needs itself.

use std::convert::Infallible;

use novarocks_scalar_types::CompileCheckpoints;

use super::{ExprKind, TypedExpr, window_group_inputs};
use crate::compiler::SqlCompileError;

/// What a read-only traversal does after one expression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Visit {
    Continue,
    SkipChildren,
    /// The answer is known. No further expression is visited.
    Stop,
}

/// Call `each` on every direct child in source order until it returns `false`.
/// Returns whether every child was accepted.
pub(crate) fn try_for_each_child<'a, E>(
    expr: &'a TypedExpr,
    each: &mut dyn FnMut(&'a TypedExpr) -> Result<bool, E>,
) -> Result<bool, E> {
    fn all<'a, E>(
        children: impl IntoIterator<Item = &'a TypedExpr>,
        each: &mut dyn FnMut(&'a TypedExpr) -> Result<bool, E>,
    ) -> Result<bool, E> {
        for child in children {
            if !each(child)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    match &expr.kind {
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => all([left.as_ref(), right.as_ref()], each),
        ExprKind::Cast { expr, .. }
        | ExprKind::IsNull { expr, .. }
        | ExprKind::Nested(expr)
        | ExprKind::LambdaFunction { body: expr, .. }
        | ExprKind::Lambda { body: expr, .. } => each(expr),
        ExprKind::FunctionCall { args, .. } => all(args, each),
        ExprKind::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => all(
            filter
                .as_deref()
                .into_iter()
                .chain(args)
                .chain(order_by.iter().map(|item| &item.expr)),
            each,
        ),
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => all(
            operand
                .as_deref()
                .into_iter()
                .chain(when_then.iter().flat_map(|(when, then)| [when, then]))
                .chain(else_expr.as_deref()),
            each,
        ),
        ExprKind::WindowCall {
            args,
            function_order_by,
            partition_by,
            order_by,
            ..
        } => all(
            window_group_inputs(args, function_order_by, partition_by, order_by),
            each,
        ),
        ExprKind::ColumnRef { .. }
        | ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_)
        | ExprKind::SubqueryPlaceholder { .. } => Ok(true),
    }
}

/// Visit `expr` and its descendants in pre-order. Returns `false` when `visit`
/// stopped the traversal.
#[recursive::recursive]
pub(crate) fn try_walk_expression<'a, E>(
    expr: &'a TypedExpr,
    visit: &mut dyn FnMut(&'a TypedExpr) -> Result<Visit, E>,
) -> Result<bool, E> {
    match visit(expr)? {
        Visit::Stop => Ok(false),
        Visit::SkipChildren => Ok(true),
        Visit::Continue => try_for_each_child(expr, &mut |child| try_walk_expression(child, visit)),
    }
}

/// [`try_walk_expression`] for callers that hold no compile control.
pub(crate) fn walk_expression<'a>(
    expr: &'a TypedExpr,
    visit: &mut dyn FnMut(&'a TypedExpr) -> Visit,
) -> bool {
    let result = try_walk_expression::<Infallible>(expr, &mut |expr| Ok(visit(expr)));
    match result {
        Ok(completed) => completed,
        Err(never) => match never {},
    }
}

/// [`try_walk_expression`] that also observes cancellation at every node.
pub(crate) fn walk_expression_observed<'a>(
    expr: &'a TypedExpr,
    work: &mut CompileCheckpoints<'_>,
    visit: &mut dyn FnMut(&'a TypedExpr) -> Result<Visit, SqlCompileError>,
) -> Result<bool, SqlCompileError> {
    try_walk_expression(expr, &mut |expr| {
        work.step()?;
        visit(expr)
    })
}

/// Whether `expr` or any descendant satisfies `matches_expr`.
pub(crate) fn any_expression(expr: &TypedExpr, matches_expr: &dyn Fn(&TypedExpr) -> bool) -> bool {
    !walk_expression(expr, &mut |expr| {
        if matches_expr(expr) {
            Visit::Stop
        } else {
            Visit::Continue
        }
    })
}

#[cfg(test)]
mod tests;
