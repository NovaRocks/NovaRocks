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
//!
//! Design: ADR-0390 (docs/adr/ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)

use std::convert::Infallible;

use novarocks_scalar_types::CompileCheckpoints;

use super::{
    ExprKind, QueryBody, QuerySortKey, Relation, ResolvedQuery, TypedExpr, window_group_inputs,
};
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
            window_frame,
            ..
        } => all(
            window_group_inputs(
                args,
                function_order_by,
                partition_by,
                order_by,
                window_frame.as_deref(),
            ),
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

/// [`try_for_each_child`] for in-place rewrites. Every child is visited.
pub(crate) fn for_each_child_mut(expr: &mut TypedExpr, each: &mut dyn FnMut(&mut TypedExpr)) {
    match &mut expr.kind {
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => {
            each(left);
            each(right);
        }
        ExprKind::Cast { expr, .. }
        | ExprKind::IsNull { expr, .. }
        | ExprKind::Nested(expr)
        | ExprKind::LambdaFunction { body: expr, .. }
        | ExprKind::Lambda { body: expr, .. } => each(expr),
        ExprKind::FunctionCall { args, .. } => args.iter_mut().for_each(each),
        ExprKind::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(filter) = filter {
                each(filter);
            }
            args.iter_mut().for_each(&mut *each);
            order_by.iter_mut().for_each(|item| each(&mut item.expr));
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                each(operand);
            }
            for (when, then) in when_then {
                each(when);
                each(then);
            }
            if let Some(value) = else_expr {
                each(value);
            }
        }
        ExprKind::WindowCall {
            args,
            function_order_by,
            partition_by,
            order_by,
            window_frame,
            ..
        } => {
            for input in window_frame.iter_mut().flat_map(|f| f.inputs_mut()) {
                each(input);
            }
            args.iter_mut().for_each(&mut *each);
            partition_by.iter_mut().for_each(&mut *each);
            for item in function_order_by.iter_mut().chain(order_by.iter_mut()) {
                each(&mut item.expr);
            }
        }
        ExprKind::ColumnRef { .. }
        | ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_)
        | ExprKind::SubqueryPlaceholder { .. } => {}
    }
}

/// Rewrite `expr` in pre-order. `visit` returns whether to descend into the
/// expression it leaves behind.
#[recursive::recursive]
pub(crate) fn rewrite_expression(
    expr: &mut TypedExpr,
    visit: &mut dyn FnMut(&mut TypedExpr) -> bool,
) {
    if visit(expr) {
        for_each_child_mut(expr, &mut |child| rewrite_expression(child, visit));
    }
}

/// Call `each` on every root expression of `query` and of the queries nested
/// in it until it returns `false`. A referenced CTE is not part of the query.
#[recursive::recursive]
pub(crate) fn try_for_each_query_expression<E>(
    query: &ResolvedQuery,
    each: &mut dyn FnMut(&TypedExpr) -> Result<bool, E>,
) -> Result<bool, E> {
    for item in &query.order_by {
        if let QuerySortKey::Computed(expr) = &item.key
            && !each(expr)?
        {
            return Ok(false);
        }
    }
    let select = match &query.body {
        QueryBody::Select(select) => select,
        QueryBody::SetOperation(set) => {
            return Ok(try_for_each_query_expression(&set.left, each)?
                && try_for_each_query_expression(&set.right, each)?);
        }
        QueryBody::Values(values) => {
            for expr in values.rows.iter().flatten() {
                if !each(expr)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
    };
    for expr in select
        .projection
        .iter()
        .map(|item| &item.expr)
        .chain(&select.filter)
        .chain(&select.group_by)
        .chain(&select.having)
        .chain(
            select
                .subqueries
                .iter()
                .filter_map(super::BoundSubquery::probe),
        )
    {
        if !each(expr)? {
            return Ok(false);
        }
    }
    for spec in &select.subqueries {
        let query = &spec.inner;
        if !try_for_each_query_expression(query, each)? {
            return Ok(false);
        }
    }
    match &select.from {
        Some(relation) => try_for_each_relation_expression(relation, each),
        None => Ok(true),
    }
}

#[recursive::recursive]
pub(crate) fn try_for_each_relation_expression<E>(
    relation: &Relation,
    each: &mut dyn FnMut(&TypedExpr) -> Result<bool, E>,
) -> Result<bool, E> {
    match relation {
        Relation::Subquery { query, .. } => try_for_each_query_expression(query, each),
        Relation::Sampled(sampled) => {
            Ok(try_for_each_relation_expression(&sampled.input, each)? && each(&sampled.filter)?)
        }
        Relation::RowPattern(pattern) => {
            let spec = &pattern.spec;
            let keys = spec.order_by.iter().map(|key| &key.expr);
            let conditions = spec.definitions.iter().map(|(_, condition)| condition);
            let calls = spec.aggregates.iter();
            let arguments = calls.flat_map(|(call, _)| call.source.arguments());
            let own = spec.partition_by.iter().chain(keys);
            for expr in own.chain(conditions).chain(arguments) {
                if !each(expr)? {
                    return Ok(false);
                }
            }
            try_for_each_relation_expression(&pattern.input, each)
        }
        Relation::Join(join) => {
            for subquery in &join.subqueries {
                if let Some(probe) = subquery.probe()
                    && !each(probe)?
                {
                    return Ok(false);
                }
                if !try_for_each_query_expression(&subquery.inner, each)? {
                    return Ok(false);
                }
            }
            if let Some(condition) = &join.condition
                && !each(condition)?
            {
                return Ok(false);
            }
            if let Some(nearest) = &join.nearest
                && !each(&nearest.key)?
            {
                return Ok(false);
            }
            for column in join.using.iter().filter(|column| column.is_computed()) {
                if !each(&column.value)? {
                    return Ok(false);
                }
            }
            Ok(try_for_each_relation_expression(&join.left, each)?
                && try_for_each_relation_expression(&join.right, each)?)
        }
        Relation::Unnest(unnest) => {
            for query in &unnest.input_subqueries {
                if let Some(probe) = query.probe()
                    && !each(probe)?
                {
                    return Ok(false);
                }
                if !try_for_each_query_expression(&query.inner, each)? {
                    return Ok(false);
                }
            }
            let computed = unnest.computed_items().map(|item| &item.expr);
            for expr in unnest.args.iter().chain(computed) {
                if !each(expr)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Relation::SystemTable { .. }
        | Relation::Scan(_)
        | Relation::IcebergMetadataScan(_)
        | Relation::IcebergDeltaScan(_)
        | Relation::GenerateSeries(_)
        | Relation::CTEConsume { .. } => Ok(true),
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
