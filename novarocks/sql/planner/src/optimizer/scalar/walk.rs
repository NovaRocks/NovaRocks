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

//! Stack-safe read-only traversal of interned scalar expressions.
//!
//! The arena counterpart of `analysis::walk`: child positions are listed once,
//! and a shared node is visited once for every position that reads it.

use std::convert::Infallible;

use super::{ScalarArena, ScalarId, ScalarNode};
pub(crate) use crate::analysis::walk::Visit;

/// Call `each` on every direct child in source order until it returns `false`.
/// Returns whether every child was accepted.
pub(crate) fn try_for_each_child<E>(
    node: &ScalarNode,
    each: &mut dyn FnMut(ScalarId) -> Result<bool, E>,
) -> Result<bool, E> {
    fn all<E>(
        children: impl IntoIterator<Item = ScalarId>,
        each: &mut dyn FnMut(ScalarId) -> Result<bool, E>,
    ) -> Result<bool, E> {
        for child in children {
            if !each(child)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    match node {
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => all([*left, *right], each),
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child)
        | ScalarNode::LambdaFunction { body: child, .. }
        | ScalarNode::Lambda { body: child, .. } => each(*child),
        ScalarNode::FunctionCall { args, .. } => all(args.iter().copied(), each),
        ScalarNode::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => all(
            filter
                .iter()
                .chain(args)
                .copied()
                .chain(order_by.iter().map(|key| key.expr)),
            each,
        ),
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => all(
            operand
                .iter()
                .copied()
                .chain(when_then.iter().flat_map(|(when, then)| [*when, *then]))
                .chain(else_expr.iter().copied()),
            each,
        ),
        ScalarNode::WindowCall {
            args,
            window_frame,
            function_order_by,
            partition_by,
            order_by,
            ..
        } => all(
            args.iter()
                .chain(partition_by)
                .chain(window_frame.iter().flat_map(|f| f.inputs()))
                .copied()
                .chain(function_order_by.iter().chain(order_by).map(|key| key.expr)),
            each,
        ),
        ScalarNode::ColumnRef(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => Ok(true),
    }
}

/// Visit `root` and its descendants in pre-order. Returns `false` when `visit`
/// stopped the traversal.
#[recursive::recursive]
pub(crate) fn try_walk_scalar<E>(
    arena: &ScalarArena,
    root: ScalarId,
    visit: &mut dyn FnMut(ScalarId, &ScalarNode) -> Result<Visit, E>,
) -> Result<bool, E> {
    let node = arena.node(root);
    match visit(root, node)? {
        Visit::Stop => Ok(false),
        Visit::SkipChildren => Ok(true),
        Visit::Continue => {
            try_for_each_child(node, &mut |child| try_walk_scalar(arena, child, visit))
        }
    }
}

/// [`try_walk_scalar`] for a visitor that cannot fail.
pub(crate) fn walk_scalar(
    arena: &ScalarArena,
    root: ScalarId,
    visit: &mut dyn FnMut(ScalarId, &ScalarNode) -> Visit,
) -> bool {
    let result = try_walk_scalar::<Infallible>(arena, root, &mut |id, node| Ok(visit(id, node)));
    match result {
        Ok(completed) => completed,
        Err(never) => match never {},
    }
}

/// Whether `root` or any descendant satisfies `matches_node`.
pub(crate) fn any_scalar(
    arena: &ScalarArena,
    root: ScalarId,
    matches_node: &dyn Fn(ScalarId, &ScalarNode) -> bool,
) -> bool {
    !walk_scalar(arena, root, &mut |id, node| {
        if matches_node(id, node) {
            Visit::Stop
        } else {
            Visit::Continue
        }
    })
}

#[cfg(test)]
mod tests;
