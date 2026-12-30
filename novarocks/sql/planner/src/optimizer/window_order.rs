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

//! Give each window the longest compatible order requested above it in the same
//! SELECT, so that one sort serves the whole run of windows.
//!
//! This runs once, after every rewrite and before the search. The search and
//! the local planner read the same answer. The order of the calls does not
//! change, and each window still finds peers and frames with its own keys.

use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, PureCompileControl,
};

use super::derive::window::effective_keys;
use super::operator::{Operator, ProjectOp, WindowOp};
use super::opt_expr::OptExpr;
use super::property::SortKey;
use super::rewrite::rules::utils::opt_output_columns;
use super::scalar::{ScalarArena, ScalarId};
use super::scalar_expr::column_id;
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;

pub(super) fn assign(
    plan: &mut OptExpr,
    arena: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    visit(plan, arena, &mut Vec::new(), &mut work)?;
    work.finish()?;
    Ok(())
}

#[derive(Clone, PartialEq)]
struct Column {
    id: ColumnId,
    ty: FunctionValueType,
}

#[derive(Clone, PartialEq)]
struct Key {
    column: Column,
    asc: bool,
    nulls_first: bool,
}

/// The keys of one window, named as its current input names them.
struct Request {
    layer: ColumnId,
    partition: Vec<Column>,
    order: Vec<Key>,
}

/// Requests above the current node, nearest last. `None` stops sharing without
/// hiding the nearer requests below it.
type Above = Vec<Option<Request>>;

impl Request {
    fn new(window: &WindowOp, ranked: bool, arena: &ScalarArena) -> Option<Self> {
        let layer = window.planning.layer?;
        if ranked || window.unordered_row_number(arena) {
            return None;
        }
        let call = window.window_exprs.first()?;
        let column = |expr: ScalarId| {
            Some(Column {
                id: column_id(arena, expr)?,
                ty: arena.value_type(expr).clone(),
            })
        };
        Some(Self {
            layer,
            partition: call
                .partition_by
                .iter()
                .map(|&expr| column(expr))
                .collect::<Option<_>>()?,
            order: call
                .order_by
                .iter()
                .map(|key| {
                    Some(Key {
                        column: column(key.expr)?,
                        asc: key.asc,
                        nulls_first: key.nulls_first,
                    })
                })
                .collect::<Option<_>>()?,
        })
    }

    /// A value computed by the projection cannot be pulled below it.
    fn through_project(&self, project: &ProjectOp, arena: &ScalarArena) -> Option<Self> {
        let direct = |column: &Column| {
            let item = project
                .items
                .iter()
                .find(|item| item.output_column_id == column.id)?;
            let id = column_id(arena, item.expr)?;
            (arena.value_type(item.expr) == &column.ty).then(|| Column {
                id,
                ty: column.ty.clone(),
            })
        };
        Some(Self {
            layer: self.layer,
            partition: self.partition.iter().map(direct).collect::<Option<_>>()?,
            order: self
                .order
                .iter()
                .map(|key| {
                    Some(Key {
                        column: direct(&key.column)?,
                        ..key.clone()
                    })
                })
                .collect::<Option<_>>()?,
        })
    }

    /// The keys that `above` adds after this request's own order.
    fn shared_suffix<'a>(
        &self,
        above: &'a Above,
        available: impl Fn(&Column) -> bool,
    ) -> &'a [Key] {
        let mut extra: &[Key] = &[];
        for next in above.iter().rev() {
            let Some(next) = next else { break };
            if next.layer != self.layer
                || next.partition != self.partition
                || next.order.len() < self.order.len() + extra.len()
                || !next
                    .order
                    .iter()
                    .zip(self.order.iter().chain(extra))
                    .all(|(longer, shorter)| longer == shorter)
            {
                break;
            }
            let suffix = &next.order[self.order.len()..];
            if !suffix.iter().all(|key| available(&key.column)) {
                break;
            }
            extra = suffix;
        }
        extra
    }
}

#[recursive::recursive]
fn visit(
    node: &mut OptExpr,
    arena: &ScalarArena,
    above: &mut Above,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    work.step()?;
    match &mut node.op {
        Operator::LogicalWindow(window) => {
            let [child] = node.children.as_mut_slice() else {
                return Err("Window requires one input".into());
            };
            let owned = matches!(&child.op, Operator::LogicalSort(sort)
                if !sort.analytic_partition_exprs.is_empty());
            let ranked = matches!(&child.op, Operator::LogicalSort(sort)
                if !sort.analytic_partition_exprs.is_empty()
                    && (sort.partition_limit.is_some() || sort.topn_type.is_some()));
            let request = Request::new(window, ranked, arena);
            window.planning.shared_order.clear();
            if let Some(request) = &request
                && matches!(above.last(), Some(Some(_)))
            {
                let input = opt_output_columns(child, arena)?;
                window.planning.shared_order = request
                    .shared_suffix(above, |column| {
                        input.iter().any(|output| {
                            output.column_id == column.id && output.value_type == column.ty
                        })
                    })
                    .iter()
                    .map(|key| SortKey {
                        column: key.column.id,
                        asc: key.asc,
                        nulls_first: key.nulls_first,
                    })
                    .collect();
            }
            // Without an effective partition key the whole order is one global
            // requirement. The search satisfies it, so the precursor would only
            // force the original rows onto one instance first.
            let partitioned = window
                .window_exprs
                .first()
                .is_some_and(|call| !effective_keys(arena, &call.partition_by).is_empty());
            if owned && !ranked && !partitioned {
                let input = child.children.remove(0);
                *child = input;
                window.owns_sort = false;
            }
            above.push(request);
            visit(child, arena, above, work)?;
            above.pop();
            Ok(())
        }
        Operator::LogicalProject(project) => {
            let mut below = above
                .iter()
                .map(|request| request.as_ref()?.through_project(project, arena))
                .collect();
            for child in &mut node.children {
                visit(child, arena, &mut below, work)?;
            }
            Ok(())
        }
        Operator::LogicalFilter(_)
        | Operator::LogicalTableFunction(_)
        | Operator::LogicalPersistentGroupingHash(_) => {
            for child in &mut node.children {
                visit(child, arena, above, work)?;
            }
            Ok(())
        }
        // The precursor of a partitioned window belongs to that window.
        Operator::LogicalSort(sort) if !sort.analytic_partition_exprs.is_empty() => {
            for child in &mut node.children {
                visit(child, arena, above, work)?;
            }
            Ok(())
        }
        Operator::LogicalCTEAnchor(_) => {
            let [producer, body] = node.children.as_mut_slice() else {
                return Err("CTEAnchor requires a producer and a body".into());
            };
            visit(producer, arena, &mut Vec::new(), work)?;
            visit(body, arena, above, work)
        }
        _ => {
            for child in &mut node.children {
                visit(child, arena, &mut Vec::new(), work)?;
            }
            Ok(())
        }
    }
}

