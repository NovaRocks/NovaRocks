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

use crate::column_id::ColumnId;
use crate::optimizer::operator::ScalarProjectItem;
use crate::optimizer::property::{ColumnIdSet, EquivalenceClasses, SortKey};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode, SortKey as ScalarSortKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TopNWindow {
    pub(crate) limit: i64,
    pub(crate) offset: i64,
}

impl TopNWindow {
    pub(crate) fn from_limit_offset(limit: Option<i64>, offset: Option<i64>) -> Option<Self> {
        let limit = limit?;
        if limit < 0 {
            return None;
        }
        let offset = offset.unwrap_or(0);
        if offset < 0 {
            return None;
        }
        Some(Self { limit, offset })
    }

    pub(crate) fn end_exclusive(self) -> Option<i64> {
        self.offset.checked_add(self.limit)
    }

    pub(crate) fn covers(self, needed: Self) -> bool {
        let Some(self_end) = self.end_exclusive() else {
            return false;
        };
        let Some(needed_end) = needed.end_exclusive() else {
            return false;
        };
        self.offset <= needed.offset && self_end >= needed_end
    }
}

pub(crate) fn scalar_expr_to_column_id(
    arena: &ScalarArena,
    expr: crate::optimizer::scalar::ScalarId,
) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        _ => None,
    }
}

pub(crate) fn collect_column_ids(arena: &ScalarArena, expr: ScalarId) -> ColumnIdSet {
    let mut columns = Vec::new();
    collect_column_ids_inner(arena, expr, &mut columns);
    ColumnIdSet::from_columns(columns)
}

fn collect_column_ids_inner(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ColumnId>) {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => out.push(*column_id),
        ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {}
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => {
            collect_column_ids_inner(arena, *left, out);
            collect_column_ids_inner(arena, *right, out);
        }
        ScalarNode::LambdaFunction { body: child, .. }
        | ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child)
        | ScalarNode::Lambda { body: child, .. } => {
            collect_column_ids_inner(arena, *child, out);
        }
        ScalarNode::FunctionCall { args, .. } | ScalarNode::AggregateCall { args, .. } => {
            for arg in args {
                collect_column_ids_inner(arena, *arg, out);
            }
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_column_ids_inner(arena, *arg, out);
            }
            for partition_expr in partition_by {
                collect_column_ids_inner(arena, *partition_expr, out);
            }
            for key in order_by {
                collect_column_ids_inner(arena, key.expr, out);
            }
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_column_ids_inner(arena, *operand, out);
            }
            for (when, then_expr) in when_then {
                collect_column_ids_inner(arena, *when, out);
                collect_column_ids_inner(arena, *then_expr, out);
            }
            if let Some(else_expr) = else_expr {
                collect_column_ids_inner(arena, *else_expr, out);
            }
        }
    }
}

pub(crate) fn sort_keys_to_keys(
    arena: &ScalarArena,
    items: &[ScalarSortKey],
) -> Option<Vec<SortKey>> {
    items
        .iter()
        .map(|item| {
            scalar_expr_to_column_id(arena, item.expr).map(|column| SortKey {
                column,
                asc: item.asc,
                nulls_first: item.nulls_first,
            })
        })
        .collect()
}

pub(crate) fn sort_keys_equivalent(
    left: &[SortKey],
    right: &[SortKey],
    equivalences: Option<&EquivalenceClasses>,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter().zip(right).all(|(l, r)| {
        l.asc == r.asc
            && l.nulls_first == r.nulls_first
            && columns_equivalent(l.column, r.column, equivalences)
    })
}

pub(crate) fn ordering_covers(
    provided: &[SortKey],
    required: &[SortKey],
    equivalences: Option<&EquivalenceClasses>,
) -> bool {
    provided.len() >= required.len()
        && provided
            .iter()
            .take(required.len())
            .zip(required)
            .all(|(p, r)| {
                p.asc == r.asc
                    && p.nulls_first == r.nulls_first
                    && columns_equivalent(p.column, r.column, equivalences)
            })
}

pub(crate) fn columns_equivalent(
    left: ColumnId,
    right: ColumnId,
    equivalences: Option<&EquivalenceClasses>,
) -> bool {
    if left == right {
        return true;
    }
    equivalences
        .and_then(|classes| classes.class_containing(left))
        .map(|class| class.contains(right))
        .unwrap_or(false)
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn passthrough_project_column_remap(
    arena: &ScalarArena,
    items: &[ScalarProjectItem],
) -> Vec<(ColumnId, ColumnId)> {
    items
        .iter()
        .filter_map(|item| {
            let column_id = scalar_expr_to_column_id(arena, item.expr)?;
            if item.output_column_id == ColumnId::UNSET {
                return None;
            }
            Some((item.output_column_id, column_id))
        })
        .collect()
}

pub(crate) fn remap_sort_keys_through_project(
    arena: &ScalarArena,
    items: &[ScalarSortKey],
    project_items: &[ScalarProjectItem],
    source_columns: &ColumnIdSet,
) -> Option<Vec<ScalarSortKey>> {
    items
        .iter()
        .map(|item| {
            let output_col = scalar_expr_to_column_id(arena, item.expr)?;
            let project_item = project_items
                .iter()
                .find(|project_item| project_item.output_column_id == output_col)?;
            let source_col = scalar_expr_to_column_id(arena, project_item.expr)?;
            if source_col == ColumnId::UNSET || project_item.output_column_id == ColumnId::UNSET {
                return None;
            }
            if !source_columns.contains(source_col) {
                // A Project output id can represent a slot materialized only at
                // the Project boundary, such as a FULL OUTER USING merged
                // column. Pushdown is valid only when the child exposes the
                // remapped source slot directly.
                return None;
            }
            Some(ScalarSortKey {
                expr: project_item.expr,
                asc: item.asc,
                nulls_first: item.nulls_first,
                display: project_item.expr_display.clone(),
            })
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanTopNCapability {
    NoOrdering,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    OrderedTopK,
}

pub(crate) fn default_scan_topn_capability() -> ScanTopNCapability {
    ScanTopNCapability::NoOrdering
}

#[cfg(test)]
mod tests;
