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

//! Helpers for `ApplyToWindow` (StarRocks WinMagic): physical table identity,
//! ColumnId -> (table, column) resolution, and structural expression equality
//! that ignores which scan instance a column came from.

use std::collections::HashMap;

use crate::binding::SqlTableBindingId;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::planner::table::{ScanSource, SqlScanKind};
use novarocks_scalar_types::OperatorFunction;

/// Identity of the rows a scan reads. Two scans of the same table version
/// (e.g. a self-join's two legs, or an outer table re-scanned in a subquery)
/// share one `TableIdentity`, even though their output ColumnIds differ.
/// The statement keeps one binding per version, so it tells versions apart.
#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) enum TableIdentity {
    Connector {
        database: String,
        table: String,
    },
    Iceberg {
        catalog: String,
        namespace: String,
        table: String,
        binding: SqlTableBindingId,
        table_uuid: Option<String>,
    },
    /// Each sampled read keeps its own rows. Its first column names it.
    Sampled(Option<ColumnId>),
}

impl TableIdentity {
    #[allow(dead_code)]
    pub(super) fn from_scan(scan: &ScanOp) -> Self {
        match &scan.table.source {
            ScanSource::Sql(source) if !source.system_samples().is_empty() => {
                TableIdentity::Sampled(scan.columns.first().map(|column| column.column_id))
            }
            ScanSource::Sql(source) => match &source.kind {
                SqlScanKind::MvTargetState { .. } => TableIdentity::Iceberg {
                    catalog: format!("__mv__{}", source.table.catalog),
                    namespace: source.table.namespace.clone(),
                    table: source.table.table.clone(),
                    binding: source.binding,
                    table_uuid: None,
                },
                SqlScanKind::MvContentTarget {
                    target_table_uuid, ..
                } => TableIdentity::Iceberg {
                    catalog: format!("__mv_content__{}", source.table.catalog),
                    namespace: source.table.namespace.clone(),
                    table: source.table.table.clone(),
                    binding: source.binding,
                    table_uuid: Some(target_table_uuid.clone()),
                },
                _ => TableIdentity::Iceberg {
                    catalog: source.table.catalog.clone(),
                    namespace: source.table.namespace.clone(),
                    table: source.table.table.clone(),
                    binding: source.binding,
                    table_uuid: None,
                },
            },
        }
    }
}

/// Collect the physical table identities of every `Scan` in `plan`, in
/// left-to-right order, WITH duplicates preserved (so callers can detect a
/// self-join / duplicate-table by comparing `Vec::len()` against the set size).
#[allow(dead_code)]
pub(super) fn collect_table_ids(plan: &OptExpr) -> Vec<TableIdentity> {
    let mut out = Vec::new();
    collect_table_ids_inner(plan, &mut out);
    out
}

fn collect_table_ids_inner(plan: &OptExpr, out: &mut Vec<TableIdentity>) {
    if let Operator::LogicalScan(s) = &plan.op {
        out.push(TableIdentity::from_scan(s));
        return;
    }

    if matches!(
        plan.op,
        Operator::LogicalJoin(_)
            | Operator::LogicalFilter(_)
            | Operator::LogicalProject(_)
            | Operator::LogicalAggregate(_)
            | Operator::LogicalSort(_)
            | Operator::LogicalWindow(_)
            | Operator::LogicalAssertOneRow(_)
            | Operator::LogicalApply(_)
    ) {
        for child in &plan.children {
            collect_table_ids_inner(child, out);
        }
    } else {
        // Nodes not reachable through a WinMagic-eligible plan (Limit, Union,
        // CTEAnchor/Produce/Consume, Values, Repeat, IMV markers, ...)
        // contribute no Scan children. The operator whitelist (a later task)
        // rejects any plan containing them before these helpers are called.
    }
}

/// Build `ColumnId -> (TableIdentity, physical_column_name)` by walking every
/// `Scan` in `plan` and recording its output columns. A column produced by a
/// Project/Aggregate/Window (not a base scan column) is intentionally absent;
/// the predicate-identity check only compares base-table column references.
#[allow(dead_code)]
pub(super) fn collect_scan_column_map(
    plan: &OptExpr,
) -> HashMap<ColumnId, (TableIdentity, String)> {
    let mut map = HashMap::new();
    collect_scan_column_map_inner(plan, &mut map);
    map
}

fn collect_scan_column_map_inner(
    plan: &OptExpr,
    map: &mut HashMap<ColumnId, (TableIdentity, String)>,
) {
    if let Operator::LogicalScan(s) = &plan.op {
        let id = TableIdentity::from_scan(s);
        for c in &s.columns {
            map.insert(c.column_id, (id.clone(), c.name.clone()));
        }
        return;
    }

    if matches!(
        plan.op,
        Operator::LogicalJoin(_)
            | Operator::LogicalFilter(_)
            | Operator::LogicalProject(_)
            | Operator::LogicalAggregate(_)
            | Operator::LogicalSort(_)
            | Operator::LogicalWindow(_)
            | Operator::LogicalAssertOneRow(_)
            | Operator::LogicalApply(_)
    ) {
        for child in &plan.children {
            collect_scan_column_map_inner(child, map);
        }
    } else {
        // Nodes not reachable through a WinMagic-eligible plan (Limit, Union,
        // CTEAnchor/Produce/Consume, Values, Repeat, IMV markers, ...)
        // contribute no Scan children. The operator whitelist (a later task)
        // rejects any plan containing them before these helpers are called.
    }
}

/// Structural equality of two expressions where a `ColumnRef` is compared by its
/// resolved physical `(TableIdentity, column_name)` rather than by `ColumnId`.
/// A ColumnRef whose id is absent from `map` only matches another ColumnRef with
/// the *same* `ColumnId`. Mirrors StarRocks `PredicateComparator.isIdentical`.
#[allow(dead_code)]
#[recursive::recursive]
pub(super) fn expr_phys_eq(
    arena: &ScalarArena,
    a: ScalarId,
    b: ScalarId,
    map: &HashMap<ColumnId, (TableIdentity, String)>,
) -> bool {
    match (arena.node(a), arena.node(b)) {
        (ScalarNode::ColumnRef(ia), ScalarNode::ColumnRef(ib)) => {
            match (map.get(ia), map.get(ib)) {
                (Some(pa), Some(pb)) => pa == pb,
                _ => ia == ib,
            }
        }
        (
            ScalarNode::BooleanConnective {
                left: la,
                op: oa,
                right: ra,
            },
            ScalarNode::BooleanConnective {
                left: lb,
                op: ob,
                right: rb,
            },
        ) => oa == ob && expr_phys_eq(arena, *la, *lb, map) && expr_phys_eq(arena, *ra, *rb, map),
        (
            ScalarNode::FunctionCall {
                name: na,
                args: aa,
                distinct: da,
                binding: ra,
                volatility: va,
            },
            ScalarNode::FunctionCall {
                name: nb,
                args: ab,
                distinct: db,
                binding: rb,
                volatility: vb,
            },
        ) => {
            // Two volatile calls draw their own values.
            if va.is_volatile()
                || na != nb
                || da != db
                || ra != rb
                || va != vb
                || aa.len() != ab.len()
            {
                return false;
            }
            if aa
                .iter()
                .zip(ab)
                .all(|(x, y)| expr_phys_eq(arena, *x, *y, map))
            {
                return true;
            }
            let (
                Some(operator @ (OperatorFunction::Equal | OperatorFunction::NotEqual)),
                [left, right],
                [other_left, other_right],
            ) = (
                OperatorFunction::from_function_id(&ra.function_id),
                aa.as_slice(),
                ab.as_slice(),
            )
            else {
                return false;
            };
            // The selected call and the paired operand declarations must agree.
            // Reversing structurally equal operands must not reorder an error or
            // an evaluation that can differ between replicas.
            crate::common::binary_operator::matches_comparison(
                ra,
                operator,
                [arena.value_type(*left), arena.value_type(*right)],
                arena.value_type(a),
            ) && crate::common::binary_operator::matches_comparison(
                rb,
                operator,
                [
                    arena.value_type(*other_left),
                    arena.value_type(*other_right),
                ],
                arena.value_type(b),
            ) && arena.value_type(*left) == arena.value_type(*other_right)
                && arena.value_type(*right) == arena.value_type(*other_left)
                && crate::optimizer::hash_join_key::safe_key_operand(arena, a)
                && crate::optimizer::hash_join_key::safe_key_operand(arena, b)
                && expr_phys_eq(arena, *left, *other_right, map)
                && expr_phys_eq(arena, *right, *other_left, map)
        }
        (
            ScalarNode::IsNull {
                child: ea,
                negated: ga,
            },
            ScalarNode::IsNull {
                child: eb,
                negated: gb,
            },
        ) => ga == gb && expr_phys_eq(arena, *ea, *eb, map),
        (ScalarNode::Literal(la), ScalarNode::Literal(lb)) => la == lb,
        // Same-arena IDs retain the canonical observed structural/value identity.
        // CV backing or ordinal is never an equality shortcut.
        _ => a == b,
    }
}

#[cfg(test)]
mod tests;
