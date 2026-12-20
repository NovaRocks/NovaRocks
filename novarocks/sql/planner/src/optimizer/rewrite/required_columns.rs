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

//! Phase 1 of column pruning: top-down tagging pass.
//!
//! Walks the logical plan tree and writes `required_output_columns:
//! Option<HashSet<ColumnId>>` on every operator node based on what the
//! *parent* operator needs.
//!
//! Semantics:
//! - `parent_needed = None` at the root means "all outputs required".
//! - `Some(set)` means "downstream needs exactly this ColumnId set".
//! - After this pass every node has `Some(_)` so Phase-2 pruning rules
//!   can read a local tag without recursing.
//!
//! This module does **not** prune anything.  Pruning (removing items /
//! output_columns entries) is done in Phase-2 `Prune*Columns` rules.
//!
//! Spec: `docs/design/specs/2026-05-28-oq-1-column-pruning-arch-refactor-design.md` §5.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::common::CteId;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::{LogicalRewriteRule, RewriteTraversal};
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, collect_output_ids_ordered_opt,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Walk `expr` top-down and stamp `required_output_columns` on every operator.
///
/// `parent_needed = None` means the root has no caller restriction (all outputs
/// required).  Each operator type computes its own child's needed set and
/// recurses.
pub(crate) fn tag_required_columns(
    expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    match &expr.op {
        Operator::LogicalScan(_) => tag_scan(expr, parent_needed),
        Operator::LogicalValues(_) | Operator::LogicalSystemTable(_) => {
            tag_values(expr, parent_needed)
        }
        Operator::LogicalGenerateSeries(_) => tag_generate_series(expr, parent_needed),
        Operator::LogicalProject(_) => tag_project(expr, arena, parent_needed),
        Operator::LogicalFilter(_) => tag_filter(expr, arena, parent_needed),
        Operator::LogicalSort(_) => tag_sort(expr, arena, parent_needed),
        Operator::LogicalLimit(_) => tag_limit(expr, arena, parent_needed),
        Operator::LogicalAggregate(_) => tag_aggregate(expr, arena, parent_needed),
        Operator::LogicalJoin(_) => tag_join(expr, arena, parent_needed),
        Operator::LogicalUnion(_) => tag_union(expr, arena, parent_needed),
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
            tag_passthrough(expr, arena, parent_needed)
        }
        Operator::LogicalIntersect(_) => tag_intersect(expr, arena, parent_needed),
        Operator::LogicalExcept(_) => tag_except(expr, arena, parent_needed),
        Operator::LogicalCTEAnchor(_) => tag_cte_anchor(expr, arena, parent_needed),
        Operator::LogicalCTEConsume(_) => tag_cte_consume(expr, parent_needed),
        Operator::LogicalCTEProduce(_) => tag_cte_produce(expr, arena, parent_needed),
        Operator::LogicalWindow(_) => tag_window(expr, arena, parent_needed),
        Operator::LogicalRepeat(_) => tag_repeat(expr, arena, parent_needed),
        // Counts and routes use the complete content identity regardless of
        // the downstream writer projection.
        Operator::LogicalContentApply(_) => OptExpr {
            op: expr.op,
            children: expr
                .children
                .into_iter()
                .map(|child| tag_required_columns(child, arena, None))
                .collect(),
            required_output_columns: parent_needed,
        },
        Operator::LogicalChangeEventExpand(_) => {
            tag_change_event_expand(expr, arena, parent_needed)
        }
        Operator::LogicalTableFunction(_) => tag_table_function(expr, arena, parent_needed),
        Operator::LogicalAssertOneRow(_) => tag_assert_one_row(expr, arena, parent_needed),
        _ => {
            // Conservative: require all below (Apply, IMV markers, physical ops).
            let children = expr.children;
            OptExpr {
                op: expr.op,
                children: children
                    .into_iter()
                    .map(|child| tag_required_columns(child, arena, None))
                    .collect(),
                required_output_columns: None,
            }
        }
    }
}

fn tag_passthrough(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    expr.required_output_columns = parent_needed.clone();
    let children = expr.children;
    OptExpr {
        op: expr.op,
        children: children
            .into_iter()
            .map(|child| tag_required_columns(child, arena, parent_needed.clone()))
            .collect(),
        required_output_columns: parent_needed,
    }
}

/// Conservative: require everything below, prune nothing.
fn tag_assert_one_row(
    expr: OptExpr,
    arena: &ScalarArena,
    _parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalAssertOneRow(_)));
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, None)],
        required_output_columns: None,
    }
}

// ---------------------------------------------------------------------------
// Leaf handlers
// ---------------------------------------------------------------------------

fn tag_scan(mut expr: OptExpr, parent_needed: Option<HashSet<ColumnId>>) -> OptExpr {
    let Operator::LogicalScan(scan) = &expr.op else {
        unreachable!()
    };
    let needed =
        parent_needed.unwrap_or_else(|| scan.columns.iter().map(|c| c.column_id).collect());
    expr.required_output_columns = Some(needed);
    expr
}

fn tag_values(mut expr: OptExpr, parent_needed: Option<HashSet<ColumnId>>) -> OptExpr {
    let (Operator::LogicalValues(crate::optimizer::operator::ValuesOp { columns, .. })
    | Operator::LogicalSystemTable(crate::planner::system_relation::PlanSystemTableNode {
        columns,
        ..
    })) = &expr.op
    else {
        unreachable!()
    };
    let needed = parent_needed.unwrap_or_else(|| columns.iter().map(|c| c.column_id).collect());
    expr.required_output_columns = Some(needed);
    expr
}

/// GenerateSeries is a leaf with one output ColumnId.  Like Scan/Values, a
/// `None` parent means all leaf outputs are required.
fn tag_generate_series(mut expr: OptExpr, parent_needed: Option<HashSet<ColumnId>>) -> OptExpr {
    let Operator::LogicalGenerateSeries(node) = &expr.op else {
        unreachable!()
    };
    let needed = parent_needed.unwrap_or_else(|| {
        if node.output_column_id == ColumnId::UNSET {
            HashSet::new()
        } else {
            HashSet::from([node.output_column_id])
        }
    });
    expr.required_output_columns = Some(needed);
    expr
}

// ---------------------------------------------------------------------------
// Unary handlers
// ---------------------------------------------------------------------------

fn collect_scalar_column_id_refs(arena: &ScalarArena, expr: ScalarId) -> HashSet<ColumnId> {
    let mut out = HashSet::new();
    collect_scalar_column_id_refs_inner(arena, expr, &mut out);
    out
}

fn collect_scalar_column_id_refs_inner(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut HashSet<ColumnId>,
) {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => {
            if *column_id != ColumnId::UNSET {
                out.insert(*column_id);
            }
        }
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
            collect_scalar_column_id_refs_inner(arena, *left, out);
            collect_scalar_column_id_refs_inner(arena, *right, out);
        }
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => collect_scalar_column_id_refs_inner(arena, *child, out),
        ScalarNode::FunctionCall { args, .. } => {
            for arg in args {
                collect_scalar_column_id_refs_inner(arena, *arg, out);
            }
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            collect_scalar_column_id_refs_inner(arena, *body, out);
        }
        ScalarNode::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(predicate) = filter {
                collect_scalar_column_id_refs_inner(arena, *predicate, out);
            }
            for arg in args {
                collect_scalar_column_id_refs_inner(arena, *arg, out);
            }
            for item in order_by {
                collect_scalar_column_id_refs_inner(arena, item.expr, out);
            }
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_scalar_column_id_refs_inner(arena, *operand, out);
            }
            for (when, then) in when_then {
                collect_scalar_column_id_refs_inner(arena, *when, out);
                collect_scalar_column_id_refs_inner(arena, *then, out);
            }
            if let Some(else_expr) = else_expr {
                collect_scalar_column_id_refs_inner(arena, *else_expr, out);
            }
        }
        ScalarNode::WindowCall {
            args,
            function_order_by,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_scalar_column_id_refs_inner(arena, *arg, out);
            }
            for item in function_order_by {
                collect_scalar_column_id_refs_inner(arena, item.expr, out);
            }
            for item in partition_by {
                collect_scalar_column_id_refs_inner(arena, *item, out);
            }
            for item in order_by {
                collect_scalar_column_id_refs_inner(arena, item.expr, out);
            }
        }
    }
}

fn tag_project(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalProject(node) = &expr.op else {
        unreachable!()
    };
    expr.required_output_columns = parent_needed.clone();
    // child_needed = union of ColumnRefs of items whose output_column_id is in
    // parent_needed (or all items when parent_needed is None).
    //
    // assert_true items are ALWAYS included in child_needed regardless of
    // parent_needed: they carry runtime correctness checks (e.g. the per-group
    // row-check from ScalarApplyToJoin) whose column refs (e.g. the count
    // column from the grouping aggregate) must remain available to the child.
    // Synthetic UNSET items are also retained by PruneProjectColumns.
    let child_needed: HashSet<ColumnId> = node
        .items
        .iter()
        .filter(|item| match &parent_needed {
            None => true,
            Some(n) => {
                item.output_column_id == ColumnId::UNSET
                    || n.contains(&item.output_column_id)
                    || crate::optimizer::scalar_expr::must_retain_projection(arena, item.expr)
            }
        })
        .flat_map(|item| collect_scalar_column_id_refs(arena, item.expr))
        .collect();
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, Some(child_needed))],
        required_output_columns: parent_needed,
    }
}

fn tag_filter(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalFilter(node) = &expr.op else {
        unreachable!()
    };
    expr.required_output_columns = parent_needed.clone();
    // Child needs everything the parent needs PLUS all columns referenced in
    // the predicate.  When parent_needed is None (keep all), propagate None so
    // the child also keeps all columns instead of collapsing to just the
    // predicate refs.
    let child_needed = parent_needed.as_ref().map(|needed| {
        let mut child = needed.clone();
        child.extend(collect_scalar_column_id_refs(arena, node.predicate));
        child
    });
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, child_needed)],
        required_output_columns: parent_needed,
    }
}

fn tag_sort(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalSort(node) = &expr.op else {
        unreachable!()
    };
    expr.required_output_columns = parent_needed.clone();
    // When parent_needed is None (keep all), propagate None so the child also
    // keeps all columns instead of collapsing to just the sort-key refs.
    let child_needed = parent_needed.as_ref().map(|needed| {
        let mut child = needed.clone();
        for item in &node.items {
            child.extend(collect_scalar_column_id_refs(arena, item.expr));
        }
        for &sid in &node.analytic_partition_exprs {
            child.extend(collect_scalar_column_id_refs(arena, sid));
        }
        child
    });
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, child_needed)],
        required_output_columns: parent_needed,
    }
}

fn tag_limit(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalLimit(_)));
    expr.required_output_columns = parent_needed.clone();
    // Limit is transparent: passes parent_needed straight through.
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, parent_needed.clone())],
        required_output_columns: parent_needed,
    }
}

fn tag_aggregate(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalAggregate(node) = &expr.op else {
        unreachable!()
    };

    let effective_parent_needed = parent_needed
        .as_ref()
        .map(|needed| node.effective_required_outputs(needed));
    expr.required_output_columns = effective_parent_needed.clone();

    let child_needed: Option<HashSet<ColumnId>> = effective_parent_needed.as_ref().map(|needed| {
        let mut required_inputs: HashSet<ColumnId> = HashSet::new();
        for &gb in &node.group_by {
            required_inputs.extend(collect_scalar_column_id_refs(arena, gb));
        }
        for (agg, state) in node.aggregates.iter().zip(&node.state_inputs) {
            if needed.contains(&agg.output_column_id) {
                if let Some(column) = state {
                    required_inputs.insert(*column);
                    continue;
                }
                required_inputs.extend(agg.source.filter_input());
                for (ordinal, &arg) in agg.source.arguments().iter().enumerate() {
                    if let Some(column) = agg.source.projected_argument(ordinal) {
                        required_inputs.insert(column);
                    } else {
                        required_inputs.extend(collect_scalar_column_id_refs(arena, arg));
                    }
                }
                for (ordinal, item) in agg.source.order_by().iter().enumerate() {
                    if let Some(column) = agg.source.projected_order_key(ordinal) {
                        required_inputs.insert(column);
                    } else {
                        required_inputs.extend(collect_scalar_column_id_refs(arena, item.expr));
                    }
                }
            }
        }
        required_inputs
    });

    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, child_needed)],
        required_output_columns: effective_parent_needed,
    }
}

fn tag_window(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalWindow(_)));
    expr.required_output_columns = parent_needed.clone();
    // Window output columns carry fresh ColumnIds (allocated by the planner)
    // that are distinct from the child's ids, so we cannot reliably map
    // parent_needed back to child column ids.  Pass None to the child so all
    // input columns are preserved and no column is spuriously dropped.
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, None)],
        required_output_columns: parent_needed,
    }
}

fn tag_repeat(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalRepeat(node) = &expr.op else {
        unreachable!()
    };
    expr.required_output_columns = parent_needed.clone();
    let child_needed = if parent_needed.is_none() {
        None
    } else if node.all_rollup_column_ids.len() == node.all_rollup_columns.len() {
        let grouping_output_ids: HashSet<ColumnId> = node
            .grouping_fn_ids
            .iter()
            .map(|(_, column_id)| *column_id)
            .collect();
        let mut needed = parent_needed.clone().unwrap_or_default();
        needed.retain(|column_id| !grouping_output_ids.contains(column_id));
        needed.extend(node.all_rollup_column_ids.iter().copied());
        Some(needed)
    } else {
        None
    };
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, child_needed)],
        required_output_columns: parent_needed,
    }
}

fn tag_change_event_expand(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalChangeEventExpand(node) = &expr.op else {
        unreachable!()
    };
    expr.required_output_columns = parent_needed.clone();
    let mut child_needed = HashSet::new();
    for event in &node.events {
        if let Some(predicate) = event.predicate {
            child_needed.extend(collect_scalar_column_id_refs(arena, predicate));
        }
        for assignment in &event.assignments {
            if let Some(expr) = assignment.expr {
                child_needed.extend(collect_scalar_column_id_refs(arena, expr));
            }
        }
    }
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, Some(child_needed))],
        required_output_columns: parent_needed,
    }
}

fn tag_table_function(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalTableFunction(_)));
    expr.required_output_columns = parent_needed.clone();
    // The function's args reference INPUT columns that may not appear in
    // parent_needed (e.g. UNNEST(t.arr) where parent only sees the exploded
    // output).  Pass None to the child so no input column is spuriously dropped.
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, None)],
        required_output_columns: parent_needed,
    }
}

// ---------------------------------------------------------------------------
// Binary / n-ary handlers
// ---------------------------------------------------------------------------

fn tag_join(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalJoin(node) = &expr.op else {
        unreachable!()
    };
    let result_needed = parent_needed.clone();
    expr.required_output_columns = result_needed.clone();

    // When parent_needed is None (keep all), propagate None to both children so
    // they also keep all columns.  When Some, compute combined = parent_needed ∪
    // condition refs, then split by which child produces each id.
    let (left_needed, right_needed) = match parent_needed {
        None => (None, None),
        Some(mut combined) => {
            if let Some(cond_id) = node.condition {
                combined.extend(collect_scalar_column_id_refs(arena, cond_id));
            }
            if let Some(author) = &node.naa_author {
                combined.extend(collect_scalar_column_id_refs(arena, author.comparison));
                if let Some(eligibility) = author.eligibility {
                    combined.extend(collect_scalar_column_id_refs(arena, eligibility));
                }
            }
            let left_outputs = collect_output_ids_opt(expr.left());
            let right_outputs = collect_output_ids_opt(expr.right());
            let left: HashSet<ColumnId> = combined
                .iter()
                .filter(|id| left_outputs.contains(id))
                .copied()
                .collect();
            let right: HashSet<ColumnId> = combined
                .iter()
                .filter(|id| right_outputs.contains(id))
                .copied()
                .collect();
            (Some(left), Some(right))
        }
    };

    let mut children = expr.children;
    let right = children.pop().unwrap();
    let left = children.pop().unwrap();
    OptExpr {
        op: expr.op,
        children: vec![
            tag_required_columns(left, arena, left_needed),
            tag_required_columns(right, arena, right_needed),
        ],
        required_output_columns: result_needed,
    }
}

// ---------------------------------------------------------------------------
// Set operation handlers (Gap 4)
// ---------------------------------------------------------------------------

fn tag_union(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    let Operator::LogicalUnion(node) = &expr.op else {
        unreachable!()
    };
    let node = node.clone();

    if !node.all {
        let children = expr.children;
        return OptExpr {
            op: expr.op,
            children: children
                .into_iter()
                .map(|child| tag_required_columns(child, arena, None))
                .collect(),
            required_output_columns: parent_needed,
        };
    }

    // Resolve which positions in the output schema are needed.
    let outputs: Vec<ColumnId> = node.output_columns.iter().map(|c| c.column_id).collect();
    let mut needed_positions: Vec<usize> = match &parent_needed {
        None => (0..outputs.len()).collect(),
        Some(n) => outputs
            .iter()
            .enumerate()
            .filter_map(|(i, id)| n.contains(id).then_some(i))
            .collect(),
    };
    // UNION ALL pruning retains its first output when the parent only needs
    // row counts. Keep that position's original value in each branch as well.
    if needed_positions.is_empty() && !outputs.is_empty() {
        needed_positions.push(0);
    }

    expr.required_output_columns = parent_needed.clone();
    let children = expr.children;
    OptExpr {
        op: expr.op,
        children: children
            .into_iter()
            .enumerate()
            .map(|(child_idx, child)| {
                let child_outputs = node
                    .child_output_columns
                    .get(child_idx)
                    .filter(|columns| columns.len() == outputs.len())
                    .map(|columns| {
                        columns
                            .iter()
                            .map(|column| column.column_id)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_else(|| collect_output_ids_ordered_opt(&child));
                let child_needed: HashSet<ColumnId> = needed_positions
                    .iter()
                    .filter_map(|&i| child_outputs.get(i).copied())
                    .collect();
                tag_required_columns(child, arena, Some(child_needed))
            })
            .collect(),
        required_output_columns: parent_needed,
    }
}

fn tag_intersect(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalIntersect(_)));
    expr.required_output_columns = parent_needed.clone();
    let children = expr.children;
    OptExpr {
        op: expr.op,
        children: children
            .into_iter()
            .map(|child| tag_required_columns(child, arena, None))
            .collect(),
        required_output_columns: parent_needed,
    }
}

fn tag_except(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalExcept(_)));
    expr.required_output_columns = parent_needed.clone();
    let children = expr.children;
    OptExpr {
        op: expr.op,
        children: children
            .into_iter()
            .map(|child| tag_required_columns(child, arena, None))
            .collect(),
        required_output_columns: parent_needed,
    }
}

// ---------------------------------------------------------------------------
// CTE handlers (Gap 3 — two-walk pattern)
// ---------------------------------------------------------------------------

fn tag_cte_consume(mut expr: OptExpr, parent_needed: Option<HashSet<ColumnId>>) -> OptExpr {
    let Operator::LogicalCTEConsume(node) = &expr.op else {
        unreachable!()
    };
    // Leaf in this walk — always store Some(_) so that subtree_untagged
    // returns false after tagging.  When parent_needed is None (no restriction
    // from above), default to keeping all of this node's own output ids, which
    // is the correct "keep-all" signal for the CTE two-walk.
    expr.required_output_columns = Some(
        parent_needed.unwrap_or_else(|| node.output_columns.iter().map(|c| c.column_id).collect()),
    );
    expr
}

fn tag_cte_produce(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalCTEProduce(_)));
    expr.required_output_columns = parent_needed.clone();
    // The produce-side needed ids are already in the producer's output id
    // space (translate_consume_to_produce_ids mapped them).  Pass them
    // straight through to the CTE body.
    let mut children = expr.children;
    let input = children.remove(0);
    OptExpr {
        op: expr.op,
        children: vec![tag_required_columns(input, arena, parent_needed.clone())],
        required_output_columns: parent_needed,
    }
}

fn tag_cte_anchor(
    mut expr: OptExpr,
    arena: &ScalarArena,
    parent_needed: Option<HashSet<ColumnId>>,
) -> OptExpr {
    debug_assert!(matches!(expr.op, Operator::LogicalCTEAnchor(_)));

    // children[0] = produce, children[1] = consumer subtree
    let mut children = expr.children;
    let consumer = children.pop().unwrap();
    let produce = children.pop().unwrap();

    // --- Walk 1: tag the consumer subtree with parent_needed. ---
    // This stamps required_output_columns on every CTEConsume for this cte_id.
    let consumer = tag_required_columns(consumer, arena, parent_needed.clone());

    let Operator::LogicalCTEAnchor(anchor) = &expr.op else {
        unreachable!()
    };
    let mut produce_needed = HashSet::new();
    collect_cte_producer_needs(&consumer, anchor.cte_id, &mut produce_needed);

    // --- Walk 2: tag the producer subtree in producer ColumnId space. ---
    let produce = tag_required_columns(produce, arena, Some(produce_needed));

    expr.children = vec![produce, consumer];
    expr.required_output_columns = parent_needed;
    expr
}

// ---------------------------------------------------------------------------
// CTE helpers
// ---------------------------------------------------------------------------

/// Recursively traverse `expr` and union matching CTEConsume requirements after
/// translating consumer-side ColumnIds to producer-side ColumnIds.
fn collect_cte_producer_needs(expr: &OptExpr, target_id: CteId, acc: &mut HashSet<ColumnId>) {
    match &expr.op {
        Operator::LogicalCTEConsume(consume) if consume.cte_id == target_id => {
            debug_assert_eq!(
                consume.output_columns.len(),
                consume.producer_column_ids.len(),
                "CTEConsume mapping arity must be validated before pruning"
            );
            let Some(required) = &expr.required_output_columns else {
                for producer_id in &consume.producer_column_ids {
                    acc.insert(*producer_id);
                }
                return;
            };
            if required.is_empty() {
                if let Some((_, producer_id)) = consume.first_mapping_pair() {
                    acc.insert(producer_id);
                }
                return;
            }
            for consumer_id in required {
                if let Some(producer_id) = consume.producer_column_for_consumer(*consumer_id) {
                    acc.insert(producer_id);
                }
            }
        }
        Operator::LogicalCTEConsume(_) => {}
        _ => {
            for child in &expr.children {
                collect_cte_producer_needs(child, target_id, acc);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// TagRequiredColumns rewrite rule
// ---------------------------------------------------------------------------

/// Returns `true` when the plan tree rooted at `expr` has not yet been tagged
/// by the Phase-1 tagging pass.
///
/// **Why we check first-child rather than the root node itself**:
/// `tag_required_columns(root, arena, None)` stores `parent_needed = None` on the
/// root operator (semantics: "all outputs required, no restriction from the
/// parent"), but it ALWAYS stores `Some(_)` on every *leaf* node (Scan,
/// Values, GenerateSeries, CTEConsume).  Non-leaf nodes at the root that
/// received `parent_needed = None` therefore still carry
/// `required_output_columns = None` after being tagged.  Using the root's own
/// field as the guard would cause the rule to re-fire on every fixed-point
/// iteration.
///
/// The fix: for leaf nodes, check the node's own field (leaves always get
/// `Some(_)` after tagging).  For non-leaf nodes, check the first child's
/// field recursively — after tagging, the deepest leaf will have `Some(_)`.
fn subtree_untagged(expr: &OptExpr) -> bool {
    match &expr.op {
        // Leaves: always get `Some(_)` after tagging.
        Operator::LogicalScan(_)
        | Operator::LogicalValues(_)
        | Operator::LogicalSystemTable(_)
        | Operator::LogicalGenerateSeries(_)
        | Operator::LogicalCTEConsume(_) => expr.required_output_columns.is_none(),
        // Non-leaves: check the first child (which will itself be a leaf or
        // recurse further until a leaf is reached).
        _ => expr.children.first().is_some_and(subtree_untagged),
    }
}

/// Phase-1 tagging rule: walks the plan top-down via [`tag_required_columns`]
/// and stamps `required_output_columns` on every operator node.
///
/// The rule fires once per subtree: `matches` uses [`subtree_untagged`] which
/// checks the first reachable leaf rather than the root node itself.  This is
/// necessary because `tag_required_columns(root, arena, None)` stores `None` on
/// the root (semantics: "no parent restriction"), but always stores `Some(_)`
/// on leaf nodes.  After `apply` returns, all leaves carry `Some(_)`, so
/// `subtree_untagged` returns `false` and the rule does not re-fire.
///
/// TopDown driver post-`apply` child walk: after the root fires and tags the
/// whole tree, `rewrite_children` recurses into already-tagged children.
/// `matches` returns `false` for each (their leaves are `Some(_)`), so no
/// re-tagging occurs.
///
/// The pipeline's fixed-point loop re-runs the stage; on the second pass
/// `subtree_untagged == false` everywhere, `phase_changed == false`, and the
/// loop exits cleanly.
///
/// **No behavior change**: this pass only writes metadata.  Nothing reads
/// `required_output_columns` until the per-operator prune rules are registered
/// in a later task.
///
/// This intentionally keeps the default Leaf pattern. It is a top-down
/// whole-tree tagging pass driven by parent-needed state, not a per-node
/// structural rewrite.
pub(crate) struct TagRequiredColumns;

impl LogicalRewriteRule for TagRequiredColumns {
    fn name(&self) -> &'static str {
        "TagRequiredColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn traversal(&self) -> RewriteTraversal {
        RewriteTraversal::TopDown
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        subtree_untagged(expr)
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena_rc = ctx.scalar_arena();
        let arena = arena_rc.borrow();
        let tagged = tag_required_columns(expr, &arena, None);
        Ok(RewriteResult::Changed(tagged))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests;
