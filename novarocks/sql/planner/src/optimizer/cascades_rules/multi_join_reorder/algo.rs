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

//! Join-order enumeration cores re-expressed over [`JoinTree`]/`GroupId`.
//!
//! Ported faithfully from the RBO `join_reorder/reorder.rs` mask cores, with
//! two changes: leaves are existing memo groups (`JoinTree::Leaf(GroupId)`)
//! instead of cloned `LogicalPlanNode`s, and per-candidate statistics are computed
//! from the cached child `Statistics` via the shared `estimate::cardinality`
//! kernel (no plan re-walk). Cost is an *enumeration-internal pruning proxy*
//! only; the authoritative cost is the memo search (Phase 5).

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::{BinOp, JoinKind};
use crate::optimizer::estimate::cardinality::{JoinCardInput, estimate_join_cardinality};
use crate::optimizer::estimate::join_condition::estimate_join_condition;
use crate::optimizer::memo::JoinTree;
use crate::optimizer::operator::LogicalJoinOp;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::statistics::{
    CostEstimate, DEFAULT_CPU_COST_WEIGHT, DEFAULT_MEMORY_COST_WEIGHT, DEFAULT_NETWORK_COST_WEIGHT,
    Statistics,
};

use super::MultiJoinGraph;

/// Saturation ceiling for the enumeration-internal cost proxy. Keeps the DP
/// branch-and-bound comparator finite on cross-join chains (mirrors StarRocks
/// `JoinOrder.MAXIMUM_COST`).
const MAX_REORDER_COST: f64 = 1e300;
const REORDER_CROSS_CPU_FACTOR: f64 = 2.0;
const REORDER_CROSS_MEMORY_FACTOR: f64 = 200.0;
const REORDER_HASH_BUILD_FACTOR: f64 = 1.0;
const REORDER_OUTPUT_FACTOR: f64 = 1.0;
const REORDER_PREDICATE_COMPLEXITY_MAX: f64 = 16.0;

/// Caps controlling which algorithms run, mirroring StarRocks session vars.
/// Wired to `OptimizerOptions` in Phase 4; plain parameters here.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReorderCaps {
    pub(crate) enable_dp: bool,
    pub(crate) max_dp: usize,
    pub(crate) enable_greedy: bool,
    pub(crate) max_greedy: usize,
    pub(crate) topk: usize,
}

impl Default for ReorderCaps {
    fn default() -> Self {
        Self {
            enable_dp: true,
            max_dp: 10,
            enable_greedy: true,
            max_greedy: 16,
            topk: 10,
        }
    }
}

/// Enumerate candidate join orders for a flattened chain. LeftDeep always runs;
/// DP and Greedy-TopK run subject to caps. Returns deduplicated candidate trees
/// (by structural shape) for the caller to materialize and let the memo cost.
pub(crate) fn enumerate_orders(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    graph: &MultiJoinGraph,
    caps: ReorderCaps,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<JoinTree>, crate::compiler::SqlCompileError> {
    let n = graph.atom_count();
    if n < 2 {
        return Ok(Vec::new());
    }

    let mut candidates: Vec<JoinTree> = Vec::new();
    if let Some(tree) = left_deep(functions, graph, arena, control)? {
        candidates.push(tree);
    }
    if caps.enable_dp
        && n <= caps.max_dp.min(MAX_MASK_ATOMS)
        && let Some(tree) = dp(functions, graph, arena, control)?
    {
        candidates.push(tree);
    }
    if caps.enable_greedy && n <= caps.max_greedy.min(MAX_MASK_ATOMS) {
        candidates.extend(greedy_topk(functions, graph, caps.topk, arena, control)?);
    }

    Ok(dedup_trees(candidates))
}

/// `u32` relation masks cap the chain at 32 atoms.
const MAX_MASK_ATOMS: usize = 32;

/// Safety ceiling on the bushy DP's atom count. DP is O(3^n); 12 (≈531k
/// partition probes) is the largest chain we let the exhaustive DP build even if
/// a session raises `max_reorder_node_use_dp` higher. The default cap (10,
/// StarRocks `cbo_max_reorder_node_use_dp`) stays well under it.
const MAX_DP_ATOMS: usize = 12;

/// Per-level width cap for the bushy greedy: keep only this many cheapest masks
/// at each level so a dense join graph cannot blow the enumeration up. LeftDeep
/// always supplies a full-chain plan, so capping greedy never drops the only
/// full candidate.
const GREEDY_LEVEL_WIDTH: usize = 256;

// ---------------------------------------------------------------------------
// Per-candidate statistics and cost (cached-stats versions of the kernels)
// ---------------------------------------------------------------------------

/// Output statistics of joining two subtrees, from their cached child
/// statistics (mirrors `join_reorder/cardinality.rs::estimate_join`, but on
/// cached stats rather than a plan re-walk).
fn join_stats(
    arena: &ScalarArena,
    left: &Statistics,
    right: &Statistics,
    condition: Option<ScalarId>,
    kind: JoinKind,
) -> Statistics {
    let jc = estimate_join_condition(
        arena,
        condition,
        &left.column_statistics,
        &right.column_statistics,
    );
    let (output_rows, row_count_confidence) = estimate_join_cardinality(&JoinCardInput {
        left: (left.output_row_count, left.row_count_confidence),
        right: (right.output_row_count, right.row_count_confidence),
        kind,
        eq_key_ndvs: jc.eq_key_ndvs,
        non_equi_selectivity: jc.residual_selectivity,
    });
    let mut column_statistics = left.column_statistics.clone();
    column_statistics.extend(right.column_statistics.clone());
    Statistics {
        output_row_count: output_rows,
        row_count_confidence,
        column_statistics,
    }
}

fn finite_cost(v: f64) -> f64 {
    if v.is_finite() {
        v.min(MAX_REORDER_COST)
    } else {
        MAX_REORDER_COST
    }
}

/// Self-cost proxy of one join (mirrors `join_reorder/cost.rs::estimate_join_cost`
/// + the default weighted `CostEstimate` total), saturated to stay finite.
fn join_self_cost(
    left: &Statistics,
    right: &Statistics,
    output: &Statistics,
    kind: JoinKind,
    predicate_complexity: f64,
) -> f64 {
    let est = match kind {
        JoinKind::Cross => CostEstimate {
            cpu_cost: finite_cost(
                left.compute_size() * right.output_row_count * REORDER_CROSS_CPU_FACTOR,
            ),
            memory_cost: finite_cost(right.compute_size() * REORDER_CROSS_MEMORY_FACTOR),
            network_cost: 0.0,
        },
        _ => {
            let right_rows = right.output_row_count.max(1.0);
            let probe_penalty = (right_rows / 100_000.0).ln().clamp(1.0, 12.0);
            let predicate_complexity = bounded_predicate_complexity(predicate_complexity);
            CostEstimate {
                cpu_cost: finite_cost(
                    (right.compute_size() * REORDER_HASH_BUILD_FACTOR
                        + left.compute_size() * probe_penalty)
                        * predicate_complexity
                        + output.compute_size() * REORDER_OUTPUT_FACTOR,
                ),
                memory_cost: finite_cost(right.compute_size()),
                network_cost: 0.0,
            }
        }
    };
    finite_cost(est.weighted_total(
        DEFAULT_CPU_COST_WEIGHT,
        DEFAULT_MEMORY_COST_WEIGHT,
        DEFAULT_NETWORK_COST_WEIGHT,
    ))
}

/// A built sub-plan: its order, output statistics, and cumulative cost proxy.
#[derive(Clone)]
struct Cell {
    tree: JoinTree,
    stats: Statistics,
    cost: f64,
}

/// Join two cells under the connecting condition (probe = left, build = right).
fn join_cells(
    left: &Cell,
    right: &Cell,
    condition: Option<ScalarId>,
    arena: &mut ScalarArena,
) -> Cell {
    let kind = if condition.is_some() {
        JoinKind::Inner
    } else {
        JoinKind::Cross
    };
    let stats = join_stats(arena, &left.stats, &right.stats, condition, kind);
    // Cost proxy uses Cross when there is no equi key (NestLoop), matching the
    // RBO cost-side join-type selection.
    let cost_kind = match &condition {
        Some(c) if has_equijoin_predicate(arena, *c) => JoinKind::Inner,
        _ => JoinKind::Cross,
    };
    let predicate_complexity = join_predicate_complexity(arena, condition);
    let self_cost = join_self_cost(
        &left.stats,
        &right.stats,
        &stats,
        cost_kind,
        predicate_complexity,
    );
    Cell {
        tree: JoinTree::Join {
            left: Box::new(left.tree.clone()),
            right: Box::new(right.tree.clone()),
            op: LogicalJoinOp {
                naa_author: None,
                join_type: kind,
                condition,
            },
        },
        stats,
        cost: finite_cost(left.cost + right.cost + self_cost),
    }
}

fn atom_cell(graph: &MultiJoinGraph, i: usize) -> Cell {
    Cell {
        tree: JoinTree::Leaf(graph.atoms[i]),
        stats: graph.atom_stats[i].clone(),
        cost: 0.0,
    }
}

// ---------------------------------------------------------------------------
// LeftDeep
// ---------------------------------------------------------------------------

/// Left-deep greedy reorder: start from the largest atom, then repeatedly attach
/// the next atom preferring equi-join > non-equi > cross, and within a class the
/// smallest atom (build side). Always produces a left-deep tree.
fn left_deep(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    graph: &MultiJoinGraph,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<JoinTree>, crate::compiler::SqlCompileError> {
    let n = graph.atom_count();
    if !(2..=MAX_MASK_ATOMS).contains(&n) {
        return Ok(None);
    }

    let start = (0..n)
        .max_by(|&a, &b| {
            graph.atom_stats[a]
                .output_row_count
                .partial_cmp(&graph.atom_stats[b].output_row_count)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .unwrap_or(0);

    let mut used: u32 = 1 << start;
    let mut current = atom_cell(graph, start);
    let mut current_mask: u32 = 1 << start;

    for _ in 1..n {
        let mut best: Option<(usize, u8, f64)> = None;
        for i in 0..n {
            let atom_mask = 1u32 << i;
            if used & atom_mask != 0 {
                continue;
            }
            let connecting = connecting_predicates(&graph.predicates, current_mask, atom_mask);
            let has_equi = connecting
                .iter()
                .any(|predicate| has_equijoin_predicate(arena, *predicate))
                || graph
                    .equi_classes
                    .iter()
                    .any(|c| c.straddles(current_mask, atom_mask));
            let class = if has_equi {
                2u8
            } else if connecting.is_empty() {
                0
            } else {
                1
            };
            let rows = graph.atom_stats[i].output_row_count;
            let better = match &best {
                None => true,
                Some((_, best_class, best_rows)) => {
                    class > *best_class || (class == *best_class && rows < *best_rows)
                }
            };
            if better {
                best = Some((i, class, rows));
            }
        }

        let Some((next, _, _)) = best else {
            return Ok(None);
        };
        let next_mask = 1u32 << next;
        let parts = connecting_condition_scalars(
            functions,
            graph,
            current_mask,
            next_mask,
            arena,
            control,
        )?;
        let condition = if parts.is_empty() {
            None
        } else {
            Some(combine_and_scalar(arena, parts, control)?)
        };
        current = join_cells(&current, &atom_cell(graph, next), condition, arena);
        current_mask |= next_mask;
        used |= next_mask;
    }

    Ok(Some(current.tree))
}

// ---------------------------------------------------------------------------
// DP (System-R style, exhaustive over subsets; bushy)
// ---------------------------------------------------------------------------

fn dp(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    graph: &MultiJoinGraph,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<JoinTree>, crate::compiler::SqlCompileError> {
    let n = graph.atom_count();
    if !(2..=MAX_DP_ATOMS).contains(&n) {
        return Ok(None);
    }
    let mut memo: std::collections::HashMap<u32, Cell> = std::collections::HashMap::new();
    for i in 0..n {
        memo.insert(1u32 << i, atom_cell(graph, i));
    }

    let full_mask = (1u32 << n) - 1;
    for size in 2..=n {
        for subset in SubsetIter::new(full_mask, size as u32) {
            let mut best: Option<Cell> = None;
            let mut left = (subset.wrapping_sub(1)) & subset;
            while left > 0 {
                let right = subset & !left;
                if right == 0 || left > right {
                    left = (left.wrapping_sub(1)) & subset;
                    continue;
                }
                if let Some(cell) =
                    try_partition(functions, &memo, graph, left, right, arena, control)?
                    && best.as_ref().is_none_or(|b| cell.cost < b.cost)
                {
                    best = Some(cell);
                }
                left = (left.wrapping_sub(1)) & subset;
            }
            if let Some(cell) = best {
                memo.insert(subset, cell);
            }
        }
    }

    Ok(memo.remove(&full_mask).map(|c| c.tree))
}

/// Build the cheaper orientation of joining the `left`/`right` subsets, if they
/// have a connecting equi-join predicate — either a literal one or a transitive
/// edge synthesized from a straddling equivalence class.
fn try_partition(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    memo: &std::collections::HashMap<u32, Cell>,
    graph: &MultiJoinGraph,
    left: u32,
    right: u32,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Cell>, crate::compiler::SqlCompileError> {
    let parts = connecting_condition_scalars(functions, graph, left, right, arena, control)?;
    if parts.is_empty() {
        return Ok(None);
    }
    let condition = combine_and_scalar(arena, parts, control)?;
    // Require an equi key to avoid materializing NestLoop joins during reorder.
    if !has_equijoin_predicate(arena, condition) {
        return Ok(None);
    }
    let Some(left_cell) = memo.get(&left) else {
        return Ok(None);
    };
    let Some(right_cell) = memo.get(&right) else {
        return Ok(None);
    };
    let a = join_cells(left_cell, right_cell, Some(condition), arena);
    let b = join_cells(right_cell, left_cell, Some(condition), arena);
    Ok(Some(if a.cost <= b.cost { a } else { b }))
}

// ---------------------------------------------------------------------------
// Greedy (level-by-level; returns a bounded Top-K of full-join orders)
// ---------------------------------------------------------------------------

fn greedy_topk(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    graph: &MultiJoinGraph,
    k: usize,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<JoinTree>, crate::compiler::SqlCompileError> {
    let n = graph.atom_count();
    if !(2..=MAX_MASK_ATOMS).contains(&n) || graph.predicates.is_empty() || k == 0 {
        return Ok(Vec::new());
    }
    let full_mask = (1u32 << n) - 1;

    // best[mask] = cheapest sub-plan found for that atom set so far.
    let mut best: std::collections::HashMap<u32, Cell> = std::collections::HashMap::new();
    // levels[L] = masks of popcount L kept as building blocks for higher levels.
    let mut levels: Vec<Vec<u32>> = vec![Vec::new(); n + 1];
    for i in 0..n {
        let m = 1u32 << i;
        best.insert(m, atom_cell(graph, i));
        levels[1].push(m);
    }

    // Bounded Top-K of full-mask plans, kept sorted ascending by cost.
    let mut full_topk: Vec<Cell> = Vec::new();

    for target in 2..=n {
        // Build target-level plans bushily: join a size-(target-r) sub-plan with
        // a disjoint, connected size-r sub-plan. r = 1 is the left-deep
        // extension; r >= 2 yields bushy trees. Keep the cheapest per mask.
        let mut produced: std::collections::HashMap<u32, Cell> = std::collections::HashMap::new();
        for r in 1..=(target / 2) {
            let l = target - r;
            for &lm in &levels[l] {
                for &rm in &levels[r] {
                    if lm & rm != 0 {
                        continue; // overlapping atom sets
                    }
                    if l == r && lm >= rm {
                        continue; // same-size symmetric pair handled once
                    }
                    let Some(cell) =
                        try_partition(functions, &best, graph, lm, rm, arena, control)?
                    else {
                        continue;
                    };
                    let combined = lm | rm;
                    if combined == full_mask {
                        // Collect every full-chain candidate (bushy and left-deep)
                        // so the memo cost search can pick among them — not just
                        // the cheapest per mask.
                        insert_topk(&mut full_topk, cell, k);
                    } else if produced.get(&combined).is_none_or(|e| cell.cost < e.cost) {
                        produced.insert(combined, cell);
                    }
                }
            }
        }

        // Commit intermediate plans as building blocks for the next levels.
        let mut target_masks: Vec<u32> = Vec::with_capacity(produced.len());
        for (mask, cell) in produced {
            best.insert(mask, cell);
            target_masks.push(mask);
        }
        if target_masks.is_empty() {
            break; // no connected plan reaches this level
        }
        // Cap level width so a dense graph cannot blow up the enumeration.
        target_masks.sort_by(|&a, &b| {
            best[&a]
                .cost
                .partial_cmp(&best[&b].cost)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        target_masks.truncate(GREEDY_LEVEL_WIDTH);
        levels[target] = target_masks;
    }

    Ok(full_topk.into_iter().map(|c| c.tree).collect())
}

/// Insert `cell` into a cost-ascending bounded Top-K buffer.
fn insert_topk(buf: &mut Vec<Cell>, cell: Cell, k: usize) {
    let pos = buf
        .binary_search_by(|c| {
            c.cost
                .partial_cmp(&cell.cost)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .unwrap_or_else(|e| e);
    buf.insert(pos, cell);
    if buf.len() > k {
        buf.truncate(k);
    }
}

// ---------------------------------------------------------------------------
// Pure helpers (ported verbatim from reorder.rs — mask / ScalarId only)
// ---------------------------------------------------------------------------

/// Predicates connecting the two subsets: touch both, reference nothing outside
/// their union. Returns the predicate expressions (cloned).
fn connecting_predicates(
    predicates: &[(ScalarId, u32)],
    left_mask: u32,
    right_mask: u32,
) -> Vec<ScalarId> {
    let combined = left_mask | right_mask;
    predicates
        .iter()
        .filter(|(_, mask)| {
            (*mask & left_mask) != 0 && (*mask & right_mask) != 0 && (*mask & !combined) == 0
        })
        .map(|(pred, _)| *pred)
        .collect()
}

/// The full connecting condition for joining `left`/`right`, reduced to **at
/// most one equi predicate per equivalence class** (plus every non-equi
/// connecting predicate). This is the M4 transitive-predicate fix.
///
/// Assembly:
/// 1. Walk the literal connecting predicates. A non-equi one is always kept; an
///    equi `cL = cR` is kept only if its equivalence class has no kept equi yet
///    (later equis of the same class are dropped as redundant).
/// 2. For each equivalence class that *straddles* the cut but got no literal
///    equi, synthesize one `leftRep = rightRep`, reusing the chain's
///    already-interned column-ref scalars (no fresh deep copies).
///
/// Emitting one equi per class is both the transitive fix (step 2 connects
/// atoms the literals only relate transitively) and a correctness guard: a path
/// cut like `{A,C} ⋈ {B}` — which only becomes reachable *because* of a
/// synthesized `a=c` edge — would otherwise collect both `a=b` and `b=c` and
/// double-count the class's selectivity. Dropping the redundant `b=c` is safe:
/// the `{A,C}` sub-plan already enforces `a≡c`, so `a=b` implies `b=c`.
fn connecting_condition_scalars(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    graph: &MultiJoinGraph,
    left_mask: u32,
    right_mask: u32,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarId>, crate::compiler::SqlCompileError> {
    let mut parts: Vec<ScalarId> = Vec::new();
    let mut class_covered = vec![false; graph.equi_classes.len()];
    for predicate in connecting_predicates(&graph.predicates, left_mask, right_mask) {
        match equi_columns(arena, predicate) {
            Some((left_col, right_col)) => {
                match class_index(&graph.equi_classes, left_col, right_col) {
                    Some(idx) if class_covered[idx] => {} // redundant equi for this class
                    Some(idx) => {
                        class_covered[idx] = true;
                        parts.push(predicate);
                    }
                    // An equi not tracked by any class (shouldn't happen, since
                    // classes are built from these same equis) — keep it.
                    None => parts.push(predicate),
                }
            }
            None => parts.push(predicate), // non-equi connecting predicate
        }
    }
    for (idx, class) in graph.equi_classes.iter().enumerate() {
        if class_covered[idx] {
            continue;
        }
        if let (Some(left_col), Some(right_col)) =
            (class.rep_in(left_mask), class.rep_in(right_mask))
        {
            parts.push(crate::optimizer::scalar::intern_scalar_operator(
                functions,
                arena,
                novarocks_scalar_types::OperatorFunction::Equal,
                [left_col, right_col],
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                control,
            )?);
        }
    }
    Ok(parts)
}

/// Index of the equivalence class containing either column of an equi predicate.
fn class_index(
    classes: &[super::EquiClass],
    left_col: ColumnId,
    right_col: ColumnId,
) -> Option<usize> {
    classes
        .iter()
        .position(|c| c.contains(left_col) || c.contains(right_col))
}

/// If `expr` is a `col = col` equi conjunct, return its two column ids.
fn equi_columns(arena: &ScalarArena, expr: ScalarId) -> Option<(ColumnId, ColumnId)> {
    if let ScalarNode::Nested(inner) = arena.node(expr) {
        return equi_columns(arena, *inner);
    }
    let (BinOp::Eq, [left, right]) =
        crate::common::binary_operator::scalar_comparison(arena, expr)?
    else {
        return None;
    };
    // Transitive substitution requires a stronger relation than IEEE equality.
    if ![left, right].into_iter().all(|operand| {
        crate::common::binary_operator::permits_equality_substitution(arena.value_type(operand))
    }) {
        return None;
    }
    Some((column_of(arena, left)?, column_of(arena, right)?))
}

/// The column id of a (possibly `Nested`-wrapped) bare `ColumnRef`, if any.
fn column_of(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(col) if *col != ColumnId::UNSET => Some(*col),
        ScalarNode::Nested(inner) => column_of(arena, *inner),
        _ => None,
    }
}

/// True if the predicate contains at least one `col = col` equi-join conjunct.
fn has_equijoin_predicate(arena: &ScalarArena, expr: ScalarId) -> bool {
    match arena.node(expr) {
        ScalarNode::Nested(inner) => has_equijoin_predicate(arena, *inner),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => has_equijoin_predicate(arena, *left) || has_equijoin_predicate(arena, *right),
        _ => equi_columns(arena, expr).is_some(),
    }
}

fn join_predicate_complexity(arena: &ScalarArena, condition: Option<ScalarId>) -> f64 {
    condition
        .map(|expr| bounded_predicate_complexity(count_predicate_conjuncts(arena, expr) as f64))
        .unwrap_or(1.0)
}

fn count_predicate_conjuncts(arena: &ScalarArena, expr: ScalarId) -> usize {
    match arena.node(expr) {
        ScalarNode::Nested(inner) => count_predicate_conjuncts(arena, *inner),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => count_predicate_conjuncts(arena, *left)
            .saturating_add(count_predicate_conjuncts(arena, *right)),
        _ => 1,
    }
}

fn bounded_predicate_complexity(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(1.0, REORDER_PREDICATE_COMPLEXITY_MAX)
    } else {
        1.0
    }
}

fn combine_and_scalar(
    arena: &mut ScalarArena,
    mut exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    assert!(!exprs.is_empty());
    let mut result = exprs.pop().unwrap();
    while let Some(left) = exprs.pop() {
        let nullable = arena.nullable(left) || arena.nullable(result);
        result = arena.intern_observed(
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left,
                right: result,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, nullable),
            control,
        )?;
    }
    Ok(result)
}

/// Deduplicate candidate trees by structural shape (debug form).
fn dedup_trees(trees: Vec<JoinTree>) -> Vec<JoinTree> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for tree in trees {
        if seen.insert(format!("{tree:?}")) {
            out.push(tree);
        }
    }
    out
}

/// Iterate all `k`-bit subsets of `universe` (Gosper's hack), ported verbatim.
struct SubsetIter {
    universe: u32,
    current: Option<u32>,
}

impl SubsetIter {
    fn new(universe: u32, k: u32) -> Self {
        Self {
            universe,
            current: smallest_k_subset(universe, k),
        }
    }
}

impl Iterator for SubsetIter {
    type Item = u32;
    fn next(&mut self) -> Option<u32> {
        let cur = self.current?;
        self.current = next_k_subset(cur, self.universe);
        Some(cur)
    }
}

fn smallest_k_subset(universe: u32, k: u32) -> Option<u32> {
    let bits = universe.count_ones();
    if k == 0 || k > bits {
        return None;
    }
    // The k lowest set bits of `universe`.
    let mut result = 0u32;
    let mut remaining = k;
    let mut u = universe;
    while remaining > 0 && u != 0 {
        let low = u.isolate_lowest_one();
        result |= low;
        u &= u - 1;
        remaining -= 1;
    }
    Some(result)
}

fn next_k_subset(current: u32, universe: u32) -> Option<u32> {
    // Walk submasks of `universe` ascending and return the next one with the
    // same popcount as `current`. `universe` has at most `MAX_MASK_ATOMS` bits
    // and SubsetIter is only used by DP (n <= MAX_DP_ATOMS), so this is cheap.
    let k = current.count_ones();
    let mut candidate = current;
    loop {
        candidate = next_submask(candidate, universe)?;
        if candidate.count_ones() == k {
            return Some(candidate);
        }
    }
}

/// Next submask of `universe` strictly greater than `current` (ascending),
/// or `None` when `current == universe`.
fn next_submask(current: u32, universe: u32) -> Option<u32> {
    if current == universe {
        return None;
    }
    // Add 1 within the universe's bit positions: ((current | ~universe) + 1) & universe.
    Some(((current | !universe).wrapping_add(1)) & universe)
}

#[cfg(test)]
mod tests;
