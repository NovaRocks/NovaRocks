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

//! The one-shot in-memo join-reorder pass.
//!
//! Walks the memo, finds inner/cross join-chain roots, and for each chain larger
//! than the exhaustive threshold injects multiple candidate orders (LeftDeep +
//! DP + Greedy-TopK) as alternative expressions in the chain's group, for the
//! cost search to choose. Faithful to StarRocks `ReorderJoinRule.transform` +
//! `Memo.copyIn` (a single imperative pass, not a fixpoint rule). Invoked from
//! `optimize()` after `derive_group_statistics`.

use std::collections::HashSet;

use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use crate::compiler::SqlCompileError;

use crate::common::JoinKind;
use crate::optimizer::memo::{GroupId, JoinTree, MExpr, Memo};
use crate::optimizer::operator::{LogicalJoinOp, Operator};
use crate::optimizer::statistics::Confidence;
use crate::optimizer::stats::copy_in_join_tree;
use crate::optimizer::stats_input::OptimizerStatsInput;

use super::{ReorderCaps, enumerate_orders, flatten_join_chain};

/// Knobs for the reorder pass, mirroring StarRocks session variables. Defaults
/// match StarRocks (`SessionVariable`); Phase 5 threads these from
/// `OptimizerOptions`/`SessionOptimizerSettings`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReorderOptions {
    pub(crate) enable_dp: bool,
    pub(crate) enable_greedy: bool,
    /// Master gate: chains larger than this are not reordered.
    pub(crate) max_reorder_node: usize,
    /// Chains this size or smaller are left to `JoinAssociativity` (D2/M3).
    pub(crate) max_reorder_node_use_exhaustive: usize,
    pub(crate) max_reorder_node_use_dp: usize,
    pub(crate) max_reorder_node_use_greedy: usize,
    pub(crate) topk: usize,
}

impl Default for ReorderOptions {
    fn default() -> Self {
        Self {
            enable_dp: true,
            enable_greedy: true,
            max_reorder_node: 50,
            max_reorder_node_use_exhaustive: 4,
            max_reorder_node_use_dp: 10,
            max_reorder_node_use_greedy: 16,
            topk: 10,
        }
    }
}

impl ReorderOptions {
    fn caps(&self) -> ReorderCaps {
        ReorderCaps {
            enable_dp: self.enable_dp,
            max_dp: self.max_reorder_node_use_dp,
            enable_greedy: self.enable_greedy,
            max_greedy: self.max_reorder_node_use_greedy,
            topk: self.topk,
        }
    }
}

/// Inject multi-candidate join orders into every reorderable inner/cross chain.
/// The pass owns one counter for its traversals; it observes the caller's
/// existing policy rather than introducing a separate work or memory allowance.
pub(crate) fn run_multi_join_reorder(
    memo: &mut Memo,
    opts: &ReorderOptions,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    // Snapshot the chain roots before injecting, so the new alternative groups
    // (appended at higher indices) are not themselves reprocessed.
    for root in find_chain_roots(memo, &mut work, control)? {
        work.step()?;
        reorder_chain(memo, root, opts, stats_input, &mut work, control)?;
    }
    work.finish()?;
    Ok(())
}

// Flattening, order enumeration, operator debug formatting, and memo insertion
// remain opaque owner operations. Before/after observations do not prove that
// their internal traversals are cooperative.
fn observe_opaque<T>(
    work: &mut CompileCheckpoints<'_>,
    control: &dyn PureCompileControl,
    operation: impl FnOnce() -> T,
) -> Result<T, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    let value = operation();
    control.checkpoint(CompilePhase::Validate, 0)?;
    work.step()?;
    Ok(value)
}

fn reorder_chain(
    memo: &mut Memo,
    root: GroupId,
    opts: &ReorderOptions,
    stats_input: &OptimizerStatsInput,
    work: &mut CompileCheckpoints<'_>,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let Some(graph) = observe_opaque(work, control, || flatten_join_chain(memo, root, control))??
    else {
        return Ok(());
    };
    let n = graph.atom_count();
    // Small chains stay with JoinAssociativity; oversized chains are skipped.
    if n <= opts.max_reorder_node_use_exhaustive || n > opts.max_reorder_node {
        return Ok(());
    }
    // This chain is reorder-owned: record its join groups so explore's
    // JoinAssociativity skips them and does not re-enumerate the orders we are
    // about to inject (D2: reorder/associativity mutual exclusion).
    for &group in &graph.chain_join_groups {
        work.step()?;
        memo.reorder_owned_groups.insert(group);
    }
    // Degrade to LeftDeep-only when base statistics are unknown (StarRocks
    // `Utils.hasUnknownColumnsStats`). Preserve the original short circuit.
    let mut caps = opts.caps();
    for stats in &graph.atom_stats {
        work.step()?;
        if stats.row_count_confidence == Confidence::Fallback {
            caps.enable_dp = false;
            caps.enable_greedy = false;
            break;
        }
    }
    let functions = memo.function_catalog().snapshot();
    let candidates = observe_opaque(work, control, || {
        enumerate_orders(functions.as_ref(), &graph, caps, &mut memo.scalars, control)
    })??;
    for tree in candidates {
        work.step()?;
        inject_candidate(memo, root, tree, stats_input, work, control)?;
    }
    Ok(())
}

/// Materialize a candidate order's sub-trees into the memo and add its root join
/// as an alternative expression in the chain-root group (deduplicated).
fn inject_candidate(
    memo: &mut Memo,
    root: GroupId,
    tree: JoinTree,
    stats_input: &OptimizerStatsInput,
    work: &mut CompileCheckpoints<'_>,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let JoinTree::Join { left, right, op } = tree else {
        return Ok(()); // a reorder candidate over >= 2 atoms is always a join
    };
    let left_id = copy_in_join_tree(memo, &left, stats_input, control)?;
    let right_id = copy_in_join_tree(memo, &right, stats_input, control)?;
    let new_op = Operator::LogicalJoin(op);
    let children = vec![left_id, right_id];
    for expression in &memo.groups[root].logical_exprs {
        work.step()?;
        // Candidate roots always have exactly two ordered children. A different
        // arity cannot match, so no unbounded vector comparison is needed here.
        if expression.children.len() == children.len()
            && expression.children == children
            && observe_opaque(work, control, || {
                format!("{:?}", expression.op) == format!("{new_op:?}")
            })?
        {
            return Ok(());
        }
    }
    let id = crate::optimizer::next_expr_id_observed(memo, work)?;
    observe_opaque(work, control, || {
        memo.add_expr_to_group(
            root,
            MExpr {
                id,
                op: new_op,
                children,
            },
        );
    })?;
    Ok(())
}

/// Chain roots: inner/cross join groups that are not themselves the inner/cross
/// join child of another inner/cross join. Each maximal chain is reordered once;
/// chains nested under non-join atoms (e.g. under an aggregate) are still found
/// because their root is not a join's child.
fn find_chain_roots(
    memo: &Memo,
    work: &mut CompileCheckpoints<'_>,
    _control: &dyn PureCompileControl,
) -> Result<Vec<GroupId>, SqlCompileError> {
    let mut mid_chain: HashSet<GroupId> = HashSet::new();
    for group in &memo.groups {
        work.step()?;
        if let Some(expr) = group.logical_exprs.first()
            && is_inner_cross_join_op(&expr.op)
        {
            for &child in &expr.children {
                work.step()?;
                if child_is_inner_cross_join(memo, child) {
                    mid_chain.insert(child);
                }
            }
        }
    }
    let mut roots = Vec::new();
    for (group_id, group) in memo.groups.iter().enumerate() {
        work.step()?;
        if !mid_chain.contains(&group_id)
            && group
                .logical_exprs
                .first()
                .is_some_and(|e| is_inner_cross_join_op(&e.op))
        {
            roots.push(group_id);
        }
    }
    Ok(roots)
}

fn is_inner_cross_join_op(op: &Operator) -> bool {
    matches!(
        op,
        Operator::LogicalJoin(LogicalJoinOp { join_type, .. })
            if matches!(join_type, JoinKind::Inner | JoinKind::Cross)
    )
}

fn child_is_inner_cross_join(memo: &Memo, group: GroupId) -> bool {
    memo.groups
        .get(group)
        .and_then(|g| g.logical_exprs.first())
        .is_some_and(|e| is_inner_cross_join_op(&e.op))
}

#[cfg(test)]
mod tests;
