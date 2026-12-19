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

//! Eager Memo-side Binder over a declarative [`Pattern`] (G5 A2).
//!
//! The Binder enumerates ALL matches of a `Pattern` rooted at a specific
//! logical expression `(group_id, expr_index)` in the memo. The memo is a
//! "group → multiple equivalent logical exprs → group" graph: a group holds
//! several equivalent `MExpr`s, and each `MExpr` references its children by
//! `GroupId`.
//!
//! ## Enumeration model (the byte-identity contract)
//!
//! - **Eager**: [`bind`] returns every matching [`Binding`] in one shot.
//! - **`Leaf` / `MultiLeaf` never enumerate child-group alternatives.** They
//!   only CAPTURE the child group id(s); the binder does not descend into a
//!   leaf's group. This is the fanout cap — only interior `Op` pattern nodes
//!   iterate a child group's `logical_exprs`.
//! - **`MultiLeaf`** is a variable-arity trailing tail: an `Op` whose last
//!   child-pattern is `MultiLeaf` matches an expr with `>= fixed_children` and
//!   the bound node records ALL of the expr's children groups (the fixed
//!   prefix plus the tail). `MultiLeaf` is only valid as the single trailing
//!   child-pattern.
//! - **Order**: interior `Op` nodes are recorded in DFS pre-order (root =
//!   index 0). Within a child group, alternatives are enumerated in
//!   `logical_exprs` insertion order. Across multiple interior-`Op` children
//!   the binder takes the cartesian product, with the deepest/rightmost
//!   position varying fastest. This order is deterministic and
//!   insertion-order-faithful.
//! - **`Op` matches KIND only** (`op_kind(&expr.op) == Some(kind)`); field
//!   predicates live in the rule's `apply_bound`. Arity must match exactly
//!   unless the last child-pattern is `MultiLeaf`.
//! - A `Leaf`/`MultiLeaf` ROOT yields one binding capturing the root expr
//!   (with no interior nodes) — this is the default-shim path; only an `Op`
//!   root enumerates structure.
//!
//! ## `op_equal` and group-mint interleaving (I2 invariant)
//!
//! `op_equal` (used by Cascades dedup / plan output) compares `&Operator`
//! values via their `Debug` representation. It never sees `MExpr.id` — the
//! binder's group-mint interleaving (which perturbs ids) therefore cannot
//! affect golden outputs or dedup decisions. This is structurally guaranteed:
//! `op_equal` takes `&Operator`, not `&MExpr`.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::compiler::SqlCompileError;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::Operator;
use crate::optimizer::pattern::{Pattern, op_kind};

/// Process-global counter: incremented once each time [`bind`] truncates
/// results at [`MAX_BINDINGS_PER_PATTERN`].  Used for observability and tests.
static BINDER_TRUNCATED: AtomicU64 = AtomicU64::new(0);

/// Returns the number of times [`bind`] has hit the `MAX_BINDINGS_PER_PATTERN`
/// cap since the last call, and resets the counter to zero.
///
/// Intended for tests and observability tooling only.
#[allow(dead_code)] // used by tests / future tasks
pub(crate) fn take_truncation_count() -> u64 {
    BINDER_TRUNCATED.swap(0, Ordering::Relaxed)
}

/// Upper bound on the number of bindings a single `bind` call collects. Once
/// reached the binder stops collecting and increments [`BINDER_TRUNCATED`].
pub(crate) const MAX_BINDINGS_PER_PATTERN: usize = 1024;

// The extra real tuple certifies that the existing root-output cap truncates.
// For valid finite Memo/Pattern inputs, matching is ordered concatenation and
// cartesian product without cross-child filters. Their first N tuples depend
// only on the first N tuples of each operand. Later required children must
// still match: an empty operand annihilates even an already-full prefix.
// This bounds tuple multiplicity, not tuple bytes, pattern depth or host memory.
const MAX_INTERMEDIATE_BINDINGS: usize = MAX_BINDINGS_PER_PATTERN + 1;

/// One bound interior `Op` node: the concrete memo expression it matched plus
/// the group ids of all the children that expression references (the full set,
/// including any `MultiLeaf` tail).
#[derive(Clone, Debug)]
struct BoundNode {
    /// Group holding the matched expression.
    group: GroupId,
    /// Index of the matched expression within `group.logical_exprs`.
    expr_index: usize,
    /// Child group ids of the matched expression, in order.
    children: Vec<GroupId>,
}

/// A single complete match of a [`Pattern`] over the memo.
///
/// Interior `Op` pattern nodes are stored in a DFS pre-order `Vec`; the root
/// is index 0. `Leaf`/`MultiLeaf` positions are NOT interior nodes — their
/// captured child groups appear in the parent interior node's `children`.
#[derive(Clone, Debug)]
pub(crate) struct Binding {
    /// `(group_id, expr_index)` of the root expression this binding matched.
    pub root: (GroupId, usize),
    /// Interior `Op` nodes in DFS pre-order; `interiors[0]` is the root.
    interiors: Vec<BoundNode>,
}

impl Binding {
    /// The root memo expression of this binding.
    pub fn root_mexpr<'m>(&self, memo: &'m Memo) -> &'m MExpr {
        let (group, idx) = self.root;
        &memo.groups[group].logical_exprs[idx]
    }

    /// The operator of the `i`-th interior `Op` node (DFS pre-order; 0 = root).
    pub fn op<'m>(&self, memo: &'m Memo, i: usize) -> &'m Operator {
        let node = &self.interiors[i];
        &memo.groups[node.group].logical_exprs[node.expr_index].op
    }

    /// The child groups of the `i`-th interior `Op` node (DFS pre-order;
    /// 0 = root), including any `MultiLeaf` tail groups.
    pub fn children(&self, i: usize) -> &[GroupId] {
        &self.interiors[i].children
    }
}

/// Enumerate every match of `pattern` rooted at the logical expression
/// `(group_id, expr_index)`. Returns all bindings, capped at
/// [`MAX_BINDINGS_PER_PATTERN`].
pub(crate) fn bind(
    pattern: &Pattern,
    memo: &Memo,
    group_id: GroupId,
    expr_index: usize,
    control: &dyn PureCompileControl,
) -> Result<Vec<Binding>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let (bindings, truncated) = bind_observed(pattern, memo, group_id, expr_index, &mut work)?;
    work.finish()?;
    if truncated {
        BINDER_TRUNCATED.fetch_add(1, Ordering::Relaxed);
    }
    Ok(bindings)
}

fn bind_observed(
    pattern: &Pattern,
    memo: &Memo,
    group_id: GroupId,
    expr_index: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(Vec<Binding>, bool), SqlCompileError> {
    // A `Leaf`/`MultiLeaf` ROOT yields exactly one binding that captures the
    // root expr with no interior nodes. This is the default-shim path: the
    // default `Rule::pattern()` is `Pattern::Leaf`, and `apply_bound` only
    // reads `root_mexpr` (never `op`/`children`), so an empty `interiors` is
    // sufficient. Returning an empty `Vec` here would silently disable every
    // un-migrated rule.
    let kind = match pattern {
        Pattern::Op { kind, .. } => *kind,
        Pattern::Leaf | Pattern::MultiLeaf => {
            let bindings = match memo
                .groups
                .get(group_id)
                .and_then(|g| g.logical_exprs.get(expr_index))
            {
                Some(_) => vec![Binding {
                    root: (group_id, expr_index),
                    interiors: Vec::new(),
                }],
                None => Vec::new(),
            };
            work.step()?;
            return Ok((bindings, false));
        }
    };

    let group = match memo.groups.get(group_id) {
        Some(g) => g,
        None => return Ok((Vec::new(), false)),
    };
    let expr = match group.logical_exprs.get(expr_index) {
        Some(e) => e,
        None => return Ok((Vec::new(), false)),
    };
    work.step()?;
    if op_kind(&expr.op) != Some(kind) {
        return Ok((Vec::new(), false));
    }

    // Match the root expr against the pattern, producing the DFS-preorder list
    // of interior `BoundNode`s for every combination of child alternatives.
    let mut out = Vec::new();
    let mut truncated = false;
    for interiors in match_expr(pattern, memo, group_id, expr_index, work)? {
        work.step()?;
        if out.len() >= MAX_BINDINGS_PER_PATTERN {
            truncated = true;
            break;
        }
        out.push(Binding {
            root: (group_id, expr_index),
            interiors,
        });
    }
    out.truncate(MAX_BINDINGS_PER_PATTERN);
    Ok((out, truncated))
}

/// Match an `Op` pattern against the expression at `(group_id, expr_index)`,
/// returning, for every combination of interior-child alternatives, the
/// DFS-preorder list of `BoundNode`s (this node first, then its interior
/// descendants left-to-right).
///
/// Precondition: `pattern` is `Pattern::Op` and the target expr's kind already
/// matches (verified by the caller / recursive child loop).
fn match_expr(
    pattern: &Pattern,
    memo: &Memo,
    group_id: GroupId,
    expr_index: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<Vec<BoundNode>>, SqlCompileError> {
    work.step()?;
    let child_patterns = match pattern {
        Pattern::Op { children, .. } => children,
        // Unreachable: only `Op` patterns reach here.
        Pattern::Leaf | Pattern::MultiLeaf => return Ok(Vec::new()),
    };
    let expr = &memo.groups[group_id].logical_exprs[expr_index];
    let expr_children = &expr.children;

    // Arity check. The last child-pattern may be `MultiLeaf`, which absorbs a
    // variable-arity trailing tail.
    let has_multileaf_tail = matches!(child_patterns.last(), Some(Pattern::MultiLeaf));
    if has_multileaf_tail {
        // `fixed` = child-patterns before the trailing MultiLeaf. The expr must
        // have at least that many children; the MultiLeaf captures the rest.
        let fixed = child_patterns.len() - 1;
        if expr_children.len() < fixed {
            return Ok(Vec::new());
        }
    } else if expr_children.len() != child_patterns.len() {
        return Ok(Vec::new());
    }

    // This node binds the expr and records ALL of its children groups (fixed
    // prefix plus any MultiLeaf tail).
    let mut captured_children = Vec::new();
    for &child in expr_children {
        captured_children.push(child);
        work.step()?;
    }
    let this_node = BoundNode {
        group: group_id,
        expr_index,
        children: captured_children,
    };

    // Recurse only into child positions that are themselves interior `Op`
    // patterns. Leaf/MultiLeaf positions capture without descending, so they
    // contribute nothing to enumeration. For each such interior child position,
    // enumerate that child group's logical exprs (in insertion order) and, for
    // each kind-matching alternative, its sub-bindings.
    let mut interior_child_results: Vec<Vec<Vec<BoundNode>>> = Vec::new();
    for (pos, child_pat) in child_patterns.iter().enumerate() {
        work.step()?;
        let child_kind = match child_pat {
            Pattern::Op { kind, .. } => *kind,
            // Leaf / MultiLeaf: non-enumerating capture, no descent.
            Pattern::Leaf | Pattern::MultiLeaf => continue,
        };
        let child_group = expr_children[pos];
        let mut alts: Vec<Vec<BoundNode>> = Vec::new();
        // Enumerate alternatives in `logical_exprs` insertion order.
        'alternatives: for (cidx, cexpr) in
            memo.groups[child_group].logical_exprs.iter().enumerate()
        {
            work.step()?;
            if op_kind(&cexpr.op) != Some(child_kind) {
                continue;
            }
            for sub in match_expr(child_pat, memo, child_group, cidx, work)? {
                alts.push(sub);
                work.step()?;
                if alts.len() == MAX_INTERMEDIATE_BINDINGS {
                    // Only this child's alternative enumeration is complete.
                    // Every remaining required child is still checked below.
                    break 'alternatives;
                }
            }
        }
        // A required interior child position with zero matching alternatives
        // means this node has no binding at all.
        if alts.is_empty() {
            return Ok(Vec::new());
        }
        interior_child_results.push(alts);
    }

    // Cartesian product across the interior child positions. DFS pre-order:
    // this node first, then each interior child's sub-bindings left-to-right.
    // The product is built so that the LAST (deepest/rightmost) interior child
    // varies fastest, preserving the insertion-order contract.
    let mut combos: Vec<Vec<BoundNode>> = vec![vec![this_node]];
    for alts in &interior_child_results {
        work.step()?;
        // Grow only as combinations are visited; do not reserve the entire
        // cartesian product before the caller can observe its work. Retain
        // only the same ordered prefix needed by the existing root-output cap;
        // variable-sized tuples still require independent host memory policy.
        let mut next: Vec<Vec<BoundNode>> = Vec::new();
        'prefixes: for prefix in &combos {
            work.step()?;
            for alt in alts {
                let mut combined = Vec::new();
                append_nodes_observed(&mut combined, prefix, work)?;
                append_nodes_observed(&mut combined, alt, work)?;
                next.push(combined);
                work.step()?;
                if next.len() == MAX_INTERMEDIATE_BINDINGS {
                    break 'prefixes;
                }
            }
        }
        combos = next;
    }
    Ok(combos)
}

fn append_nodes_observed(
    output: &mut Vec<BoundNode>,
    nodes: &[BoundNode],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    for node in nodes {
        let mut children = Vec::new();
        for &child in &node.children {
            children.push(child);
            work.step()?;
        }
        output.push(BoundNode {
            group: node.group,
            expr_index: node.expr_index,
            children,
        });
        work.step()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
