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

//! The inputs of one run of inner joins and the conditions between them.
//!
//! Cross-join elimination and join reordering both take their conditions from
//! here. A subset of the inputs therefore has the same rows however it was
//! joined, provided every input first applies its `input_conditions` and every
//! join applies the `split_conditions` of its two sides.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::hash_join_key::{comparison_key, hash_join_key_type_is_supported, is_safe_hash_key};
use super::logical_props::substitutable_columns;
use super::property::EquivalenceClasses;
use super::rewrite::rules::predicate_pushdown::deriver::binary_bool;
use super::scalar::{ScalarArena, ScalarId};
use super::scalar_expr;
use crate::column_id::ColumnId;
use crate::common::BinOp;
use crate::compiler::{SqlCompileError, SqlFunctionCatalog};
use novarocks_scalar_types::PureCompileControl;

/// A set of input positions. Elimination has no limit on the number of inputs;
/// enumeration fits its inputs into one word.
pub(crate) trait InputSet {
    fn has(&self, input: usize) -> bool;
}

impl InputSet for u64 {
    fn has(&self, input: usize) -> bool {
        self >> input & 1 == 1
    }
}

impl InputSet for BTreeSet<usize> {
    fn has(&self, input: usize) -> bool {
        self.contains(&input)
    }
}

/// How the condition of one inner join connects its two sides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinLink {
    /// At least one comparison can be a hash key without evaluating anything
    /// that may fail.
    SafeKey,
    /// Only an equality that may fail connects the sides. The written join can
    /// still use it as a key, a filter above the region cannot.
    FallibleKey,
    None,
}

struct Condition {
    expr: ScalarId,
    /// Positions of the inputs it reads, ascending and never empty.
    inputs: Vec<usize>,
    /// The actual operands of a term that cannot be reduced to a class.
    columns: HashSet<ColumnId>,
    /// The compared columns, smaller id first, if it is a replaceable equality.
    equates: Option<[ColumnId; 2]>,
}

pub(crate) struct JoinGraph {
    inputs: usize,
    owner: HashMap<ColumnId, usize>,
    /// Column references by id, to build derived equalities.
    columns: HashMap<ColumnId, ScalarId>,
    /// Members in ascending order with the input that produces each.
    classes: Vec<Vec<(ColumnId, usize)>>,
    /// Derived equalities by their ordered columns.
    equalities: HashMap<[ColumnId; 2], ScalarId>,
    neighbors: Vec<BTreeSet<usize>>,
    conditions: Vec<Condition>,
    top: Vec<ScalarId>,
}

/// Whether every term may leave its operator. One that may not makes that
/// operator a boundary, because the terms after it may rely on it.
pub(crate) fn conditions_can_move(arena: &ScalarArena, terms: &[ScalarId]) -> bool {
    terms.iter().all(|&term| {
        let effects = arena.effects(term);
        effects.is_deterministic()
            && !effects.has_internal_assertion
            && scalar_expr::collect_column_ids_strict(arena, term).is_some()
    })
}

pub(crate) fn join_link(
    arena: &ScalarArena,
    terms: &[ScalarId],
    left: &HashSet<ColumnId>,
    right: &HashSet<ColumnId>,
    control: &dyn PureCompileControl,
) -> Result<JoinLink, SqlCompileError> {
    let mut link = JoinLink::None;
    for &term in terms {
        if is_safe_hash_key(arena, term, left, right, control)? {
            return Ok(JoinLink::SafeKey);
        }
        if arena.effects(term).may_fail() && equates_sides(arena, term, left, right) {
            link = JoinLink::FallibleKey;
        }
    }
    Ok(link)
}

/// Whether a term is an edge between an input on the left and one on the right.
/// A key that reads several inputs of one side joins them but connects none.
pub(crate) fn connects(
    arena: &ScalarArena,
    terms: &[ScalarId],
    left: &[HashSet<ColumnId>],
    right: &[HashSet<ColumnId>],
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    for &term in terms {
        let Some(ids) = scalar_expr::collect_column_ids_strict(arena, term) else {
            continue;
        };
        let reads = |inputs: &'_ [HashSet<ColumnId>]| {
            let mut read =
                (0..inputs.len()).filter(|&i| ids.iter().any(|id| inputs[i].contains(id)));
            read.next().filter(|_| read.next().is_none())
        };
        if let (Some(a), Some(b)) = (reads(left), reads(right))
            && is_safe_hash_key(arena, term, &left[a], &right[b], control)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn equates_sides(
    arena: &ScalarArena,
    term: ScalarId,
    left: &HashSet<ColumnId>,
    right: &HashSet<ColumnId>,
) -> bool {
    let Some(key) = comparison_key(arena, term) else {
        return false;
    };
    let within = |expr, side: &HashSet<ColumnId>| {
        scalar_expr::collect_column_ids_strict(arena, expr)
            .is_some_and(|ids| !ids.is_empty() && ids.iter().all(|id| side.contains(id)))
    };
    within(key.left, left) && within(key.right, right)
        || within(key.left, right) && within(key.right, left)
}

impl JoinGraph {
    /// `terms` come from the region's filters and joins, bottom-up and from
    /// left to right, and passed `conditions_can_move`. `None` means that a
    /// term reads a column no input produces.
    pub(crate) fn new(
        arena: &ScalarArena,
        inputs: &[HashSet<ColumnId>],
        terms: &[ScalarId],
        control: &dyn PureCompileControl,
    ) -> Result<Option<Self>, SqlCompileError> {
        let owner: HashMap<_, _> = inputs
            .iter()
            .enumerate()
            .flat_map(|(input, columns)| columns.iter().map(move |&column| (column, input)))
            .collect();
        let mut graph = Self {
            inputs: inputs.len(),
            owner,
            columns: HashMap::new(),
            classes: Vec::new(),
            equalities: HashMap::new(),
            neighbors: vec![BTreeSet::new(); inputs.len()],
            conditions: Vec::new(),
            top: Vec::new(),
        };
        let mut classes = EquivalenceClasses::default();
        let mut constants = Vec::new();
        let mut delayed = Vec::new();
        for &term in terms {
            control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
            let Some(columns) = scalar_expr::collect_column_ids_strict(arena, term) else {
                return Ok(None);
            };
            let Some(reads) = graph.inputs_of(&columns) else {
                return Ok(None);
            };
            if arena.effects(term).may_fail() {
                delayed.push(term);
                continue;
            }
            if reads.is_empty() {
                constants.push(term);
                continue;
            }
            let equality = replaceable_equality(arena, term);
            if let Some([(a, left), (b, right)]) = equality {
                graph.columns.insert(a, left);
                graph.columns.insert(b, right);
                classes.merge_pair(a, b);
                if hash_join_key_type_is_supported(arena.data_type(left)) {
                    continue;
                }
            } else if let [a, b] = reads[..]
                && is_safe_hash_key(arena, term, &inputs[a], &inputs[b], control)?
            {
                graph.connect(a, b);
            }
            graph.conditions.push(Condition {
                expr: term,
                inputs: reads,
                columns,
                equates: equality.map(|[(a, _), (b, _)]| [a.min(b), a.max(b)]),
            });
        }
        graph.top = constants;
        graph.top.append(&mut delayed);
        // The order of the classes must not depend on how the query lists them.
        classes.normalize();
        graph.classes = classes
            .classes()
            .iter()
            .map(|class| {
                let mut members: Vec<_> = class.iter().map(|id| (id, graph.owner[&id])).collect();
                members.sort();
                members
            })
            .collect();
        graph.connect_classes(arena);
        Ok(Some(graph))
    }

    fn inputs_of(&self, columns: &HashSet<ColumnId>) -> Option<Vec<usize>> {
        let reads: Option<BTreeSet<usize>> = columns
            .iter()
            .map(|column| self.owner.get(column).copied())
            .collect();
        Some(reads?.into_iter().collect())
    }

    fn connect(&mut self, a: usize, b: usize) {
        self.neighbors[a].insert(b);
        self.neighbors[b].insert(a);
    }

    fn connect_classes(&mut self, arena: &ScalarArena) {
        for class in std::mem::take(&mut self.classes) {
            if hash_join_key_type_is_supported(arena.data_type(self.columns[&class[0].0])) {
                let inputs: BTreeSet<_> = class.iter().map(|&(_, input)| input).collect();
                for &a in &inputs {
                    for &b in inputs.range(a + 1..) {
                        self.connect(a, b);
                    }
                }
            }
            self.classes.push(class);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.inputs
    }

    pub(crate) fn neighbors(&self, input: usize) -> &BTreeSet<usize> {
        &self.neighbors[input]
    }

    /// Terms that stay above the region, in their order of evaluation.
    pub(crate) fn top(&self) -> &[ScalarId] {
        &self.top
    }

    /// Connected components, ordered by their first input. The inputs of each
    /// are in the order in which a left-deep join takes them: always the first
    /// written input that is adjacent to the ones before it.
    pub(crate) fn components(&self) -> Vec<Vec<usize>> {
        let mut seen = vec![false; self.inputs];
        let mut components = Vec::new();
        for first in 0..self.inputs {
            if seen[first] {
                continue;
            }
            let mut ready = BTreeSet::from([first]);
            let mut component = Vec::new();
            while let Some(input) = ready.pop_first() {
                seen[input] = true;
                component.push(input);
                ready.extend(self.neighbors[input].iter().filter(|next| !seen[**next]));
            }
            components.push(component);
        }
        components
    }

    /// Filters one input applies before it is joined. `guaranteed` holds the
    /// equalities its rows already satisfy. A filter it applied otherwise is
    /// for the caller to drop. `level` counts the projections that must run
    /// before a column exists. Every equality of a class names a column of the
    /// lowest level, so it can be checked as early as its other column allows.
    pub(crate) fn input_conditions(
        &mut self,
        catalog: &dyn SqlFunctionCatalog,
        arena: &mut ScalarArena,
        input: usize,
        guaranteed: &EquivalenceClasses,
        level: impl Fn(ColumnId) -> usize,
        control: &dyn PureCompileControl,
    ) -> Result<Vec<ScalarId>, SqlCompileError> {
        let mut pairs = Vec::new();
        for class in &self.classes {
            let mut proven = guaranteed.clone();
            let mut members: Vec<_> = class
                .iter()
                .filter(|(_, owner)| *owner == input)
                .map(|(id, _)| *id)
                .collect();
            members.sort_by_key(|&id| (level(id), id));
            let mut members = members.into_iter();
            let Some(first) = members.next() else {
                continue;
            };
            for member in members {
                let equal = proven
                    .class_containing(first)
                    .is_some_and(|class| class.contains(member));
                if !equal {
                    pairs.push([first.min(member), first.max(member)]);
                    proven.merge_pair(first, member);
                }
            }
        }
        self.conditions_with(catalog, arena, pairs, control, |condition| {
            condition.inputs == [input]
        })
    }

    // Classes are sorted by ColumnId. The same representative has to be
    // available however this side was assembled.
    fn representative(class: &[(ColumnId, usize)], side: &impl InputSet) -> Option<ColumnId> {
        class
            .iter()
            .find(|(_, input)| side.has(*input))
            .map(|&(id, _)| id)
    }

    /// Columns that a later split will read from this subset. Top filters and
    /// the region's result are handled separately, since they never move.
    pub(crate) fn crossing_columns(&self, side: u64) -> HashSet<ColumnId> {
        let mut needed = HashSet::new();
        for class in &self.classes {
            if class.iter().any(|&(_, input)| !side.has(input))
                && let Some(column) = Self::representative(class, &side)
            {
                needed.insert(column);
            }
        }
        for term in &self.conditions {
            if term.inputs.iter().any(|&input| !side.has(input)) {
                needed.extend(
                    term.columns
                        .iter()
                        .copied()
                        .filter(|column| side.has(self.owner[column])),
                );
            }
        }
        needed
    }

    /// Conditions of the join between two disjoint sets of inputs: one equality
    /// for every class with columns on both sides, then the terms whose inputs
    /// first meet here, in written order.
    pub(crate) fn split_conditions<S: InputSet>(
        &mut self,
        catalog: &dyn SqlFunctionCatalog,
        arena: &mut ScalarArena,
        left: &S,
        right: &S,
        control: &dyn PureCompileControl,
    ) -> Result<Vec<ScalarId>, SqlCompileError> {
        let pairs = self
            .classes
            .iter()
            .filter_map(|class| {
                let a = Self::representative(class, left)?;
                let b = Self::representative(class, right)?;
                Some([a.min(b), a.max(b)])
            })
            .collect();
        self.conditions_with(catalog, arena, pairs, control, |condition| {
            let within = |side: &S| condition.inputs.iter().all(|&input| side.has(input));
            let complete = condition
                .inputs
                .iter()
                .all(|&input| left.has(input) || right.has(input));
            complete && !within(left) && !within(right)
        })
    }

    /// The equalities of `pairs` and the terms that are due, without a term
    /// that repeats one of these equalities.
    fn conditions_with(
        &mut self,
        catalog: &dyn SqlFunctionCatalog,
        arena: &mut ScalarArena,
        pairs: Vec<[ColumnId; 2]>,
        control: &dyn PureCompileControl,
        due: impl Fn(&Condition) -> bool,
    ) -> Result<Vec<ScalarId>, SqlCompileError> {
        let mut out = Vec::new();
        for pair in &pairs {
            let equality = match self.equalities.get(pair) {
                Some(&known) => known,
                None => {
                    let [left, right] = pair.map(|id| self.columns[&id]);
                    let built = binary_bool(catalog, arena, left, BinOp::Eq, right, control)?;
                    self.equalities.insert(*pair, built);
                    built
                }
            };
            out.push(equality);
        }
        for condition in self.conditions.iter().filter(|condition| due(condition)) {
            let repeated = condition.equates.is_some_and(|pair| pairs.contains(&pair));
            if !repeated && !out.contains(&condition.expr) {
                out.push(condition.expr);
            }
        }
        Ok(out)
    }
}

/// The columns of an equality that lets one stand for the other, with their
/// references.
fn replaceable_equality(arena: &ScalarArena, term: ScalarId) -> Option<[(ColumnId, ScalarId); 2]> {
    let (BinOp::Eq, [left, right]) =
        crate::common::binary_operator::scalar_comparison(arena, term)?
    else {
        return None;
    };
    let (a, b) = substitutable_columns(arena, left, right)?;
    (a != b).then_some([(a, left), (b, right)])
}

#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
mod tests;
