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
//! Runs of inner joins and the existence tests that may move among them.

use std::collections::{HashMap, HashSet};

use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl};

use super::{RegionOutcome, dependencies};
use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::join_graph::{conditions_can_move, connects};
use crate::optimizer::join_projection::{self, Layer, Renames, split_layers};
use crate::optimizer::memo::{GroupId, LogicalProperties, Memo};
use crate::optimizer::operator::{LogicalJoinOp, Operator};
use crate::optimizer::scalar::ScalarId;
use crate::optimizer::scalar_expr;
use crate::optimizer::statistics::GroundedRows;

pub(super) struct Region {
    pub root: GroupId,
    /// One or two ways to take the joins below the root apart.
    pub partitions: Vec<Partition>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionKind {
    /// Looks through the projections between the joins.
    Crossing,
    /// Every projection starts an input. An edge that only exists between a
    /// view and another table keeps the region together here.
    AsWritten,
}

/// All expressions read the columns below the crossed projections.
pub(super) struct Partition {
    pub kind: PartitionKind,
    /// In written order.
    pub inputs: Vec<Input>,
    /// Inner join and filter terms, bottom-up and from left to right.
    pub terms: Vec<ScalarId>,
    /// Each entry tests a single right input. Its condition stays out of
    /// the ordinary join graph, even when it is just a column equality.
    pub matches: Vec<MatchEdge>,
    /// The columns of the root's rows, each with the column it stands for.
    pub outputs: Vec<(ColumnId, ColumnId)>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct MatchEdge {
    pub kind: JoinKind,
    /// The position of this occurrence of the entire right subtree.
    pub right: usize,
    /// Includes preceding tests when the condition may fail. Such tests
    /// have already dropped their right columns when this one runs.
    pub required_left: u64,
    pub condition: Option<ScalarId>,
    pub referenced_columns: HashSet<ColumnId>,
}

#[derive(PartialEq)]
pub(super) struct Input {
    pub group: GroupId,
    /// Columns that projections above the group compute from it, bottom-up.
    pub layers: Vec<Layer>,
}

impl Input {
    /// Every column a condition may read from this input.
    pub(super) fn columns(&self, memo: &Memo) -> HashSet<ColumnId> {
        let mut columns = output_ids(memo, self.group);
        let computed = self.layers.iter().flatten();
        columns.extend(computed.map(|item| item.output_column_id));
        columns
    }
}

impl Partition {
    /// Why this partition cannot be enumerated.
    pub(super) fn obstacle(&self, memo: &Memo) -> Option<RegionOutcome> {
        if self.inputs.len() < 3 {
            return Some(RegionOutcome::TooFewInputs);
        }
        self.inputs
            .iter()
            .any(|input| props(memo, input.group).grounded_rows == GroundedRows::MissingBase)
            .then_some(RegionOutcome::MissingBaseRows)
    }

    fn same_inputs(&self, other: &Self) -> bool {
        self.inputs == other.inputs
            && self.terms == other.terms
            && self.matches == other.matches
            && self.outputs == other.outputs
    }
}

pub(super) fn props(memo: &Memo, group: GroupId) -> &LogicalProperties {
    memo.groups[group]
        .logical_props
        .as_ref()
        .expect("groups have properties before a region uses them")
}

pub(super) fn output_ids(memo: &Memo, group: GroupId) -> HashSet<ColumnId> {
    memo.groups[group]
        .logical_props
        .iter()
        .flat_map(|props| props.output_columns.iter().map(|column| column.column_id))
        .collect()
}

/// Regions by root. The inputs of a region start regions of their own.
pub(super) fn find_regions(
    memo: &mut Memo,
    root: GroupId,
    max_reordered_joins: usize,
    kinds: &[PartitionKind],
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<HashMap<GroupId, Region>, SqlCompileError> {
    find_regions_with_matches(memo, root, max_reordered_joins, kinds, false, control, work)
}

pub(super) fn find_regions_with_matches(
    memo: &mut Memo,
    root: GroupId,
    max_reordered_joins: usize,
    kinds: &[PartitionKind],
    include_matches: bool,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<HashMap<GroupId, Region>, SqlCompileError> {
    let mut regions = HashMap::new();
    let mut seen = HashSet::from([root]);
    let mut pending = vec![root];
    while let Some(group) = pending.pop() {
        work.step()?;
        let mut partitions: Vec<Partition> = Vec::new();
        for &kind in kinds {
            if let Some((found, joins)) = partition(
                memo,
                group,
                max_reordered_joins,
                kind,
                include_matches,
                control,
                work,
            )? {
                memo.reordered_joins.extend(joins);
                partitions.retain(|other| !other.same_inputs(&found));
                partitions.push(found);
            }
        }
        let next = next_groups(memo, group, &partitions);
        if !partitions.is_empty() {
            let root = group;
            regions.insert(root, Region { root, partitions });
        }
        pending.extend(next.into_iter().filter(|&group| seen.insert(group)));
    }
    Ok(regions)
}

/// Where to look for further regions.
fn next_groups(memo: &Memo, root: GroupId, partitions: &[Partition]) -> Vec<GroupId> {
    if partitions.is_empty() {
        return dependencies(memo, root);
    }
    let obstacles: Vec<_> = partitions.iter().map(|part| part.obstacle(memo)).collect();
    if obstacles.iter().all(Option::is_some)
        && obstacles.contains(&Some(RegionOutcome::MissingBaseRows))
    {
        // Perhaps only one input lacks its rows. Either side of the topmost join
        // can still be a region. The filters above it would find it again.
        let mut group = root;
        loop {
            let expr = &memo.groups[group].logical_exprs[0];
            if !matches!(expr.op, Operator::LogicalFilter(_)) {
                return expr.children.clone();
            }
            group = expr.children[0];
        }
    }
    let inputs = partitions.iter().flat_map(|part| &part.inputs);
    inputs.map(|input| input.group).collect()
}

/// One way to take a region apart, with the groups of the joins it opened.
fn partition(
    memo: &mut Memo,
    root: GroupId,
    max_reordered_joins: usize,
    kind: PartitionKind,
    include_matches: bool,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<(Partition, Vec<GroupId>)>, SqlCompileError> {
    let mut finder = Finder {
        memo,
        kind,
        include_matches,
        control,
        work,
        inputs: Vec::new(),
        terms: Vec::new(),
        matches: Vec::new(),
        renames: Renames::default(),
        joins: Vec::new(),
    };
    if !finder.expand(root, &[], max_reordered_joins + 1, Path::default())? {
        return Ok(None);
    }
    let Finder {
        mut inputs,
        mut terms,
        mut matches,
        renames,
        joins,
        ..
    } = finder;
    let layers = inputs.iter_mut().flat_map(|input| &mut input.layers);
    let computed = layers.flatten().map(|item| &mut item.expr);
    let conditions = matches
        .iter_mut()
        .filter_map(|edge| edge.condition.as_mut());
    for expr in computed.chain(&mut terms).chain(conditions) {
        *expr = renames.restore(&mut memo.scalars, *expr, control)?;
    }
    let outputs = props(memo, root)
        .output_columns
        .iter()
        .map(|column| {
            (
                column.column_id,
                renames.base(&memo.scalars, column.column_id),
            )
        })
        .collect();
    let partition = Partition {
        kind,
        inputs,
        terms,
        matches,
        outputs,
    };
    Ok(Some((partition, joins)))
}

struct Finder<'a, 'c> {
    memo: &'a Memo,
    kind: PartitionKind,
    include_matches: bool,
    control: &'a dyn PureCompileControl,
    work: &'a mut CompileCheckpoints<'c>,
    inputs: Vec<Input>,
    terms: Vec<ScalarId>,
    matches: Vec<MatchEdge>,
    renames: Renames,
    joins: Vec<GroupId>,
}

#[derive(Clone, Copy, Default)]
struct Path {
    /// The nearest join above any projections we are about to cross.
    parent: Option<JoinKind>,
    /// A test above this subtree may fail on rows the subtree would drop.
    before_fallible_match: bool,
}

impl Finder<'_, '_> {
    /// The limit follows Trino's `flattenNode`: the left side leaves room for
    /// at least one more input on the right.
    fn flatten(
        &mut self,
        group: GroupId,
        layers: Vec<Layer>,
        limit: usize,
        path: Path,
    ) -> Result<(), SqlCompileError> {
        if self.inputs.len() + 2 > limit || !self.expand(group, &layers, limit, path)? {
            self.inputs.push(Input { group, layers });
        }
        Ok(())
    }

    /// Replace a join and what is directly above it by the join's inputs.
    /// `layers` are computed above the group. Nothing changes on failure.
    fn expand(
        &mut self,
        group: GroupId,
        layers: &[Layer],
        limit: usize,
        path: Path,
    ) -> Result<bool, SqlCompileError> {
        let (inputs, terms, renames) = (self.inputs.len(), self.terms.len(), self.renames.len());
        let (joins, matches) = (self.joins.len(), self.matches.len());
        let expanded = self.try_expand(group, layers, limit, path)?;
        if !expanded {
            self.inputs.truncate(inputs);
            self.terms.truncate(terms);
            self.renames.truncate(renames);
            self.joins.truncate(joins);
            self.matches.truncate(matches);
        }
        Ok(expanded)
    }

    fn try_expand(
        &mut self,
        mut group: GroupId,
        layers: &[Layer],
        limit: usize,
        path: Path,
    ) -> Result<bool, SqlCompileError> {
        let memo = self.memo;
        let arena = &memo.scalars;
        // From the top down to a join.
        let mut filters = Vec::new();
        let mut chain = Vec::new();
        let (join, children) = loop {
            self.work.step()?;
            let Some(expr) = memo.groups[group].logical_exprs.first() else {
                return Ok(false);
            };
            match &expr.op {
                Operator::LogicalFilter(filter) => filters.push(filter.predicate),
                Operator::LogicalProject(project)
                    if path.parent.is_some() && self.kind == PartitionKind::Crossing =>
                {
                    let below = output_ids(memo, expr.children[0]);
                    let Some(crossing) = join_projection::cross(arena, &project.items, &below)
                    else {
                        return Ok(false);
                    };
                    self.renames.add(&crossing);
                    if !crossing.computed.is_empty() {
                        chain.push(crossing.computed);
                    }
                }
                Operator::LogicalJoin(join) => break (join, &expr.children),
                _ => return Ok(false),
            }
            group = expr.children[0];
        };
        // Only inner joins contribute ON terms. A test needs the entire
        // original condition to be true for one and the same right row.
        let mut own = Vec::new();
        match join.join_type {
            JoinKind::Inner => {
                let Some(condition) = join.condition else {
                    return Ok(false);
                };
                scalar_expr::split_conjuncts(arena, condition, &mut own);
            }
            JoinKind::LeftSemi | JoinKind::LeftAnti
                if self.include_matches
                    && conditions_can_move(arena, join.condition.as_slice()) => {}
            _ => return Ok(false),
        }
        let keys = own.len();
        for &filter in filters.iter().rev() {
            scalar_expr::split_conjuncts(arena, filter, &mut own);
        }
        if !conditions_can_move(arena, &own) {
            return Ok(false);
        }
        // JoinGraph sends constants and fallible terms to the top. The
        // original filter or inner join must finish before a fallible test.
        if path.before_fallible_match
            && own.iter().any(|&term| {
                arena.effects(term).may_fail()
                    || scalar_expr::collect_column_ids(arena, term).is_empty()
            })
        {
            return Ok(false);
        }
        // Only a projection between two inner joins has permission to
        // evaluate fallible expressions on additional rows (ADR-0393).
        if matches!(path.parent, Some(JoinKind::LeftSemi | JoinKind::LeftAnti))
            && chain
                .iter()
                .flatten()
                .any(|item| arena.effects(item.expr).may_fail())
        {
            return Ok(false);
        }
        let (left, right) = (children[0], children[1]);
        let layers: Vec<_> = chain
            .into_iter()
            .rev()
            .chain(layers.iter().cloned())
            .collect();
        let path = Path {
            parent: Some(join.join_type),
            ..path
        };
        if join.join_type == JoinKind::Inner {
            if !self.expand_inner(left, right, &own[..keys], layers, limit, path)? {
                return Ok(false);
            }
        } else if !self.expand_match(join, left, right, layers, limit, path)? {
            return Ok(false);
        }
        self.terms.append(&mut own);
        self.joins.push(group);
        Ok(true)
    }

    fn expand_inner(
        &mut self,
        left: GroupId,
        right: GroupId,
        keys: &[ScalarId],
        layers: Vec<Layer>,
        limit: usize,
        path: Path,
    ) -> Result<bool, SqlCompileError> {
        let memo = self.memo;
        let arena = &memo.scalars;
        let [left_layers, right_layers] = if layers.is_empty() {
            Default::default()
        } else {
            let columns = [left, right].map(|side| output_ids(memo, side));
            match split_layers(arena, layers, &self.renames, &columns[0], &columns[1]) {
                Some(split) => split,
                None => return Ok(false),
            }
        };
        let start = self.inputs.len();
        self.flatten(left, left_layers, limit - 1, path)?;
        let middle = self.inputs.len();
        self.flatten(right, right_layers, limit, path)?;
        let columns: Vec<_> = (start..self.inputs.len())
            .map(|position| self.columns_of(position))
            .collect();
        let (left, right) = columns.split_at(middle - start);
        connects(arena, keys, left, right, self.control)
    }

    fn expand_match(
        &mut self,
        join: &LogicalJoinOp,
        left: GroupId,
        right: GroupId,
        layers: Vec<Layer>,
        limit: usize,
        mut path: Path,
    ) -> Result<bool, SqlCompileError> {
        let memo = self.memo;
        let arena = &memo.scalars;
        // Includes layers inherited through inner joins above this test.
        // Pushing any of them past it must not introduce new errors.
        if layers
            .iter()
            .flatten()
            .any(|item| arena.effects(item.expr).may_fail())
        {
            return Ok(false);
        }
        let may_fail = join
            .condition
            .is_some_and(|expr| arena.effects(expr).may_fail());
        path.before_fallible_match |= may_fail;
        let start = self.inputs.len();
        self.flatten(left, layers, limit - 1, path)?;
        let position = self.inputs.len();
        let mut referenced_columns = HashSet::new();
        let mut required_left = 0;
        if let Some(condition) = join.condition {
            let reads = scalar_expr::collect_column_ids_strict(arena, condition)
                .expect("movable conditions have known columns");
            let produces = |group, column| {
                props(memo, group)
                    .output_columns
                    .iter()
                    .any(|output| output.column_id == column)
            };
            for column in reads {
                self.work.step()?;
                if produces(right, column) {
                    referenced_columns.insert(column);
                    continue;
                }
                if !produces(left, column) {
                    // An outer reference cannot move with either input.
                    return Ok(false);
                }
                let base = self.renames.base(arena, column);
                referenced_columns.insert(base);
                let owner = (start..position)
                    .find(|&i| {
                        let input = &self.inputs[i];
                        self.is_ordinary(i)
                            && (produces(input.group, base)
                                || input
                                    .layers
                                    .iter()
                                    .flatten()
                                    .any(|item| item.output_column_id == base))
                    })
                    .ok_or_else(|| {
                        SqlCompileError::Compilation(format!(
                            "join reordering lost the input of column {base:?}"
                        ))
                    })?;
                required_left |= 1 << owner;
            }
        }
        if may_fail {
            // Earlier matches count even though their right columns are gone.
            required_left = (1u64 << position) - (1u64 << start);
        }
        self.inputs.push(Input {
            group: right,
            layers: Vec::new(),
        });
        self.matches.push(MatchEdge {
            kind: join.join_type,
            right: position,
            required_left,
            condition: join.condition,
            referenced_columns,
        });
        Ok(true)
    }

    fn is_ordinary(&self, position: usize) -> bool {
        !self.matches.iter().any(|edge| edge.right == position)
    }

    /// Every id by which an inner join may read this input.
    fn columns_of(&self, position: usize) -> HashSet<ColumnId> {
        if !self.is_ordinary(position) {
            return HashSet::new();
        }
        let mut columns = self.inputs[position].columns(self.memo);
        self.renames.add_names(&self.memo.scalars, &mut columns);
        columns
    }
}
