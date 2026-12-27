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
//! Runs of inner joins whose inputs may change places.

use std::collections::{HashMap, HashSet};

use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl};

use super::{RegionOutcome, dependencies};
use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::join_graph::{conditions_can_move, connects};
use crate::optimizer::join_projection::{self, Layer, Renames, split_layers};
use crate::optimizer::memo::{GroupId, LogicalProperties, Memo};
use crate::optimizer::operator::Operator;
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
    /// Bottom-up and from left to right.
    pub terms: Vec<ScalarId>,
    /// The columns of the root's rows, each with the column it stands for.
    pub outputs: Vec<(ColumnId, ColumnId)>,
}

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
        self.inputs.len() == other.inputs.len()
            && self
                .inputs
                .iter()
                .zip(&other.inputs)
                .all(|(a, b)| a.group == b.group && a.layers.is_empty() && b.layers.is_empty())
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
    let mut regions = HashMap::new();
    let mut seen = HashSet::from([root]);
    let mut pending = vec![root];
    while let Some(group) = pending.pop() {
        work.step()?;
        let mut partitions: Vec<Partition> = Vec::new();
        for &kind in kinds {
            if let Some((found, joins)) =
                partition(memo, group, max_reordered_joins, kind, control, work)?
            {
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
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<(Partition, Vec<GroupId>)>, SqlCompileError> {
    let mut finder = Finder {
        memo,
        kind,
        control,
        work,
        inputs: Vec::new(),
        terms: Vec::new(),
        renames: Renames::default(),
        joins: Vec::new(),
    };
    if !finder.expand(root, &[], max_reordered_joins + 1, false)? {
        return Ok(None);
    }
    let Finder {
        mut inputs,
        mut terms,
        renames,
        joins,
        ..
    } = finder;
    let layers = inputs.iter_mut().flat_map(|input| &mut input.layers);
    let computed = layers.flatten().map(|item| &mut item.expr);
    for expr in computed.chain(&mut terms) {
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
        outputs,
    };
    Ok(Some((partition, joins)))
}

struct Finder<'a, 'c> {
    memo: &'a Memo,
    kind: PartitionKind,
    control: &'a dyn PureCompileControl,
    work: &'a mut CompileCheckpoints<'c>,
    inputs: Vec<Input>,
    terms: Vec<ScalarId>,
    renames: Renames,
    joins: Vec<GroupId>,
}

impl Finder<'_, '_> {
    /// The limit follows Trino's `flattenNode`: the left side leaves room for
    /// at least one more input on the right.
    fn flatten(
        &mut self,
        group: GroupId,
        layers: Vec<Layer>,
        limit: usize,
    ) -> Result<(), SqlCompileError> {
        if self.inputs.len() + 2 > limit || !self.expand(group, &layers, limit, true)? {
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
        below_join: bool,
    ) -> Result<bool, SqlCompileError> {
        let (inputs, terms, renames) = (self.inputs.len(), self.terms.len(), self.renames.len());
        let joins = self.joins.len();
        let expanded = self.try_expand(group, layers, limit, below_join)?;
        if !expanded {
            self.inputs.truncate(inputs);
            self.terms.truncate(terms);
            self.renames.truncate(renames);
            self.joins.truncate(joins);
        }
        Ok(expanded)
    }

    fn try_expand(
        &mut self,
        mut group: GroupId,
        layers: &[Layer],
        limit: usize,
        below_join: bool,
    ) -> Result<bool, SqlCompileError> {
        let memo = self.memo;
        let arena = &memo.scalars;
        // From the top down to a join.
        let mut filters = Vec::new();
        let mut chain = Vec::new();
        let (condition, children) = loop {
            self.work.step()?;
            let Some(expr) = memo.groups[group].logical_exprs.first() else {
                return Ok(false);
            };
            match &expr.op {
                Operator::LogicalFilter(filter) => filters.push(filter.predicate),
                Operator::LogicalProject(project)
                    if below_join && self.kind == PartitionKind::Crossing =>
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
                Operator::LogicalJoin(join) if join.join_type == JoinKind::Inner => {
                    let Some(condition) = join.condition else {
                        return Ok(false);
                    };
                    break (condition, &expr.children);
                }
                _ => return Ok(false),
            }
            group = expr.children[0];
        };
        // The join's own terms, then those of the filters above it.
        let mut own = Vec::new();
        scalar_expr::split_conjuncts(arena, condition, &mut own);
        let keys = own.len();
        for &filter in filters.iter().rev() {
            scalar_expr::split_conjuncts(arena, filter, &mut own);
        }
        if !conditions_can_move(arena, &own) {
            return Ok(false);
        }
        let (left, right) = (children[0], children[1]);
        let layers: Vec<_> = chain
            .into_iter()
            .rev()
            .chain(layers.iter().cloned())
            .collect();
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
        self.flatten(left, left_layers, limit - 1)?;
        let middle = self.inputs.len();
        self.flatten(right, right_layers, limit)?;
        let columns: Vec<_> = self.inputs[start..]
            .iter()
            .map(|input| self.columns_of(input))
            .collect();
        let (left, right) = columns.split_at(middle - start);
        if !connects(arena, &own[..keys], left, right, self.control)? {
            return Ok(false);
        }
        self.terms.append(&mut own);
        self.joins.push(group);
        Ok(true)
    }

    /// Every id by which a condition may read this input.
    fn columns_of(&self, input: &Input) -> HashSet<ColumnId> {
        let mut columns = input.columns(self.memo);
        self.renames.add_names(&self.memo.scalars, &mut columns);
        columns
    }
}
