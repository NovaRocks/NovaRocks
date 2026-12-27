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
//! Projections between the joins of one region.
//!
//! A view or a derived table leaves a projection above its joins. Reordering
//! looks through it: a renamed column stands for the column below, a computed
//! one moves to the input that produces everything it reads. Trino 484 does the
//! same in `ReorderJoins` and `EliminateCrossJoins`.
//!
//! Nothing here knows the plan around a projection. Cross-join elimination
//! walks a tree and join reordering walks the memo.

use std::collections::{HashMap, HashSet};

use novarocks_scalar_types::{CompilePhase, PureCompileControl};

use super::operator::ScalarProjectItem;
use super::rewrite::rules::subquery::{project_item_for_column, rewrite_scalar_children};
use super::scalar::{ScalarArena, ScalarId, ScalarNode};
use super::scalar_expr;
use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::compiler::SqlCompileError;

/// The computed columns of one written projection.
pub(crate) type Layer = Vec<ScalarProjectItem>;

/// One projection, taken apart.
pub(crate) struct Crossing {
    renamed: Vec<(ColumnId, ScalarId)>,
    pub computed: Layer,
}

/// Take a projection apart, or return `None` if it has to stay where it is.
/// `below` holds the columns its input produces.
pub(crate) fn cross(
    arena: &ScalarArena,
    items: &[ScalarProjectItem],
    below: &HashSet<ColumnId>,
) -> Option<Crossing> {
    let mut crossing = Crossing {
        renamed: Vec::new(),
        computed: Vec::new(),
    };
    let mut produced = HashSet::new();
    for item in items {
        let output = item.output_column_id;
        let effects = arena.effects(item.expr);
        if output == ColumnId::UNSET
            || !produced.insert(output)
            || !effects.is_deterministic()
            || effects.has_internal_assertion
            || !scalar_expr::collect_column_ids_strict(arena, item.expr)?.is_subset(below)
        {
            return None;
        }
        if scalar_expr::column_id(arena, item.expr) == Some(output) {
            continue;
        }
        // Without the projection this id would mean the column below.
        if below.contains(&output) {
            return None;
        }
        if scalar_expr::column_id(arena, item.expr).is_some() {
            crossing.renamed.push((output, item.expr));
        } else {
            crossing.computed.push(item.clone());
        }
    }
    Some(crossing)
}

/// What the columns renamed by the crossed projections stand for.
#[derive(Default)]
pub(crate) struct Renames {
    order: Vec<ColumnId>,
    sources: HashMap<ColumnId, ScalarId>,
}

impl Renames {
    pub(crate) fn add(&mut self, crossing: &Crossing) {
        for &(output, source) in &crossing.renamed {
            self.order.push(output);
            self.sources.insert(output, source);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.order.len()
    }

    /// Forget everything added after the first `len` columns.
    pub(crate) fn truncate(&mut self, len: usize) {
        for output in self.order.drain(len..) {
            self.sources.remove(&output);
        }
    }

    /// The column a reference finally reads.
    pub(crate) fn base(&self, arena: &ScalarArena, mut column: ColumnId) -> ColumnId {
        while let Some(&source) = self.sources.get(&column) {
            column = scalar_expr::column_id(arena, source).expect("a rename reads one column");
        }
        column
    }

    /// Add every renamed column that stands for one of `columns`.
    pub(crate) fn add_names(&self, arena: &ScalarArena, columns: &mut HashSet<ColumnId>) {
        for &output in &self.order {
            if columns.contains(&self.base(arena, output)) {
                columns.insert(output);
            }
        }
    }

    /// Replace every renamed column. A reference keeps its own type and
    /// nullability, so nothing that reads it has to change.
    #[recursive::recursive]
    pub(crate) fn restore(
        &self,
        arena: &mut ScalarArena,
        expr: ScalarId,
        control: &dyn PureCompileControl,
    ) -> Result<ScalarId, SqlCompileError> {
        if self.order.is_empty() {
            return Ok(expr);
        }
        control.checkpoint(CompilePhase::Validate, 0)?;
        let ScalarNode::ColumnRef(mut column) = *arena.node(expr) else {
            return rewrite_scalar_children(
                arena,
                expr,
                &mut |arena, child| self.restore(arena, child, control),
                control,
            );
        };
        while let Some(&source) = self.sources.get(&column) {
            if arena.data_type(source) != arena.data_type(expr) {
                return Err(SqlCompileError::Compilation(format!(
                    "column {column:?} is read as {:?} but projected as {:?}",
                    arena.data_type(expr),
                    arena.data_type(source)
                )));
            }
            column = scalar_expr::column_id(arena, source).expect("a rename reads one column");
        }
        let value_type = arena.value_type(expr).clone();
        arena.intern_observed(ScalarNode::ColumnRef(column), value_type, control)
    }
}

/// Hand every computed column to the side of a join that produces all it reads,
/// a constant to the left. `None` means that one of them reads both sides.
/// The layers come bottom-up, so a later one may read an earlier one.
pub(crate) fn split_layers(
    arena: &ScalarArena,
    layers: Vec<Layer>,
    renames: &Renames,
    left: &HashSet<ColumnId>,
    right: &HashSet<ColumnId>,
) -> Option<[Vec<Layer>; 2]> {
    let mut columns = [left.clone(), right.clone()];
    let mut split = [Vec::new(), Vec::new()];
    for layer in layers {
        let mut parts = [Vec::new(), Vec::new()];
        for item in layer {
            let reads: HashSet<_> = scalar_expr::collect_column_ids_strict(arena, item.expr)?
                .into_iter()
                .map(|column| renames.base(arena, column))
                .collect();
            let side = (0..2).find(|&side| reads.is_subset(&columns[side]))?;
            columns[side].insert(item.output_column_id);
            parts[side].push(item);
        }
        for (side, part) in split.iter_mut().zip(parts) {
            if !part.is_empty() {
                side.push(part);
            }
        }
    }
    Some(split)
}

/// The number of layers that must be computed before a column can be read.
/// It follows the written nesting: a filter between two views may protect the
/// outer one even if that one reads nothing the inner one computes.
#[derive(Default)]
pub(crate) struct Levels(HashMap<ColumnId, usize>);

impl Levels {
    pub(crate) fn new(layers: &[Layer]) -> Self {
        let levels = layers.iter().zip(1..).flat_map(|(layer, level)| {
            layer.iter().map(move |item| (item.output_column_id, level))
        });
        Self(levels.collect())
    }

    pub(crate) fn of(&self, column: ColumnId) -> usize {
        self.0.get(&column).copied().unwrap_or(0)
    }
}

/// One operator above an input, bottom-up.
#[derive(Debug, PartialEq)]
pub(crate) enum InputStep {
    Filter(Vec<ScalarId>),
    Project(Vec<ScalarProjectItem>),
}

/// Compute the layers of one input and apply its conditions as early as their
/// columns allow. `columns` are the ones the input still produces, `needed`
/// the ones read above it. A term's operands only have to reach its filter.
pub(crate) fn input_steps(
    arena: &mut ScalarArena,
    columns: Vec<OutputColumn>,
    layers: Vec<Layer>,
    conditions: Vec<ScalarId>,
    needed: &HashSet<ColumnId>,
    control: &dyn PureCompileControl,
) -> Result<Vec<InputStep>, SqlCompileError> {
    let reads = |arena: &ScalarArena, expr| {
        scalar_expr::collect_column_ids_strict(arena, expr)
            .expect("expressions with unknown columns are never moved")
    };
    let levels = Levels::new(&layers);
    let mut due = vec![Vec::new(); layers.len() + 1];
    let mut filter_inputs = vec![HashSet::new(); layers.len() + 1];
    for condition in conditions {
        let read = reads(arena, condition);
        let level = read
            .iter()
            .map(|&column| levels.of(column))
            .max()
            .unwrap_or(0);
        due[level].push(condition);
        filter_inputs[level].extend(read);
    }

    // From the top down, what the layers and filters above still read.
    let mut live = needed.clone();
    let mut kept = Vec::with_capacity(layers.len());
    for (index, mut layer) in layers.into_iter().enumerate().rev() {
        live.extend(filter_inputs[index + 1].iter().copied());
        layer.retain(|item| live.contains(&item.output_column_id));
        let after = live.clone();
        for item in &layer {
            live.extend(reads(arena, item.expr));
        }
        kept.push((layer, after));
    }

    let mut steps = Vec::new();
    let mut due = due.into_iter();
    let mut filter = |steps: &mut Vec<_>| {
        let terms = due.next().expect("every level has its conditions");
        if !terms.is_empty() {
            steps.push(InputStep::Filter(terms));
        }
    };
    filter(&mut steps);
    let mut available = columns;
    for (layer, after) in kept.into_iter().rev() {
        if !layer.is_empty() {
            available.retain(|column| after.contains(&column.column_id));
            let mut items = Vec::with_capacity(available.len() + layer.len());
            for column in &available {
                items.push(project_item_for_column(arena, column, control)?);
            }
            available.extend(layer.iter().map(|item| OutputColumn {
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: arena.value_type(item.expr).clone(),
                is_internal: false,
            }));
            items.extend(layer);
            steps.push(InputStep::Project(items));
        }
        filter(&mut steps);
    }
    // Even an input without a computed layer may have predicate-only
    // columns. Select after its final filter and before any exchange.
    if available
        .iter()
        .any(|column| !needed.contains(&column.column_id))
    {
        let items = available
            .iter()
            .filter(|column| needed.contains(&column.column_id))
            .map(|column| project_item_for_column(arena, column, control))
            .collect::<Result<_, _>>()?;
        steps.push(InputStep::Project(items));
    }
    Ok(steps)
}

#[cfg(test)]
mod tests;
