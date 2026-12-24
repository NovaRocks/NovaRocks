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

use super::dependencies;
use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::join_graph::{conditions_can_move, connects};
use crate::optimizer::memo::{GroupId, Memo};
use crate::optimizer::operator::Operator;
use crate::optimizer::scalar::ScalarId;
use crate::optimizer::scalar_expr;

pub(super) struct Region {
    pub root: GroupId,
    /// In written order.
    pub inputs: Vec<GroupId>,
    /// Bottom-up and from left to right.
    pub terms: Vec<ScalarId>,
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
    memo: &Memo,
    root: GroupId,
    max_reordered_joins: usize,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<HashMap<GroupId, Region>, SqlCompileError> {
    let mut regions = HashMap::new();
    let mut seen = HashSet::from([root]);
    let mut pending = vec![root];
    while let Some(group) = pending.pop() {
        work.step()?;
        let mut finder = Finder {
            memo,
            control,
            work: &mut *work,
            inputs: Vec::new(),
            terms: Vec::new(),
        };
        let next = if finder.expand(group, max_reordered_joins + 1)? {
            let (inputs, terms) = (finder.inputs, finder.terms);
            let next = inputs.clone();
            regions.insert(
                group,
                Region {
                    root: group,
                    inputs,
                    terms,
                },
            );
            next
        } else {
            dependencies(memo, group)
        };
        pending.extend(next.into_iter().filter(|&group| seen.insert(group)));
    }
    Ok(regions)
}

struct Finder<'a, 'c> {
    memo: &'a Memo,
    control: &'a dyn PureCompileControl,
    work: &'a mut CompileCheckpoints<'c>,
    inputs: Vec<GroupId>,
    terms: Vec<ScalarId>,
}

impl Finder<'_, '_> {
    /// The limit follows Trino's `flattenNode`: the left side leaves room for
    /// at least one more input on the right.
    fn flatten(&mut self, group: GroupId, limit: usize) -> Result<(), SqlCompileError> {
        if self.inputs.len() + 2 > limit || !self.expand(group, limit)? {
            self.inputs.push(group);
        }
        Ok(())
    }

    /// Replace a join, or filters directly above one, by its inputs. Without an
    /// edge between the two sides nothing changes.
    fn expand(&mut self, group: GroupId, limit: usize) -> Result<bool, SqlCompileError> {
        self.work.step()?;
        let arena = &self.memo.scalars;
        let Some(expr) = self.memo.groups[group].logical_exprs.first() else {
            return Ok(false);
        };
        let mut own = Vec::new();
        match &expr.op {
            Operator::LogicalFilter(filter) => {
                scalar_expr::split_conjuncts(arena, filter.predicate, &mut own);
                if !conditions_can_move(arena, &own) || !self.expand(expr.children[0], limit)? {
                    return Ok(false);
                }
            }
            Operator::LogicalJoin(join) if join.join_type == JoinKind::Inner => {
                let Some(condition) = join.condition else {
                    return Ok(false);
                };
                scalar_expr::split_conjuncts(arena, condition, &mut own);
                if !conditions_can_move(arena, &own) {
                    return Ok(false);
                }
                let (start, terms) = (self.inputs.len(), self.terms.len());
                self.flatten(expr.children[0], limit - 1)?;
                let middle = self.inputs.len();
                self.flatten(expr.children[1], limit)?;
                let columns: Vec<_> = self.inputs[start..]
                    .iter()
                    .map(|&input| output_ids(self.memo, input))
                    .collect();
                let (left, right) = columns.split_at(middle - start);
                if !connects(arena, &own, left, right, self.control)? {
                    self.inputs.truncate(start);
                    self.terms.truncate(terms);
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        }
        self.terms.append(&mut own);
        Ok(true)
    }
}
