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
//! Add every connected join order of a region to the memo.
//!
//! The rewritten plan is already in the memo with its statistics. For each run
//! of inner joins this pass registers one group per connected subset of the
//! inputs and one expression per way to split it, and gives every group its
//! final statistics. The cost search then chooses the order together with the
//! distribution. Trino 484 enumerates the same splits in `ReorderJoins`.

mod partitions;
mod region;

use std::collections::{BTreeSet, HashMap, HashSet};

use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use self::partitions::{connected_subsets, splits};
use self::region::{Region, find_regions};
use super::join_graph::JoinGraph;
use super::logical_props;
use super::memo::{GroupId, LogicalProperties, MExpr, Memo};
use super::operator::{FilterOp, LogicalJoinOp, Operator};
use super::rule::NewExpr;
use super::scalar::ScalarId;
use super::scalar_expr;
use super::statistics::{GroundedRows, Statistics};
use super::stats::{self, JoinInput, SubsetEstimate};
use super::stats_input::OptimizerStatsInput;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;

/// What happened to one run of inner joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionReport {
    pub root: GroupId,
    pub inputs: Vec<GroupId>,
    pub outcome: RegionOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegionOutcome {
    /// Subsets of two or more inputs and the splits registered for them.
    Enumerated {
        subsets: usize,
        splits: usize,
    },
    TooFewInputs,
    MissingBaseRows,
}

/// Enumerate the regions below `root` and refresh the statistics of everything
/// that depends on them.
pub(crate) fn reorder_joins(
    memo: &mut Memo,
    root: GroupId,
    max_reordered_joins: usize,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<Vec<RegionReport>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut regions = find_regions(memo, root, max_reordered_joins, control, &mut work)?;
    let mut reports = Vec::new();
    let mut updated = HashSet::new();
    // Inner regions come before the ones that use their results.
    for group in dependency_order(memo, root, &mut work)? {
        work.step()?;
        let stale = dependencies(memo, group)
            .iter()
            .any(|dependency| updated.contains(dependency));
        let region = regions.remove(&group);
        let enumerated = match region {
            None => false,
            Some(region) => {
                let mut pass = Pass {
                    memo: &mut *memo,
                    stats_input,
                    control,
                    work: &mut work,
                };
                let outcome = pass.run(&region)?;
                reports.push(RegionReport {
                    root: group,
                    inputs: region.inputs,
                    outcome,
                });
                matches!(outcome, RegionOutcome::Enumerated { .. })
            }
        };
        if stale && !enumerated {
            stats::derive_group_statistics_for(memo, group, stats_input, control)?;
        }
        if stale || enumerated {
            updated.insert(group);
        }
    }
    work.finish()?;
    Ok(reports)
}

/// Groups whose statistics this group reads. A CTE consumer has no child but
/// reads its producer.
fn dependencies(memo: &Memo, group: GroupId) -> Vec<GroupId> {
    let mut found = BTreeSet::new();
    for expr in &memo.groups[group].logical_exprs {
        found.extend(expr.children.iter().copied());
        if let Operator::LogicalCTEConsume(consume) = &expr.op {
            found.extend(memo.cte_produce_groups.get(&consume.cte_id));
        }
    }
    found.into_iter().collect()
}

/// Every group below `root`, dependencies first. Group ids cannot give this
/// order, because the groups of an inner region are newer than its root.
fn dependency_order(
    memo: &Memo,
    root: GroupId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<GroupId>, SqlCompileError> {
    let mut order = Vec::new();
    let mut entered = HashSet::from([root]);
    let mut stack = vec![(root, dependencies(memo, root))];
    while let Some((group, pending)) = stack.last_mut() {
        work.step()?;
        match pending.pop() {
            Some(next) => {
                if entered.insert(next) {
                    stack.push((next, dependencies(memo, next)));
                }
            }
            None => {
                order.push(*group);
                stack.pop();
            }
        }
    }
    Ok(order)
}

struct Pass<'a, 'c> {
    memo: &'a mut Memo,
    stats_input: &'a OptimizerStatsInput,
    control: &'a dyn PureCompileControl,
    work: &'a mut CompileCheckpoints<'c>,
}

/// A subset that is ready to be used as one side of a join.
struct Subset {
    group: GroupId,
    stats: Statistics,
    classes: super::property::EquivalenceClasses,
}

impl Pass<'_, '_> {
    fn run(&mut self, region: &Region) -> Result<RegionOutcome, SqlCompileError> {
        if region.inputs.len() < 3 {
            return Ok(RegionOutcome::TooFewInputs);
        }
        let missing = region
            .inputs
            .iter()
            .any(|&input| self.props(input).grounded_rows == GroundedRows::MissingBase);
        if missing {
            return Ok(RegionOutcome::MissingBaseRows);
        }
        let columns: Vec<_> = region
            .inputs
            .iter()
            .map(|&input| region::output_ids(self.memo, input))
            .collect();
        let mut graph = JoinGraph::new(&self.memo.scalars, &columns, &region.terms, self.control)?
            .expect("the terms of a region read only its inputs");
        let functions = self.memo.function_catalog().snapshot();

        let mut done: HashMap<u64, Subset> = HashMap::new();
        for (position, &input) in region.inputs.iter().enumerate() {
            let guaranteed = self.props(input).equivalence_classes.clone();
            let terms = graph.input_conditions(
                functions.as_ref(),
                &mut self.memo.scalars,
                position,
                &guaranteed,
                self.control,
            )?;
            let group = self.filtered(input, terms)?;
            done.insert(1 << position, self.subset(group));
        }

        let neighbors: Vec<u64> = (0..graph.len())
            .map(|input| graph.neighbors(input).iter().map(|&other| 1 << other).sum())
            .collect();
        let whole = u64::MAX >> (64 - region.inputs.len());
        let (mut subset_count, mut split_count) = (0, 0);
        for subset in connected_subsets(&neighbors, self.work)? {
            let mut group = (subset == whole && graph.top().is_empty()).then_some(region.root);
            let mut estimate = SubsetEstimate::default();
            for left in splits(&neighbors, subset, self.work)? {
                let right = subset & !left;
                let (l, r) = (&done[&left], &done[&right]);
                let terms = graph.split_conditions(
                    functions.as_ref(),
                    &mut self.memo.scalars,
                    &left,
                    &right,
                    self.control,
                )?;
                estimate.add(stats::estimate_join(
                    &self.memo.scalars,
                    JoinKind::Inner,
                    JoinInput {
                        stats: &l.stats,
                        classes: &l.classes,
                    },
                    JoinInput {
                        stats: &r.stats,
                        classes: &r.classes,
                    },
                    &terms,
                    self.work,
                )?);
                let children = vec![l.group, r.group];
                let condition =
                    scalar_expr::combine_conjuncts(&mut self.memo.scalars, terms, self.control)?;
                let op = Operator::LogicalJoin(LogicalJoinOp {
                    naa_author: None,
                    join_type: JoinKind::Inner,
                    condition,
                });
                match group {
                    Some(group) => {
                        self.memo
                            .add_expr_to_group(group, NewExpr { op, children }, self.work)?;
                    }
                    None => group = Some(self.new_group(op, children)),
                }
                split_count += 1;
            }
            subset_count += 1;
            let group = group.expect("a connected subset has a split");
            let stats = estimate.finish().expect("a connected subset has a split");
            self.publish(region, subset, group, stats)?;
            done.insert(subset, self.subset(group));
        }

        if !graph.top().is_empty() {
            let full = done[&whole].group;
            self.add_top(region.root, full, graph.top().to_vec())?;
        }
        Ok(RegionOutcome::Enumerated {
            subsets: subset_count,
            splits: split_count,
        })
    }

    fn props(&self, group: GroupId) -> &LogicalProperties {
        self.memo.groups[group]
            .logical_props
            .as_ref()
            .expect("dependencies have properties before a region is enumerated")
    }

    fn subset(&self, group: GroupId) -> Subset {
        let props = self.props(group);
        Subset {
            group,
            stats: props.statistics(),
            classes: props.equivalence_classes.clone(),
        }
    }

    fn new_group(&mut self, op: Operator, children: Vec<GroupId>) -> GroupId {
        let id = self.memo.next_expr_id();
        self.memo.new_group(MExpr { id, op, children })
    }

    /// The input itself, or a new group that filters it.
    fn filtered(
        &mut self,
        input: GroupId,
        terms: Vec<ScalarId>,
    ) -> Result<GroupId, SqlCompileError> {
        let Some(predicate) =
            scalar_expr::combine_conjuncts(&mut self.memo.scalars, terms, self.control)?
        else {
            return Ok(input);
        };
        let group = self.new_group(Operator::LogicalFilter(FilterOp { predicate }), vec![input]);
        stats::derive_group_statistics_for(self.memo, group, self.stats_input, self.control)?;
        Ok(group)
    }

    /// Fix the statistics of a subset. Its group is complete, so no later
    /// expression changes them.
    fn publish(
        &mut self,
        region: &Region,
        subset: u64,
        group: GroupId,
        mut stats: Statistics,
    ) -> Result<(), SqlCompileError> {
        let output_columns = if group == region.root {
            let props = self.props(group);
            stats.row_layout = props.row_layout.clone();
            props.output_columns.clone()
        } else {
            let members = || {
                region
                    .inputs
                    .iter()
                    .enumerate()
                    .filter(|(position, _)| subset >> position & 1 == 1)
                    .map(|(_, &input)| self.props(input))
            };
            stats.row_layout = members()
                .flat_map(|props| props.row_layout.iter().copied())
                .collect();
            members()
                .flat_map(|props| props.output_columns.iter().cloned())
                .collect()
        };
        // Every split joins the same classes, so any of them derives the same
        // structural properties. The last one is never the original plan.
        let expr = self.memo.groups[group]
            .logical_exprs
            .last()
            .expect("the subset has a split");
        let props = logical_props::derive_for_expr(expr, self.memo, output_columns, stats);
        self.memo.groups[group].logical_props = Some(props);
        self.work.step()?;
        Ok(())
    }

    /// Terms that may fail run in one filter above the whole region.
    fn add_top(
        &mut self,
        root: GroupId,
        full: GroupId,
        terms: Vec<ScalarId>,
    ) -> Result<(), SqlCompileError> {
        let predicate =
            scalar_expr::combine_conjuncts(&mut self.memo.scalars, terms, self.control)?
                .expect("the region has terms above it");
        let op = Operator::LogicalFilter(FilterOp { predicate });
        let expr = MExpr {
            id: self.memo.next_expr_id(),
            op: op.clone(),
            children: vec![full],
        };
        let mut stats =
            stats::derive_statistics(&expr, self.memo, self.stats_input, self.work, self.control)?;
        let props = self.props(root);
        stats.row_layout = props.row_layout.clone();
        let output_columns = props.output_columns.clone();
        let props = logical_props::derive_for_expr(&expr, self.memo, output_columns, stats);
        self.memo.add_expr_to_group(
            root,
            NewExpr {
                op,
                children: vec![full],
            },
            self.work,
        )?;
        self.memo.groups[root].logical_props = Some(props);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
