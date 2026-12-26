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
use std::time::{Duration, Instant};

use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use self::partitions::{connected_subsets, splits};
use self::region::{Input, Partition, PartitionKind, Region, find_regions, props};
use super::join_graph::JoinGraph;
use super::join_projection::{InputStep, Levels, input_steps};
use super::logical_props;
use super::memo::{GroupId, LogicalProperties, MExpr, Memo};
use super::operator::{FilterOp, LogicalJoinOp, Operator, ProjectOp, ScalarProjectItem};
use super::rule::NewExpr;
use super::scalar::{ScalarId, ScalarNode};
use super::scalar_expr;
use super::statistics::Statistics;
use super::stats::{self, JoinInput, SubsetEstimate};
use super::stats_input::OptimizerStatsInput;
use crate::column_id::ColumnId;
use crate::common::{JoinKind, OutputColumn};
use crate::compiler::SqlCompileError;
use crate::compiler::rule_statistics::{RuleCheck, RuleRecorder};

/// Name in the rule statistics. The strategy controls this pass, so the name
/// is not accepted by `novarocks_disable_optimizer_rules`.
pub(crate) const REORDER_JOINS: &str = "ReorderJoins";

/// What happened to one run of inner joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionReport {
    pub root: GroupId,
    pub partitions: Vec<PartitionReport>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartitionReport {
    pub kind: PartitionKind,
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
    recorder: &RuleRecorder,
) -> Result<Vec<RegionReport>, SqlCompileError> {
    let kinds = [PartitionKind::Crossing, PartitionKind::AsWritten];
    let mut clock = RegionClock::start(recorder);
    let result = reorder_partitions(
        memo,
        root,
        max_reordered_joins,
        &kinds,
        stats_input,
        control,
        &mut clock,
    );
    clock.stop(&result);
    result
}

/// Divides the time of the whole pass between its regions. Each region also
/// gets the work since the previous one, and the last gets the rest.
struct RegionClock<'r> {
    recorder: &'r RuleRecorder,
    since: Instant,
    /// The last region and whether it was enumerated. It is recorded once it is
    /// known that it does not get the rest.
    last: Option<(Duration, bool)>,
}

impl<'r> RegionClock<'r> {
    fn start(recorder: &'r RuleRecorder) -> Self {
        Self {
            recorder,
            since: Instant::now(),
            last: None,
        }
    }

    fn lap(&mut self) -> Duration {
        let now = Instant::now();
        now - std::mem::replace(&mut self.since, now)
    }

    fn region_done(&mut self, enumerated: bool) {
        self.record_last();
        self.last = Some((self.lap(), enumerated));
    }

    fn stop<T>(mut self, result: &Result<T, SqlCompileError>) {
        let rest = self.lap();
        if result.is_ok() {
            if let Some((time, _)) = &mut self.last {
                *time += rest;
            }
            self.record_last();
            return;
        }
        self.record_last();
        let mut check = RuleCheck::default();
        check.add_time(rest);
        self.recorder.finish(REORDER_JOINS, check, result);
    }

    fn record_last(&mut self) {
        if let Some((time, enumerated)) = self.last.take() {
            let mut check = RuleCheck::default();
            check.add_time(time);
            check.executed(time);
            if enumerated {
                check.changed();
            }
            self.recorder.finish(REORDER_JOINS, check, &Ok(()));
        }
    }
}

fn reorder_partitions(
    memo: &mut Memo,
    root: GroupId,
    max_reordered_joins: usize,
    kinds: &[PartitionKind],
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
    clock: &mut RegionClock<'_>,
) -> Result<Vec<RegionReport>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut regions = find_regions(memo, root, max_reordered_joins, kinds, control, &mut work)?;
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
                let partitions = pass.run(&region)?;
                let enumerated = partitions
                    .iter()
                    .any(|part| matches!(part.outcome, RegionOutcome::Enumerated { .. }));
                reports.push(RegionReport {
                    root: group,
                    partitions,
                });
                clock.region_done(enumerated);
                enumerated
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
    /// Enumerate every partition of a region. The estimate of the root is the
    /// smallest one of all of them, so it is written after the last.
    fn run(&mut self, region: &Region) -> Result<Vec<PartitionReport>, SqlCompileError> {
        let root = region.root;
        let mut reports = Vec::new();
        let mut estimate = SubsetEstimate::default();
        let mut classes = props(self.memo, root).equivalence_classes.clone();
        let mut enumerated = 0;
        for partition in &region.partitions {
            let outcome = match partition.obstacle(self.memo) {
                Some(obstacle) => obstacle,
                None => {
                    let (outcome, result) = self.enumerate(root, partition)?;
                    classes.extend_from(&result.equivalence_classes);
                    estimate.add(result.statistics());
                    enumerated += 1;
                    outcome
                }
            };
            reports.push(PartitionReport {
                kind: partition.kind,
                inputs: partition.inputs.iter().map(|input| input.group).collect(),
                outcome,
            });
        }
        if let Some(mut stats) = estimate.finish() {
            if enumerated > 1 {
                // The evidence of one partition does not explain the others.
                stats.filter = None;
            }
            let written = props(self.memo, root);
            let mut merged =
                LogicalProperties::from_statistics(written.output_columns.clone(), stats);
            merged.unique_columns = written.unique_columns.clone();
            merged.equivalence_classes = classes;
            self.memo.groups[root].logical_props = Some(merged);
        }
        Ok(reports)
    }

    /// Register every split of one partition and return what they tell about
    /// the root.
    fn enumerate(
        &mut self,
        root: GroupId,
        partition: &Partition,
    ) -> Result<(RegionOutcome, LogicalProperties), SqlCompileError> {
        let columns: Vec<_> = partition
            .inputs
            .iter()
            .map(|input| input.columns(self.memo))
            .collect();
        let mut graph =
            JoinGraph::new(&self.memo.scalars, &columns, &partition.terms, self.control)?
                .expect("the terms of a region read only its inputs");
        let functions = self.memo.function_catalog().snapshot();

        let mut needed: HashSet<_> = partition.outputs.iter().map(|&(_, base)| base).collect();
        for &term in &partition.terms {
            needed.extend(
                scalar_expr::collect_column_ids_strict(&self.memo.scalars, term)
                    .expect("the terms of a region have known columns"),
            );
        }
        let mut done: HashMap<u64, Subset> = HashMap::new();
        for (position, input) in partition.inputs.iter().enumerate() {
            let guaranteed = props(self.memo, input.group).equivalence_classes.clone();
            let levels = Levels::new(&input.layers);
            let terms = graph.input_conditions(
                functions.as_ref(),
                &mut self.memo.scalars,
                position,
                &guaranteed,
                |column| levels.of(column),
                self.control,
            )?;
            let group = self.input(input, terms, &needed)?;
            done.insert(1 << position, self.subset(group));
        }

        let neighbors: Vec<u64> = (0..graph.len())
            .map(|input| graph.neighbors(input).iter().map(|&other| 1 << other).sum())
            .collect();
        let whole = u64::MAX >> (64 - graph.len());
        // The splits belong to the root itself if they already return its rows.
        let restored = self.restoring_items(root, partition, &done)?;
        let direct = graph.top().is_empty() && restored.is_none();
        let mut result = None;
        let (mut subset_count, mut split_count) = (0, 0);
        for subset in connected_subsets(&neighbors, self.work)? {
            let mut group = (subset == whole && direct).then_some(root);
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
                    output_columns: None,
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
            self.memo.reordered_joins.insert(group);
            let stats = estimate.finish().expect("a connected subset has a split");
            if group == root {
                result = Some(self.split_props(group, self.output_of(root), stats));
            } else {
                let members = || {
                    (0..graph.len())
                        .filter(|position| subset >> position & 1 == 1)
                        .map(|position| props(self.memo, done[&(1 << position)].group))
                };
                let output = Output {
                    layout: members()
                        .flat_map(|props| props.row_layout.iter().copied())
                        .collect(),
                    columns: members()
                        .flat_map(|props| props.output_columns.iter().cloned())
                        .collect(),
                };
                let props = self.split_props(group, output, stats);
                self.memo.groups[group].logical_props = Some(props);
                done.insert(subset, self.subset(group));
            }
            self.work.step()?;
        }

        let result = match result {
            Some(result) => result,
            None => {
                let full = done[&whole].group;
                self.finish_root(root, full, graph.top().to_vec(), restored)?
            }
        };
        let outcome = RegionOutcome::Enumerated {
            subsets: subset_count,
            splits: split_count,
        };
        Ok((outcome, result))
    }

    fn subset(&self, group: GroupId) -> Subset {
        let props = props(self.memo, group);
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

    /// A new group with one operator over `input`.
    fn above(&mut self, op: Operator, input: GroupId) -> Result<GroupId, SqlCompileError> {
        let group = self.new_group(op, vec![input]);
        stats::derive_group_statistics_for(self.memo, group, self.stats_input, self.control)?;
        Ok(group)
    }

    fn filter_op(&mut self, terms: Vec<ScalarId>) -> Result<Operator, SqlCompileError> {
        let predicate =
            scalar_expr::combine_conjuncts(&mut self.memo.scalars, terms, self.control)?
                .expect("a filter has terms");
        Ok(Operator::LogicalFilter(FilterOp { predicate }))
    }

    /// The input itself, or new groups that filter it and compute its columns.
    fn input(
        &mut self,
        input: &Input,
        terms: Vec<ScalarId>,
        needed: &HashSet<ColumnId>,
    ) -> Result<GroupId, SqlCompileError> {
        let Output { layout, columns } = self.output_of(input.group);
        let produced: Vec<_> = layout
            .iter()
            .filter_map(|id| columns.iter().find(|column| column.column_id == *id))
            .cloned()
            .collect();
        let steps = input_steps(
            &mut self.memo.scalars,
            produced,
            input.layers.clone(),
            terms,
            needed,
            self.control,
        )?;
        let mut group = input.group;
        for step in steps {
            let op = match step {
                InputStep::Filter(terms) => self.filter_op(terms)?,
                InputStep::Project(items) => project_op(items),
            };
            group = self.above(op, group)?;
        }
        Ok(group)
    }

    fn output_of(&self, group: GroupId) -> Output {
        let props = props(self.memo, group);
        Output {
            layout: props.row_layout.clone(),
            columns: props.output_columns.clone(),
        }
    }

    /// Properties of a group from its splits. All of them join the same
    /// classes, so any one derives the same structure. The last one is never
    /// the original plan.
    fn split_props(
        &self,
        group: GroupId,
        output: Output,
        mut stats: Statistics,
    ) -> LogicalProperties {
        stats.row_layout = output.layout;
        let expr = self.memo.groups[group]
            .logical_exprs
            .last()
            .expect("the subset has a split");
        logical_props::derive_for_expr(expr, self.memo, output.columns, stats)
    }

    /// The projection that turns the joined inputs into the rows of the root,
    /// or `None` if they are the same columns already.
    fn restoring_items(
        &mut self,
        root: GroupId,
        partition: &Partition,
        inputs: &HashMap<u64, Subset>,
    ) -> Result<Option<Vec<ScalarProjectItem>>, SqlCompileError> {
        let joined: HashSet<_> = inputs
            .values()
            .flat_map(|input| input.stats.row_layout.iter().copied())
            .collect();
        let outputs = &partition.outputs;
        if joined.len() == outputs.len()
            && outputs
                .iter()
                .all(|(output, base)| output == base && joined.contains(output))
        {
            return Ok(None);
        }
        let columns = self.output_of(root).columns;
        let mut items = Vec::with_capacity(outputs.len());
        for &(output, base) in outputs {
            let column = columns
                .iter()
                .find(|column| column.column_id == output)
                .expect("the layout of a group lists its output columns");
            let expr = self.memo.scalars.intern_observed(
                ScalarNode::ColumnRef(base),
                column.value_type.clone(),
                self.control,
            )?;
            items.push(ScalarProjectItem {
                expr,
                output_name: column.name.clone(),
                output_column_id: output,
                expr_display: None,
            });
        }
        Ok(Some(items))
    }

    /// Terms that may fail run in one filter above the whole region, below the
    /// projection that restores its columns.
    fn finish_root(
        &mut self,
        root: GroupId,
        mut full: GroupId,
        terms: Vec<ScalarId>,
        restored: Option<Vec<ScalarProjectItem>>,
    ) -> Result<LogicalProperties, SqlCompileError> {
        let op = match restored {
            None => self.filter_op(terms)?,
            Some(items) => {
                if !terms.is_empty() {
                    let filter = self.filter_op(terms)?;
                    full = self.above(filter, full)?;
                }
                project_op(items)
            }
        };
        let expr = MExpr {
            id: self.memo.next_expr_id(),
            op: op.clone(),
            children: vec![full],
        };
        let mut stats =
            stats::derive_statistics(&expr, self.memo, self.stats_input, self.work, self.control)?;
        let output = self.output_of(root);
        stats.row_layout = output.layout;
        let props = logical_props::derive_for_expr(&expr, self.memo, output.columns, stats);
        let children = vec![full];
        self.memo
            .add_expr_to_group(root, NewExpr { op, children }, self.work)?;
        Ok(props)
    }
}

fn project_op(items: Vec<ScalarProjectItem>) -> Operator {
    Operator::LogicalProject(ProjectOp {
        items,
        output_qualifier: None,
    })
}

struct Output {
    layout: Vec<ColumnId>,
    columns: Vec<OutputColumn>,
}

#[cfg(test)]
mod tests;
