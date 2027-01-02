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
//! Add every legal join order of a region to the memo.
//!
//! The rewritten plan is already in the memo with its statistics. For each run
//! of joins this pass registers one group per legal subset of the
//! inputs and one expression per way to split it, and gives every group its
//! final statistics. The cost search then chooses the order together with the
//! distribution. Matches keep their right input intact and their original direction.

mod partitions;
mod region;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use self::partitions::JoinSets;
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

/// Disable only the participation of ordinary left semi and anti joins.
/// Both kinds of region still report a single ReorderJoins measurement.
pub(crate) const REORDER_SEMI_ANTI_JOINS: &str = "ReorderSemiAntiJoins";

/// What happened to one run of joins.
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
    include_matches: bool,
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
        include_matches,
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
    include_matches: bool,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
    clock: &mut RegionClock<'_>,
) -> Result<Vec<RegionReport>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut regions = find_regions(
        memo,
        root,
        max_reordered_joins,
        kinds,
        include_matches,
        control,
        &mut work,
    )?;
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
        let mut columns: Vec<_> = partition
            .inputs
            .iter()
            .map(|input| input.columns(self.memo))
            .collect();
        // Match inputs occupy positions but never own ordinary predicates.
        for edge in &partition.matches {
            columns[edge.right].clear();
        }
        let mut graph =
            JoinGraph::new(&self.memo.scalars, &columns, &partition.terms, self.control)?
                .ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "join region condition references an unavailable input".into(),
                    )
                })?;
        let functions = self.memo.function_catalog().snapshot();

        // Root occurrences and terms that must run after the last join read
        // the partition's base names. Other terms expire at their own split.
        let mut above: HashSet<_> = partition.outputs.iter().map(|&(_, base)| base).collect();
        let roots = above.len();
        for &term in graph.top() {
            above.extend(
                scalar_expr::collect_column_ids_strict(&self.memo.scalars, term)
                    .expect("the terms of a region have known columns"),
            );
        }
        let restored = self.restoring_items(root, partition, above.len() != roots)?;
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
            let side = 1u64 << position;
            let mut needed = graph.crossing_columns(side);
            needed.extend(above.iter().copied());
            // The right input needs its own keys and residuals too.
            for edge in &partition.matches {
                needed.extend(&edge.referenced_columns);
            }
            let group = self.input(input, terms, &needed)?;
            done.insert(side, self.subset(group));
        }

        let neighbors: Vec<u64> = (0..graph.len())
            .map(|input| graph.neighbors(input).iter().map(|&other| 1 << other).sum())
            .collect();
        let whole = u64::MAX >> (64 - graph.len());
        // The splits belong to the root itself if they already return its rows.
        let direct = graph.top().is_empty() && restored.is_none();
        let mut result = None;
        let (mut subset_count, mut split_count) = (0, 0);
        let sets = JoinSets::new(&neighbors, &partition.matches);
        let mut level = sets.seeds();
        while !level.is_empty() {
            let next = sets.next_level(&level, self.work)?;
            level.clear();
            for subset in next {
                let splits = sets.splits(subset, |side| done.contains_key(&side), self.work)?;
                if splits.is_empty() {
                    continue;
                }
                let mut group = (subset == whole && direct).then_some(root);
                // Every split of a subset publishes the same ordered occurrences.
                // A final join can also select and reorder the root's columns
                // directly, unless a rename or a late filter needs a projection.
                let output: Arc<[OutputColumn]> = if subset == whole && restored.is_none() {
                    Arc::from(props(self.memo, root).output_columns.as_slice())
                } else {
                    let mut crossing = graph.crossing_columns(subset);
                    for edge in &partition.matches {
                        if subset & (1 << edge.right) == 0 {
                            crossing.extend(&edge.referenced_columns);
                        }
                    }
                    (0..graph.len())
                        .filter(|position| (subset & sets.ordinary) >> position & 1 == 1)
                        .flat_map(|position| {
                            &props(self.memo, done[&(1 << position)].group).output_columns
                        })
                        .filter(|column| {
                            above.contains(&column.column_id)
                                || crossing.contains(&column.column_id)
                        })
                        .cloned()
                        .collect()
                };
                let mut estimate = SubsetEstimate::default();
                for split in splits {
                    let (left, right) = (split.left, split.right);
                    let (l, r) = (&done[&left], &done[&right]);
                    let (join_type, condition) = if let Some(edge) = split.edge {
                        (edge.kind, edge.condition)
                    } else {
                        let terms = graph.split_conditions(
                            functions.as_ref(),
                            &mut self.memo.scalars,
                            &left,
                            &right,
                            self.control,
                        )?;
                        (
                            JoinKind::Inner,
                            scalar_expr::combine_conjuncts(
                                &mut self.memo.scalars,
                                terms,
                                self.control,
                            )?,
                        )
                    };
                    estimate.add(stats::estimate_logical_join(
                        &self.memo.scalars,
                        join_type,
                        JoinInput {
                            stats: &l.stats,
                            classes: &l.classes,
                        },
                        JoinInput {
                            stats: &r.stats,
                            classes: &r.classes,
                        },
                        condition,
                        self.work,
                    )?);
                    let children = vec![l.group, r.group];
                    let op = Operator::LogicalJoin(LogicalJoinOp {
                        output_columns: Some(Arc::clone(&output)),
                        naa_author: None,
                        join_type,
                        condition,
                    });
                    match group {
                        Some(group) => {
                            self.memo.add_expr_to_group(
                                group,
                                NewExpr { op, children },
                                self.work,
                            )?;
                        }
                        None => group = Some(self.new_group(op, children)),
                    }
                    split_count += 1;
                }
                subset_count += 1;
                let group = group.expect("a nonempty split list registered a join");
                self.memo.reordered_joins.insert(group);
                let stats = estimate
                    .finish()
                    .expect("a nonempty split list registered a join");
                let props = self.split_props(group, &output, stats);
                if group == root {
                    result = Some(props);
                } else {
                    self.memo.groups[group].logical_props = Some(props);
                    done.insert(subset, self.subset(group));
                    level.push(subset);
                }
                self.work.step()?;
            }
        }
        let result = match result {
            Some(result) => result,
            None => {
                let full = done
                    .get(&whole)
                    .ok_or_else(|| {
                        SqlCompileError::Compilation(
                            "join enumeration lost the complete region".into(),
                        )
                    })?
                    .group;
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
        let produced = props(self.memo, input.group).output_columns.clone();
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

    /// All splits give the same visible equivalences. Keep the unique keys
    /// proved by the chosen representative, which can differ when a match
    /// rather than an inner join is last.
    fn split_props(
        &self,
        group: GroupId,
        output: &[OutputColumn],
        stats: Statistics,
    ) -> LogicalProperties {
        let expr = self.memo.groups[group]
            .logical_exprs
            .last()
            .expect("the subset has a split");
        logical_props::derive_for_expr(expr, self.memo, output.to_vec(), stats)
    }

    /// The projection that turns the joined inputs into the rows of the root,
    /// or `None` if they are the same columns already.
    fn restoring_items(
        &mut self,
        root: GroupId,
        partition: &Partition,
        filter_needs_extra_columns: bool,
    ) -> Result<Option<Vec<ScalarProjectItem>>, SqlCompileError> {
        let outputs = &partition.outputs;
        if !filter_needs_extra_columns && outputs.iter().all(|(output, base)| output == base) {
            return Ok(None);
        }
        let columns = props(self.memo, root).output_columns.clone();
        let mut items = Vec::with_capacity(outputs.len());
        for (column, &(output, base)) in columns.into_iter().zip(outputs) {
            let expr = self.memo.scalars.intern_observed(
                ScalarNode::ColumnRef(base),
                column.value_type,
                self.control,
            )?;
            items.push(ScalarProjectItem {
                expr,
                output_name: column.name,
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
        let stats =
            stats::derive_statistics(&expr, self.memo, self.stats_input, self.work, self.control)?;
        let output = props(self.memo, root).output_columns.clone();
        let props = logical_props::derive_for_expr(&expr, self.memo, output, stats);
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

#[cfg(test)]
mod tests;
