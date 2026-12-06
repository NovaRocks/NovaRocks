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

//! Select a physical plan whose uses of each original read agree on content.
// Design: ADR-0305 (docs/adr/ADR-0305-iceberg-mv-publication-and-query-freshness.md)

use std::collections::{BTreeMap, BTreeSet};

use novarocks_spi::connector::ConnectorExactSemanticRevision;
use novarocks_type_contract::{CompilePhase, PureCompileControl};

use super::cost::CostOptions;
use super::memo::{GroupId, Memo, TotalCost};
use super::operator::{Operator, ScanOp};
use super::optimized_tree::OptimizedOperatorNode;
use super::property::PhysicalPropertySet;
use super::search::SearchContext;
use super::stats_input::OptimizerStatsInput;
use crate::binding::SqlTableBindingId;
use crate::compiler::SqlCompileError;
use crate::planner::payload::SqlScanOccurrence;
use crate::planner::table::{ScanSource, SqlMvReadSelection, SqlScanKind};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum ScanChoice {
    Base(SqlScanOccurrence),
    Publication {
        occurrence: SqlScanOccurrence,
        publication: [u8; 16],
        storage_binding: SqlTableBindingId,
    },
}

impl ScanChoice {
    fn from_scan(scan: &ScanOp) -> Option<Self> {
        let ScanSource::Sql(source) = &scan.table.source;
        if let Some(rewrite) = &scan.mv_rewritten_from {
            return Some(Self::Publication {
                occurrence: rewrite.input_mapping().first()?.occurrence(),
                publication: rewrite.publication_id()?,
                storage_binding: source.binding,
            });
        }
        if source.mv_read_selection() != SqlMvReadSelection::Current
            || source.mv_read_selection_key().is_some()
            || !matches!(
                source.kind,
                SqlScanKind::Data { .. } | SqlScanKind::FrozenInputSet { .. }
            )
        {
            return None;
        }
        SqlScanOccurrence::from_scan(source.binding, &scan.columns).map(Self::Base)
    }
}

#[derive(Clone, Default)]
pub(super) struct ScanRestrictions {
    banned: BTreeSet<ScanChoice>,
    base_only: bool,
}

impl ScanRestrictions {
    pub(super) fn excludes(&self, scan: &ScanOp) -> bool {
        if self.base_only {
            return scan.mv_rewritten_from.is_some();
        }
        ScanChoice::from_scan(scan).is_some_and(|choice| self.banned.contains(&choice))
    }
}

struct SelectedPlan {
    restrictions: ScanRestrictions,
    cost: TotalCost,
    tree: OptimizedOperatorNode,
}

fn best_plan(
    memo: &mut Memo,
    root: GroupId,
    required: &PhysicalPropertySet,
    stats: &OptimizerStatsInput,
    costs: &CostOptions,
    control: &dyn PureCompileControl,
    restrictions: ScanRestrictions,
) -> Result<Option<SelectedPlan>, SqlCompileError> {
    let mut search = SearchContext::new(stats.clone(), costs.clone(), control)
        .with_mv_scan_restrictions(&restrictions);
    let cost = search.optimize_group(memo, root, required)?;
    if cost.is_infinite() {
        return Ok(None);
    }
    let tree = super::extract::extract_best(memo, root, required, &search.winners, control)?;
    drop(search);
    Ok(Some(SelectedPlan {
        restrictions,
        cost,
        tree,
    }))
}

/// A conflicting pair can be excluded by banning either member. Re-cost both
/// branches over the same memo and visit the least expensive remaining plan
/// first. Each branch retains its other member for use with different reads.
pub(super) fn search(
    memo: &mut Memo,
    root: GroupId,
    required: &PhysicalPropertySet,
    stats: &OptimizerStatsInput,
    costs: &CostOptions,
    control: &dyn PureCompileControl,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let mut pending = Vec::new();
    if let Some(initial) = best_plan(
        memo,
        root,
        required,
        stats,
        costs,
        control,
        ScanRestrictions::default(),
    )? {
        pending.push(initial);
    }
    let mut visited = BTreeSet::new();
    while let Some((index, _)) = pending
        .iter()
        .enumerate()
        .min_by(|(_, left), (_, right)| left.cost.total_cmp(&right.cost))
    {
        control.checkpoint(CompilePhase::Validate, 0)?;
        let current = pending.swap_remove(index);
        let Some((left, right)) = conflict(&current.tree, control)? else {
            return Ok(current.tree);
        };
        for choice in [left, right] {
            let mut restrictions = current.restrictions.clone();
            if !restrictions.banned.insert(choice) || !visited.insert(restrictions.banned.clone()) {
                continue;
            }
            if let Some(next) =
                best_plan(memo, root, required, stats, costs, control, restrictions)?
            {
                pending.push(next);
            }
        }
    }
    let base = ScanRestrictions {
        base_only: true,
        ..Default::default()
    };
    best_plan(memo, root, required, stats, costs, control, base)?
        .map(|plan| plan.tree)
        .ok_or_else(|| {
            SqlCompileError::Compilation("MV rewrite has no feasible original plan".into())
        })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Endpoint<'a> {
    Observed,
    Historical(&'a ConnectorExactSemanticRevision),
}

fn conflict(
    tree: &OptimizedOperatorNode,
    control: &dyn PureCompileControl,
) -> Result<Option<(ScanChoice, ScanChoice)>, SqlCompileError> {
    let mut reads: BTreeMap<_, (_, ScanChoice)> = BTreeMap::new();
    let mut stack = vec![tree];
    while let Some(node) = stack.pop() {
        control.checkpoint(CompilePhase::Validate, 0)?;
        stack.extend(&node.children);
        let Operator::PhysicalScan(scan) = &node.op else {
            continue;
        };
        let Some(choice) = ScanChoice::from_scan(scan) else {
            continue;
        };
        let (binding, endpoint) = if let Some(rewrite) = &scan.mv_rewritten_from {
            let [mapping] = rewrite.input_mapping() else {
                return Err(SqlCompileError::Compilation(
                    "MV rewrite has an invalid original read mapping".into(),
                ));
            };
            let input = rewrite
                .publication_inputs()
                .iter()
                .find(|input| input.occurrence_id() == mapping.definition_occurrence_id())
                .ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "MV rewrite has no selected publication input".into(),
                    )
                })?;
            let endpoint = if input.equivalent_observed_revision().is_some() {
                Endpoint::Observed
            } else {
                Endpoint::Historical(input.relation().revision())
            };
            (mapping.occurrence().binding(), endpoint)
        } else {
            let ScanChoice::Base(occurrence) = &choice else {
                unreachable!()
            };
            (occurrence.binding(), Endpoint::Observed)
        };
        if let Some((previous, previous_choice)) = reads.get(&binding) {
            if *previous != endpoint {
                return Ok(Some((previous_choice.clone(), choice)));
            }
        } else {
            reads.insert(binding, (endpoint, choice));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
