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

//! SQL facade for the single neutral physical input-order liveness author.
//!
//! SQL resolves optional RF waits before publication. Frozen-plan validation
//! checks the same C/B model without granting any optional downgrade.
pub(super) use novarocks_physical_plan::wait_graph::{WaitGraph, WaitGraphError};

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    optimizer::stats_input::StatsSource,
    planner::physical::{PhysicalPlanNode, PlannerConfidence},
};
use arrow::datatypes::DataType;
use novarocks_failure_contract::BoundedDetail;
use novarocks_physical_plan::{
    AnnotationSubject, CteRootOccurrences, Edge, EdgeId, Fragment, FragmentId, PlanAnnotation,
    wait_graph::{CteWaitCandidate, CteWaitPriority, CycleWitness},
};
use novarocks_type_contract::CompileCheckpoints;

const RETAINED_CTE_ANNOTATION: &str = "cte.retained_output";

pub(super) struct ProducerEstimate {
    rows: Option<f64>,
    widths: Vec<ColumnWidth>,
}

struct ColumnWidth {
    fixed: Option<f64>,
    reported: Option<(StatsSource, f64)>,
}

impl ProducerEstimate {
    pub(super) fn from_plan(
        plan: &PhysicalPlanNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, WaitGraphError> {
        let stats = &plan.stats;
        let rows = (stats.row_count_confidence >= PlannerConfidence::Estimated)
            .then(|| valid_size(stats.output_row_count))
            .flatten();
        let mut widths = Vec::with_capacity(plan.output_columns.len());
        for column in &plan.output_columns {
            work.step()?;
            let fixed = match column.value_type.data_type() {
                DataType::Boolean => Some(1.0 / 8.0),
                DataType::Null => Some(0.0),
                DataType::FixedSizeBinary(width) => u32::try_from(*width).ok().map(f64::from),
                other => other.primitive_width().map(|width| width as f64),
            };
            let reported = stats
                .column_statistics
                .get(&column.column_id)
                .and_then(|stat| {
                    Some((
                        stat.reported_width_source?,
                        valid_size(stat.average_row_size)?,
                    ))
                });
            widths.push(ColumnWidth { fixed, reported });
        }
        Ok(Self { rows, widths })
    }
}

fn valid_size(value: f64) -> Option<f64> {
    (value.is_finite() && value >= 0.0).then_some(value)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum CostBasis {
    Reported(Option<StatsSource>),
    FixedCarrier,
}

#[derive(Clone, Copy, Debug)]
enum SelectionCost {
    Bytes(f64, CostBasis),
    EdgeOrder,
}

/// Keep the selected producer's cumulative position set across all SCCs.
/// The physical graph supplies legality, structural priority and necessity.
pub(super) struct RetainedCteChoices<'a> {
    fragments: &'a BTreeMap<FragmentId, Fragment>,
    edges: &'a BTreeMap<EdgeId, Edge>,
    estimates: &'a BTreeMap<FragmentId, ProducerEstimate>,
    occurrences: BTreeMap<FragmentId, CteRootOccurrences>,
    dependencies: BTreeMap<EdgeId, (FragmentId, BTreeSet<usize>)>,
    covered: BTreeMap<FragmentId, BTreeSet<usize>>,
    reasons: BTreeMap<EdgeId, (CteWaitPriority, SelectionCost, BoundedDetail)>,
}

impl<'a> RetainedCteChoices<'a> {
    pub(super) fn new(
        fragments: &'a BTreeMap<FragmentId, Fragment>,
        edges: &'a BTreeMap<EdgeId, Edge>,
        estimates: &'a BTreeMap<FragmentId, ProducerEstimate>,
    ) -> Self {
        Self {
            fragments,
            edges,
            estimates,
            occurrences: BTreeMap::new(),
            dependencies: BTreeMap::new(),
            covered: BTreeMap::new(),
            reasons: BTreeMap::new(),
        }
    }

    fn record_dependencies(
        &mut self,
        candidate: &CteWaitCandidate,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), WaitGraphError> {
        use std::collections::btree_map::Entry;

        let Entry::Vacant(dependencies) = self.dependencies.entry(candidate.edge) else {
            return Ok(());
        };
        let edge = self
            .edges
            .get(&candidate.edge)
            .ok_or(WaitGraphError::MissingEdge(candidate.edge))?;
        let producer = candidate.producer;
        let occurrences = match self.occurrences.entry(producer.fragment) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let fragment = self
                    .fragments
                    .get(&producer.fragment)
                    .ok_or(WaitGraphError::MissingFragment(producer.fragment))?;
                let root = fragment
                    .nodes()
                    .get(&producer.node)
                    .ok_or(WaitGraphError::MissingNode(producer))?;
                entry.insert(CteRootOccurrences::build_observed(
                    &root.output.columns,
                    work,
                )?)
            }
        };
        let ordinals = occurrences
            .dependency_ordinals_observed(&edge.source.projection, &edge.partitioning, work)?
            .ok_or(WaitGraphError::InvalidCteWaitSelection(candidate.edge))?;
        dependencies.insert((producer.fragment, ordinals));
        Ok(())
    }

    pub(super) fn select(
        &mut self,
        witness: &CycleWitness,
        candidates: &[CteWaitCandidate],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<EdgeId, WaitGraphError> {
        for candidate in candidates {
            work.step()?;
            self.record_dependencies(candidate, work)?;
        }
        let selected = match self.compare(candidates, work, CostBasis::Reported(None))? {
            Some(selected) => Some(selected),
            None => self.compare(candidates, work, CostBasis::FixedCarrier)?,
        };
        let (edge, cost) = selected.unwrap_or_else(|| {
            let edge = candidates
                .iter()
                .map(|candidate| candidate.edge)
                .min()
                .expect("physical wait graph supplied legal CTE candidates");
            (edge, SelectionCost::EdgeOrder)
        });
        let candidate = candidates
            .iter()
            .find(|candidate| candidate.edge == edge)
            .expect("selected edge belongs to the original witness");
        let (producer, ordinals) = &self.dependencies[&edge];
        let covered = self.covered.entry(*producer).or_default();
        for ordinal in ordinals {
            work.step()?;
            covered.insert(*ordinal);
        }
        let proof = BoundedDetail::truncating_display(format_args!("{witness:?}"));
        self.reasons.insert(edge, (candidate.priority, cost, proof));
        Ok(edge)
    }

    fn compare(
        &self,
        candidates: &[CteWaitCandidate],
        work: &mut CompileCheckpoints<'_>,
        mut basis: CostBasis,
    ) -> Result<Option<(EdgeId, SelectionCost)>, WaitGraphError> {
        let mut best: Option<(f64, EdgeId)> = None;
        for candidate in candidates {
            work.step()?;
            let (producer, ordinals) = &self.dependencies[&candidate.edge];
            let Some(estimate) = self.estimates.get(producer) else {
                return Ok(None);
            };
            let Some(rows) = estimate.rows else {
                return Ok(None);
            };
            let prior = self.covered.get(producer);
            let mut width = 0.0;
            for ordinal in ordinals {
                work.step()?;
                if prior.is_some_and(|seen| seen.contains(ordinal)) {
                    continue;
                }
                let Some(column) = estimate.widths.get(*ordinal) else {
                    return Ok(None);
                };
                match (&mut basis, column) {
                    (
                        CostBasis::FixedCarrier,
                        ColumnWidth {
                            fixed: Some(value), ..
                        },
                    ) => {
                        width += value;
                    }
                    (
                        CostBasis::Reported(shared),
                        ColumnWidth {
                            reported: Some((source, value)),
                            ..
                        },
                    ) if shared.is_none() || *shared == Some(*source) => {
                        *shared = Some(*source);
                        width += value;
                    }
                    _ => return Ok(None),
                }
            }
            let Some(bytes) = valid_size(width).and_then(|width| valid_size(rows * width)) else {
                return Ok(None);
            };
            if best.is_none_or(|(old, edge)| (bytes, candidate.edge) < (old, edge)) {
                best = Some((bytes, candidate.edge));
            }
        }
        Ok(best.map(|(bytes, edge)| (edge, SelectionCost::Bytes(bytes, basis))))
    }

    pub(super) fn annotations(
        &self,
        retained: &BTreeMap<EdgeId, BoundedDetail>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Vec<PlanAnnotation>, WaitGraphError> {
        let mut final_layouts = BTreeMap::<FragmentId, BTreeSet<usize>>::new();
        for edge in retained.keys() {
            let (producer, ordinals) = &self.dependencies[edge];
            let layout = final_layouts.entry(*producer).or_default();
            for ordinal in ordinals {
                work.step()?;
                layout.insert(*ordinal);
            }
        }
        let mut annotations = Vec::new();
        for (&producer, root_ordinals) in &final_layouts {
            work.step()?;
            annotations.push(PlanAnnotation {
                subject: AnnotationSubject::Plan,
                key: RETAINED_CTE_ANNOTATION.into(),
                value: BoundedDetail::truncating_display(format_args!(
                    "producer=f{} columns={} root_ordinals={root_ordinals:?}",
                    producer.get(),
                    root_ordinals.len(),
                ))
                .into_string()
                .into_boxed_str(),
            });
        }
        for (&edge, necessity) in retained {
            work.step()?;
            let (priority, cost, witness) = &self.reasons[&edge];
            let cost = match cost {
                SelectionCost::Bytes(bytes, basis) => {
                    format!("added_bytes={bytes} basis={basis:?}")
                }
                SelectionCost::EdgeOrder => {
                    "fallback=edge-id (incomplete or incomparable statistics)".to_string()
                }
            };
            annotations.push(PlanAnnotation {
                subject: AnnotationSubject::Plan,
                key: RETAINED_CTE_ANNOTATION.into(),
                value: format!(
                    "edge={} priority={priority:?} {cost} selection={witness} restoration={necessity}",
                    edge.get(),
                ).into_boxed_str(),
            });
        }
        Ok(annotations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_physical_plan::{NodeId, wait_graph::OperatorRef};
    use novarocks_type_contract::CompilePhase;

    fn candidate(edge: u32, producer: u32) -> CteWaitCandidate {
        CteWaitCandidate {
            edge: EdgeId::new(edge),
            priority: CteWaitPriority::GatedInput,
            producer: OperatorRef {
                fragment: FragmentId::new(producer),
                node: NodeId::new(1),
            },
            receiver: OperatorRef {
                fragment: FragmentId::new(0),
                node: NodeId::new(edge),
            },
        }
    }

    fn select(
        row_counts: [Option<f64>; 2],
        widths: [Option<f64>; 2],
        prior: &[usize],
    ) -> (EdgeId, SelectionCost) {
        let candidates = [candidate(10, 1), candidate(20, 2)];
        let reported = |value: Option<f64>| ColumnWidth {
            fixed: None,
            reported: value.map(|width| (StatsSource::TestFixture, width)),
        };
        let estimates = BTreeMap::from([
            (
                FragmentId::new(1),
                ProducerEstimate {
                    rows: row_counts[0],
                    widths: vec![reported(widths[0]), reported(Some(2.0))],
                },
            ),
            (
                FragmentId::new(2),
                ProducerEstimate {
                    rows: row_counts[1],
                    widths: vec![reported(widths[1])],
                },
            ),
        ]);
        let fragments = BTreeMap::new();
        let edges = BTreeMap::new();
        let mut choices = RetainedCteChoices::new(&fragments, &edges, &estimates);
        choices.dependencies = BTreeMap::from([
            (
                candidates[0].edge,
                (FragmentId::new(1), BTreeSet::from([0, 1])),
            ),
            (
                candidates[1].edge,
                (FragmentId::new(2), BTreeSet::from([0])),
            ),
        ]);
        choices
            .covered
            .insert(FragmentId::new(1), prior.iter().copied().collect());
        let control = crate::compiler::SqlCompileControl::unbounded();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let witness = CycleWitness {
            nodes: Box::default(),
            edges: Box::default(),
        };
        let selected = choices.select(&witness, &candidates, &mut work).unwrap();
        (selected, choices.reasons[&selected].1)
    }

    #[test]
    fn cte_wait_graph_compares_incremental_width_and_uses_stable_group_fallback() {
        let rows = [Some(10.0), Some(10.0)];
        let left = EdgeId::new(10);
        let right = EdgeId::new(20);
        assert_eq!(select(rows, [Some(12.0), Some(8.0)], &[]).0, right);
        assert_eq!(select(rows, [Some(6.0), Some(10.0)], &[]).0, left);
        assert_eq!(select(rows, [Some(6.0), Some(8.0)], &[]).0, left);
        let partial = select(rows, [Some(12.0), Some(8.0)], &[0]);
        assert_eq!(partial.0, left);
        assert!(matches!(
            partial.1,
            SelectionCost::Bytes(20.0, CostBasis::Reported(_))
        ));
        let reused = select(rows, [None, Some(8.0)], &[0, 1]);
        assert!(matches!(
            reused.1,
            SelectionCost::Bytes(0.0, CostBasis::Reported(_))
        ));
        for fallback in [
            select(rows, [Some(12.0), None], &[]),
            select([Some(10.0), None], [Some(12.0), Some(8.0)], &[]),
            select(rows, [Some(f64::MAX), Some(8.0)], &[]),
        ] {
            assert_eq!(fallback.0, left);
            assert!(matches!(fallback.1, SelectionCost::EdgeOrder));
        }
    }
}
