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

//! Check how private CTE wait candidates are ranked and grouped.

use super::*;
use novarocks_physical_plan::{NodeId, wait_graph::OperatorRef};
use novarocks_scalar_types::CompilePhase;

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
