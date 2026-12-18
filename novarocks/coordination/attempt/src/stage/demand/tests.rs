// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Consumer release is derived from exact stage facts and coalesced changes.

use super::*;
use crate::start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, FrozenTaskGraph, PayloadRef};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::TaskId;
use novarocks_execution_types::descriptor::FragmentNodeId;
use novarocks_execution_types::{ExchangeDeliveryRequirement, ExchangeEdgeId, TaskIdentity};
use std::num::NonZeroU64;
fn stage(n: u32) -> StageId {
    StageId::new(n).unwrap()
}
pub(crate) fn graph() -> TaskGraph {
    graph_variant(false, false)
}
pub(crate) fn graph_variant(strict_producer: bool, root_producer: bool) -> TaskGraph {
    build_graph(strict_producer, root_producer, false, false)
}
pub(crate) fn graph_two_task_consumer() -> TaskGraph {
    build_graph(false, false, true, false)
}
pub(crate) fn graph_chain() -> TaskGraph {
    build_graph(false, false, false, true)
}
fn build_graph(
    strict_producer: bool,
    root_producer: bool,
    multi_consumer: bool,
    chain: bool,
) -> TaskGraph {
    let sample = crate::test_support::remote(1);
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::<StageId, Vec<TaskIdentity>>::new();
    let mut identities = Vec::new();
    for n in 1..=if multi_consumer { 5 } else { 4 } {
        let id = TaskId::new(n).unwrap();
        let stage = stage(if n == 5 { 1 } else { n });
        let identity = TaskIdentity::new(
            sample.identity().query_execution_id(),
            stage,
            id,
            sample.identity().worker_process_id(),
        );
        identities.push(identity);
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: sample.node_execution(),
                task_key: UniqueId::new(i64::from(n), 1),
                fragment_id: n,
                initial_splits: Box::new([]),
                split_plan_nodes: Box::new([]),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(n)).unwrap()),
                    size: crate::start::OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            },
        );
        stages.entry(stage).or_default().push(identity);
    }
    let mut edges = BTreeMap::new();
    let edge_specs = if chain {
        vec![(1, 2, 1), (2, 3, 2)]
    } else {
        vec![
            (1, 2, 1),
            (2, 2, 3),
            (3, 2, 1),
            (4, 4, if strict_producer { 2 } else { 1 }),
        ]
    };
    for (n, producer, consumer) in edge_specs {
        let edge = ExchangeEdgeId::new(n).unwrap();
        edges.insert(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: stage(producer),
                consumer_stage: stage(consumer),
                destination_node: FragmentNodeId::new(n as i32),
                delivery: if n == 4 && strict_producer {
                    ExchangeDeliveryRequirement::MustDrain
                } else {
                    ExchangeDeliveryRequirement::DemandDriven
                },
                producers: Box::from([identities[producer as usize - 1]]),
                destinations: Box::from([identities[consumer as usize - 1]]),
            },
        );
    }
    TaskGraph::from_frozen(FrozenTaskGraph {
        root: identities[usize::from(root_producer)],
        tasks,
        stages: stages
            .into_iter()
            .map(|(id, tasks)| (id, tasks.into_boxed_slice()))
            .collect(),
        edges,
    })
    .unwrap()
}
#[test]
fn checked_rows_track_current_predicate_while_unchecked_rows_and_unrelated_changes_do_not_restart()
{
    let observations = StageDemandObservations::new(&graph());
    observations.begin(stage(2)).unwrap();
    assert_eq!(observations.next_consumer(), Some(stage(1)));
    assert!(observations.check_next(stage(1), true).unwrap());
    assert_eq!(observations.all_consumers_released(), None);
    observations.stage_changed(stage(3), true); // Not checked yet.
    observations.stage_changed(stage(1), false); // Correct the already checked row.
    for _ in 0..1000 {
        observations.stage_changed(stage(4), true);
        observations.stage_changed(stage(4), false);
    }
    assert_eq!(observations.next_consumer(), Some(stage(3)));
    assert!(observations.check_next(stage(3), true).unwrap());
    assert_eq!(observations.next_consumer(), None); // Repeated edge to C1 did not add a second row.
    assert_eq!(observations.all_consumers_released(), Some(false));
    observations.stage_changed(stage(1), true);
    observations.stage_changed(stage(1), true);
    assert_eq!(observations.all_consumers_released(), Some(true));
    observations.stage_changed(stage(3), false);
    assert_eq!(observations.all_consumers_released(), Some(false));
    observations.stage_changed(stage(3), true);
    assert_eq!(observations.all_consumers_released(), Some(true));
}
#[test]
fn finishing_false_proof_allows_independent_producer_and_reuses_fixed_rows_without_stale_truth() {
    let observations = StageDemandObservations::new(&graph());
    let allocation = observations.state.borrow().checked.as_ptr();
    observations.begin(stage(2)).unwrap();
    observations.check_next(stage(1), false).unwrap();
    observations.check_next(stage(3), true).unwrap();
    assert_eq!(observations.all_consumers_released(), Some(false));
    assert!(observations.begin(stage(4)).is_err());
    assert_eq!(observations.producer(), Some(stage(2)));
    observations.finish();
    observations.begin(stage(4)).unwrap();
    assert_eq!(observations.all_consumers_released(), None);
    observations.check_next(stage(1), true).unwrap();
    assert_eq!(observations.all_consumers_released(), Some(true));
    observations.finish();
    observations.begin(stage(2)).unwrap();
    observations.stage_changed(stage(1), false); // Old epoch's checked row is not adopted.
    observations.check_next(stage(1), true).unwrap();
    observations.check_next(stage(3), true).unwrap();
    assert_eq!(observations.all_consumers_released(), Some(true));
    assert_eq!(observations.state.borrow().checked.as_ptr(), allocation);
    assert_eq!(observations.state.borrow().checked.len(), 4);
}
#[test]
fn stage_changes_coalesce_and_unknown_producer_or_wrong_row_cannot_authorize_empty_truth() {
    let observations = StageDemandObservations::new(&graph());
    for _ in 0..1000 {
        observations.stage_changed(stage(1), true);
    }
    assert!(observations.has_pending_parents());
    assert_eq!(observations.next_parent(), Some(stage(1)));
    assert_eq!(observations.next_parent(), None);
    observations.stage_changed(stage(3), true);
    observations.stage_changed(stage(3), false);
    assert!(!observations.has_pending_parents());
    assert!(observations.begin(stage(1)).is_err()); // Real stage, no frozen consumers.
    assert!(observations.begin(stage(99)).is_err());
    assert_eq!(observations.producer(), None);
    assert_eq!(observations.all_consumers_released(), None);
    observations.begin(stage(2)).unwrap();
    assert!(observations.check_next(stage(3), true).is_err());
    assert_eq!(observations.next_consumer(), Some(stage(1)));
}
#[test]
fn exhausted_local_proof_tag_refuses_without_wrapping_or_replacing_original_state() {
    let observations = StageDemandObservations::new(&graph());
    observations.state.borrow_mut().next_epoch = u128::MAX;
    assert!(observations.begin(stage(2)).is_err());
    assert_eq!(observations.producer(), None);
    assert_eq!(observations.state.borrow().next_epoch, u128::MAX);
}
