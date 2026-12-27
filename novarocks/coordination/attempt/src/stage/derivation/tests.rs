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

//! Every producer observes the original close and open in dependency order.

use super::*;
use crate::{
    graph::TaskGraph,
    start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, FrozenTaskGraph, PayloadRef},
};
use novarocks_execution_types::descriptor::FragmentNodeId;
use novarocks_execution_types::{ExchangeDeliveryRequirement, NodeExecutionRef};
use novarocks_execution_types::{StageId, TaskId};
use std::collections::BTreeMap;
use std::num::NonZeroU64;
fn shared_producers() -> TaskGraph {
    let sample = crate::test_support::remote(1);
    let execution = sample.identity().query_execution_id();
    let coordinator = sample.node_execution().coordinator_process_id();
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::<StageId, Vec<TaskIdentity>>::new();
    let mut ids = Vec::new();
    for value in 1..=4 {
        let stage = StageId::new(if value <= 2 { 1 } else { 2 }).unwrap();
        let task = TaskId::new(value).unwrap();
        let identity = TaskIdentity::new(
            execution,
            stage,
            task,
            crate::test_support::backend(u64::from(value)),
        );
        ids.push(identity);
        tasks.insert(
            task,
            FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(
                    execution,
                    coordinator,
                    identity.worker_process_id(),
                ),
                fragment_id: stage.get(),
                split_plan_nodes: Box::new([]),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(value)).unwrap()),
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
    for value in 1..=2 {
        let edge = ExchangeEdgeId::new(value).unwrap();
        edges.insert(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: ids[2].stage_id(),
                consumer_stage: ids[0].stage_id(),
                destination_node: FragmentNodeId::new(value as i32),
                delivery: ExchangeDeliveryRequirement::DemandDriven,
                producers: ids[2..].into(),
                destinations: Box::from([ids[value as usize - 1]]),
            },
        );
    }
    TaskGraph::from_frozen(FrozenTaskGraph {
        root: ids[0],
        tasks,
        stages: stages
            .into_iter()
            .map(|(key, value)| (key, value.into_boxed_slice()))
            .collect(),
        edges,
    })
    .unwrap()
}
#[test]
fn shared_producer_receives_every_known_close_before_open_for_the_same_destination() {
    let graph = shared_producers();
    let mut tracker = EdgeOpenTracker::from_graph(&graph);

    let destinations = graph
        .tasks()
        .take(2)
        .map(|task| task.identity())
        .collect::<Vec<_>>();
    let mut trace = Vec::new();
    for &d in &destinations {
        let facts = destination(&mut tracker, d, true);
        assert!(
            facts[..2]
                .iter()
                .all(|effect| matches!(effect, DerivedEdgeEffect::Close { .. }))
        );
        assert!(
            facts[2..]
                .iter()
                .all(|effect| matches!(effect, DerivedEdgeEffect::Open { .. }))
        );
        trace.extend(facts);
    }
    assert_eq!(trace.len(), 8);
    for producer in graph.tasks().skip(2).map(|task| task.identity()) {
        for value in 1..=2 {
            let edge = ExchangeEdgeId::new(value).unwrap();
            let destination = destinations[value as usize - 1];
            assert_eq!(
                trace
                    .iter()
                    .filter(|&&effect| effect
                        == DerivedEdgeEffect::Close {
                            producer,
                            edge,
                            destination
                        })
                    .count(),
                1
            );
            assert_eq!(
                trace
                    .iter()
                    .filter(|&&effect| effect == DerivedEdgeEffect::Open { producer, edge })
                    .count(),
                1
            );
        }
    }
}
#[test]
fn decided_edge_still_emits_later_exact_close_and_duplicate_input_adds_no_work() {
    let graph = shared_producers();
    let root = graph.root_identity();
    let mut tracker = EdgeOpenTracker::from_graph(&graph);

    let opened = destination(&mut tracker, root, false);
    assert_eq!(opened.len(), 2);
    assert!(
        opened
            .iter()
            .all(|effect| matches!(effect, DerivedEdgeEffect::Open { .. }))
    );
    let closed = destination(&mut tracker, root, true);
    assert_eq!(closed.len(), 2);
    assert!(
        closed
            .iter()
            .all(|effect| matches!(effect, DerivedEdgeEffect::Close { .. }))
    );
    for _ in 0..10_000 {
        assert!(destination(&mut tracker, root, false).is_empty());
        assert!(destination(&mut tracker, root, true).is_empty());
    }
}
#[test]
fn ordinary_withdrawal_never_opens_or_closes_strict_input_without_real_installation() {
    let (graph, _) = crate::test_support::graph_with_strict_input(false);
    let mut tracker = EdgeOpenTracker::from_graph(&graph);

    let destination = graph.task(TaskId::new(2).unwrap()).unwrap().identity();
    assert!(super::destination(&mut tracker, destination, true).is_empty());
    let trace = super::destination(&mut tracker, destination, false);
    assert_eq!(trace.len(), 1);
    assert_eq!(
        trace[0],
        DerivedEdgeEffect::Open {
            producer: graph.task(TaskId::new(3).unwrap()).unwrap().identity(),
            edge: ExchangeEdgeId::new(2).unwrap()
        }
    );
}
#[test]
fn closing_an_open_destination_retains_original_close_fanout() {
    let graph = shared_producers();
    let mut tracker = EdgeOpenTracker::from_graph(&graph);

    let _open = destination(&mut tracker, graph.root_identity(), false);
    let trace = destination(&mut tracker, graph.root_identity(), true);
    assert_eq!(trace.len(), 2);
    assert!(
        trace
            .iter()
            .all(|effect| matches!(effect, DerivedEdgeEffect::Close { .. }))
    );
    let unknown = ExchangeEdgeId::new(999).unwrap();
    assert!(
        tracker
            .resolve_edge_member(graph.root_identity(), unknown, true)
            .is_err()
    );
}

#[test]
fn only_the_original_producer_can_confirm_a_missing_destination() {
    use crate::domain_tracker::TaskDomainIntentTracker;
    use crate::effect::TaskDomainIntent;
    for installed_first in [true, false] {
        let graph = shared_producers();
        let mut tracker = EdgeOpenTracker::from_graph(&graph);
        let a = graph.root_identity();
        let b = graph.task(TaskId::new(2).unwrap()).unwrap().identity();
        let edge = ExchangeEdgeId::new(1).unwrap();
        tracker.awaiting.get_mut(&edge).unwrap().insert(b);
        tracker
            .edges_of_destination
            .get_mut(&b)
            .unwrap()
            .insert(0, edge);
        let mut producers = [0, 1].map(|_| {
            TaskDomainIntentTracker::new([], [edge])
                .with_exchange_destinations([(edge, a), (edge, b)])
        });
        assert_eq!(destination(&mut tracker, a, true).len(), 2);
        for p in &mut producers {
            p.record(&TaskDomainIntent::CloseExchangeDestination {
                destinations: vec![(edge, a)],
            });
        }
        if installed_first {
            destination(&mut tracker, b, false);
            assert!(!tracker.can_open(edge, &producers[0]));
        }
        producers[0].confirm_withdrawal(&[(edge, a)]);
        if !installed_first {
            assert!(!tracker.can_open(edge, &producers[0]));
            destination(&mut tracker, b, false);
        }
        assert!(tracker.can_open(edge, &producers[0]));
        assert!(!tracker.can_open(edge, &producers[1]));
        destination(&mut tracker, b, true);
        producers[0].record(&TaskDomainIntent::CloseExchangeDestination {
            destinations: vec![(edge, b)],
        });
        assert!(!tracker.can_open(edge, &producers[0]));
    }
}
