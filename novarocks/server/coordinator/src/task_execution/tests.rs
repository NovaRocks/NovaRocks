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

//! Original frozen graph and manifest contracts, preserved through logical cutover.

use super::creation::tests as creation_tests;
use novarocks_attempt::{effect::OperationIntent, input::OperationReply};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination::error::TaskExecutionError;
use novarocks_coordination::graph::StaticSinkTarget;
use novarocks_coordination::graph::{
    TaskGraph, TaskNode, TaskPlanFacts, TaskPlanSource, build_task_graph_from_manifest,
};
use novarocks_coordination::placement::{SchedulingPlan, TaskPlacement};
use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
};
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::task_execution::{OperationKind, TaskIdentity};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, TaskId};
use novarocks_physical_plan::PipelineDopDomain;
use novarocks_proto::novarocks as wire;
use novarocks_query::preparation::artifact::{FragmentId, TaskManifestBinding};
use novarocks_query::preparation::attempt_plan_facts::AttemptPartitionKind;
use novarocks_query::preparation::frozen::FragmentArtifact;
use novarocks_query::preparation::frozen::test_support as frozen_tests;
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::descriptor::encode_task_descriptor;
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

/// The SAME frozen graph used by the old unstarted Harness::new(&[0], &[0], 64).
/// This creates no Task execution, round, status source or protocol work.
/// The public stage numbers of the chain, whose last fragment is the root.
pub(crate) fn chain_numbers() -> novarocks_sql::compiler::FragmentNumbers {
    novarocks_sql::compiler::FragmentNumbers::in_order(
        [ROOT_FRAGMENT, MIDDLE_FRAGMENT, LEAF_FRAGMENT]
            .map(novarocks_physical_plan::FragmentId::new)
            .into(),
    )
}

pub(crate) fn unstarted_chain_graph() -> TaskGraph {
    let schedule = chain_schedule(&[0], &[0]);
    build_graph(&schedule, &chain_edges(), &backends(1), 64)
        .expect("the chain schedule is a legal task graph")
}

pub(crate) fn delivery_chain_graph(
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
) -> TaskGraph {
    let schedule = chain_schedule(&[0], &[1]);
    let mut edges = chain_edges();
    for edge in &mut edges {
        edge.delivery = delivery;
    }
    build_graph(&schedule, &edges, &backends(2), 512)
        .expect("the delivery contract forms the original chain")
}

// A checked Result or single-Stream package. Multi-edge control tests keep
// neutral topology separate and use a real Result package; they do not claim
// admission of a multicast or router executable package.
// FakePlans preserves one frozen fragment per fragment and each instance
// retains its original assignment and ownership geometry.
// The temporary fixture manifest must drop before callers count original
// per-task Arc aliases.

const LEAF_FRAGMENT: FragmentId = 1;

const MIDDLE_FRAGMENT: FragmentId = 2;

const ROOT_FRAGMENT: FragmentId = 3;

const LEAF_TO_MIDDLE_NODE: i32 = 20;

const MIDDLE_TO_ROOT_NODE: i32 = 30;

const LEAF_TO_ROOT_NODE: i32 = 31;

const SCAN_NODE: i32 = 5;

fn frozen_fragment(
    fragment_id: FragmentId,
    targets: &[StaticSinkTarget],
    padding: usize,
) -> Arc<FragmentArtifact> {
    let target = match targets {
        [target] => Some((
            target.edge(),
            target.target_fragment_id(),
            target.target_exchange_node_id(),
            target.delivery(),
        )),
        _ => None,
    };
    crate::fixtures::static_fragments::frozen_package(
        fragment_id,
        i32::try_from(fragment_id).expect("small fragment") * 100,
        [9; 16],
        PipelineDopDomain {
            min: 1,
            max: 4,
            requires_power_of_two: false,
        },
        target,
        padding,
    )
}

fn edge_sink(
    fragment_id: FragmentId,
    edges: &[novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
) -> Vec<StaticSinkTarget> {
    edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| edge.source_fragment_id == fragment_id)
        .map(|(ordinal, edge)| {
            StaticSinkTarget::for_test(
                novarocks_physical_plan::EdgeId::new(u32::try_from(ordinal).unwrap()),
                edge.target_fragment_id,
                edge.target_exchange_node_id,
                edge.delivery,
            )
        })
        .collect()
}

fn multicast_sink(
    edges: &[novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
    targets: [(FragmentId, i32); 2],
) -> Vec<StaticSinkTarget> {
    let declared = edge_sink(LEAF_FRAGMENT, edges);
    targets
        .into_iter()
        .map(|(fragment, node)| {
            declared
                .iter()
                .copied()
                .find(|target| {
                    target.target_fragment_id() == fragment
                        && target.target_exchange_node_id() == node
                })
                .unwrap_or_else(|| {
                    StaticSinkTarget::for_test(
                        novarocks_physical_plan::EdgeId::new(u32::MAX),
                        fragment,
                        node,
                        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                    )
                })
        })
        .collect()
}

fn router_sink(
    edges: &[novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
    targets: [(FragmentId, i32); 2],
) -> Vec<StaticSinkTarget> {
    multicast_sink(edges, targets)
}

struct FakePlans<'a> {
    schedule: &'a SchedulingPlan,
    edges: &'a [novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
    padding: usize,
    leaf_sink: Option<Vec<StaticSinkTarget>>,
    frozen: BTreeMap<FragmentId, Arc<FragmentArtifact>>,
}

impl<'a> FakePlans<'a> {
    fn new(
        schedule: &'a SchedulingPlan,
        edges: &'a [novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
        padding: usize,
    ) -> Self {
        Self {
            schedule,
            edges,
            padding,
            leaf_sink: None,
            frozen: BTreeMap::new(),
        }
    }

    /// The same source, with the leaf fragment declaring `sink` instead of
    /// the one its edges imply.
    fn with_leaf_sink(mut self, sink: Vec<StaticSinkTarget>) -> Self {
        self.leaf_sink = Some(sink);
        self
    }
}

impl TaskPlanSource for FakePlans<'_> {
    fn control_topology_targets(&self, fragment_id: FragmentId) -> Option<Vec<StaticSinkTarget>> {
        Some(match (&self.leaf_sink, fragment_id) {
            (Some(targets), LEAF_FRAGMENT) => targets.clone(),
            _ => edge_sink(fragment_id, self.edges),
        })
    }

    fn take_plan(
        &mut self,
        fragment_id: FragmentId,
        instance_index: usize,
    ) -> Result<TaskPlanFacts, novarocks_coordination::creation::GraphError> {
        self.schedule
            .by_fragment
            .get(&fragment_id)
            .and_then(|placements| placements.get(instance_index))
            .ok_or_else(|| {
                novarocks_coordination::creation::GraphError::Schedule(format!(
                    "fragment {fragment_id} has no instance {instance_index}"
                ))
            })?;
        let sink = match (&self.leaf_sink, fragment_id) {
            (Some(sink), LEAF_FRAGMENT) => sink.clone(),
            _ => edge_sink(fragment_id, self.edges),
        };
        let padding = self.padding;
        let fragment = Arc::clone(
            self.frozen
                .entry(fragment_id)
                .or_insert_with(|| frozen_fragment(fragment_id, &sink, padding)),
        );
        Ok(TaskPlanFacts {
            fragment,
            width: NonZeroUsize::new(2).expect("two is nonzero").into(),
        })
    }
}

fn execution_id() -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(0x1234, 0x5678),
        AttemptId::new(1).expect("attempt one is nonzero"),
    )
    .expect("a nonzero query id")
}

fn endpoint(index: usize) -> RuntimeEndpoint {
    RuntimeEndpoint::new("127.0.0.1", 9000 + index as i32).expect("a valid endpoint")
}

fn backends(count: usize) -> BTreeMap<usize, WorkerProcessId> {
    (0..count)
        .map(|index| (index, novarocks_cluster_types::testkit::worker_process_id()))
        .collect()
}

fn placements(
    stage: u32,
    preceding: usize,
    fragment_id: FragmentId,
    backend_indexes: &[usize],
    scan_nodes: &[i32],
) -> Vec<TaskPlacement> {
    backend_indexes
        .iter()
        .enumerate()
        .map(|(instance_index, &worker_index)| TaskPlacement {
            fragment_id,
            instance_index,
            task_key: execution_id().task_key(
                novarocks_execution_types::StageId::new(stage).unwrap(),
                novarocks_execution_types::TaskId::new(
                    u32::try_from(preceding + instance_index + 1).unwrap(),
                )
                .unwrap(),
            ),
            worker_index,
            endpoint: endpoint(worker_index),
            scan_nodes: scan_nodes.to_vec(),
        })
        .collect()
}

fn stream_edge(
    source: FragmentId,
    target: FragmentId,
    node_id: i32,
) -> novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts {
    novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts {
        source_fragment_id: source,
        target_fragment_id: target,
        target_exchange_node_id: node_id,
        partition_kind: AttemptPartitionKind::Hash,
        delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
    }
}

fn chain_schedule(leaf_backends: &[usize], middle_backends: &[usize]) -> SchedulingPlan {
    let mut by_fragment = BTreeMap::new();
    by_fragment.insert(
        LEAF_FRAGMENT,
        placements(1, 0, LEAF_FRAGMENT, leaf_backends, &[SCAN_NODE]),
    );
    by_fragment.insert(
        MIDDLE_FRAGMENT,
        placements(
            2,
            leaf_backends.len(),
            MIDDLE_FRAGMENT,
            middle_backends,
            &[],
        ),
    );
    by_fragment.insert(
        ROOT_FRAGMENT,
        placements(
            3,
            leaf_backends.len() + middle_backends.len(),
            ROOT_FRAGMENT,
            &[0],
            &[],
        ),
    );
    let root = by_fragment[&ROOT_FRAGMENT][0].clone();
    SchedulingPlan {
        root_fragment_id: ROOT_FRAGMENT,
        by_fragment,
        root_task_key: root.task_key,
        root_worker_index: root.worker_index,
    }
}

fn chain_edges() -> Vec<novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts> {
    vec![
        stream_edge(LEAF_FRAGMENT, MIDDLE_FRAGMENT, LEAF_TO_MIDDLE_NODE),
        stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
    ]
}

fn multicast_edges() -> Vec<novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts> {
    vec![
        stream_edge(LEAF_FRAGMENT, MIDDLE_FRAGMENT, LEAF_TO_MIDDLE_NODE),
        stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
        stream_edge(LEAF_FRAGMENT, ROOT_FRAGMENT, LEAF_TO_ROOT_NODE),
    ]
}

fn descriptor_of(
    graph: &TaskGraph,
    task_id: TaskId,
) -> novarocks_execution::task_execution::TaskDescriptor {
    graph
        .seed(task_id)
        .expect("a built graph owns every creation seed")
        .descriptor()
        .expect("a built graph derives every descriptor")
}

fn frozen_deployments(graph: TaskGraph) -> BTreeMap<TaskId, wire::TaskDescriptor> {
    let (_graph, seeds) = graph.into_seeds();
    seeds
        .into_iter()
        .map(|(task_id, seed)| {
            let priced = seed
                .size_without_projection()
                .expect("a seed prices its creation");
            let parts = seed.freeze(priced).expect("a seed freezes at its price");
            let deployment = wire::TaskDescriptor::decode(parts.deployment().bytes().clone())
                .expect("frozen deployment decodes");
            (task_id, deployment)
        })
        .collect()
}

#[test]
fn every_instance_of_one_fragment_shares_its_frozen_plan_and_keeps_its_own_deployment() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0, 1, 2], &[0, 1]);
    let freezes = frozen_tests::freezes_on_this_thread();
    let deployment_freezes = creation_tests::deployment_freezes_on_this_thread();
    let graph = build_graph(&schedule, &chain_edges(), &processes, 64).expect("a legal graph");
    assert_eq!(
        frozen_tests::freezes_on_this_thread() - freezes,
        3,
        "each of the three fragments is frozen once, however many instances it has"
    );
    assert_eq!(
        creation_tests::deployment_freezes_on_this_thread(),
        deployment_freezes,
        "building the graph freezes no deployment"
    );

    let tasks = graph
        .tasks()
        .map(|task| (task.task_id(), task.fragment_id(), task.instance_index()))
        .collect::<Vec<_>>();
    assert_eq!(tasks.len(), 6, "three leaves, two middles, one root");
    for &(left, left_fragment, _) in &tasks {
        for &(right, right_fragment, _) in &tasks {
            let shared = Arc::ptr_eq(
                graph.seed(left).expect("a seed").fragment(),
                graph.seed(right).expect("a seed").fragment(),
            );
            assert_eq!(
                shared,
                left_fragment == right_fragment,
                "instances share exactly their own fragment's frozen plan"
            );
        }
    }

    let expected = graph
        .tasks()
        .map(|task| (task.task_id(), task.identity(), task.node_execution()))
        .collect::<Vec<_>>();
    let deployments = frozen_deployments(graph);
    for (task_id, identity, node_execution) in expected {
        let decoded = novarocks_rpc_codec::descriptor::decode_task_descriptor(
            &deployments[&task_id],
            novarocks_rpc_codec::FieldPath::root("deployment"),
        )
        .unwrap();
        assert_eq!(decoded.identity(), identity);
        assert_eq!(decoded.node_execution(), node_execution);
        assert_eq!(decoded.task_key(), identity.task_key());
    }
    assert_eq!(
        creation_tests::deployment_freezes_on_this_thread() - deployment_freezes,
        tasks.len()
    );
}

#[test]
fn a_fragment_is_frozen_once_however_many_instances_it_has() {
    for leaves in [1_usize, 3, 16, 64] {
        let processes = backends(3);
        let leaf_backends = (0..leaves).map(|index| index % 3).collect::<Vec<_>>();
        let schedule = chain_schedule(&leaf_backends, &[0, 1]);
        let freezes = frozen_tests::freezes_on_this_thread();
        let graph = build_graph(&schedule, &chain_edges(), &processes, 64).expect("a legal graph");
        assert_eq!(
            frozen_tests::freezes_on_this_thread() - freezes,
            3,
            "{leaves} leaf instances still freeze exactly the three fragments"
        );
        let leaf_tasks = graph
            .tasks()
            .filter(|task| task.fragment_id() == LEAF_FRAGMENT)
            .map(TaskNode::task_id)
            .collect::<Vec<_>>();
        assert_eq!(leaf_tasks.len(), leaves);
        let shared = graph.seed(leaf_tasks[0]).expect("a leaf seed").fragment();
        for task in &leaf_tasks {
            let fragment = graph.seed(*task).expect("a leaf seed").fragment();
            assert!(Arc::ptr_eq(fragment, shared));
            assert!(fragment.content().shares_backing_with(shared.content()));
        }
        assert_eq!(
            Arc::strong_count(shared),
            leaves,
            "the static plan is held once per leaf task and by nothing else"
        );
    }
}

#[test]
fn manifest_projection_keeps_creation_seeds_with_their_exact_quotes() {
    use novarocks_execution_types::operation::OperationEnvelope;

    let schedule = chain_schedule(&[0, 1], &[1]);
    let graph = build_graph(&schedule, &chain_edges(), &backends(2), 64).expect("manifest graph");
    let root = graph.root_identity();
    let edges = graph.edges().cloned().collect::<Vec<_>>();
    let mut next = NonZeroU64::new(10).unwrap();
    let (frozen, mut originals) = graph
        .into_attempt_graph(
            &mut next,
            novarocks_execution_types::OperationWaitCaps::DEFAULT
                .for_kind(OperationKind::CreateTask),
        )
        .expect("Core projection");
    assert_eq!(frozen.root, root);
    assert_eq!(frozen.edges.len(), edges.len());
    assert_eq!(next.get(), 10 + frozen.tasks.len() as u64);
    for edge in edges {
        let projected = &frozen.edges[&edge.edge_id()];
        assert_eq!(projected.destination_node, edge.destination_node_id());
        assert_eq!(&*projected.producers, edge.producers());
        assert_eq!(&*projected.destinations, edge.destinations());
        assert_eq!(projected.delivery, edge.delivery());
    }
    for task in frozen.tasks.values() {
        let original = originals
            .remove(&task.creation.resource)
            .expect("one original per Task");
        assert_eq!(original.seed.identity(), task.identity);
        assert_eq!(original.seed.node_execution(), task.node_execution);
        assert_eq!(original.seed.split_plan_nodes(), &*task.split_plan_nodes);
        assert_eq!(
            original.deployment_bytes,
            encode_task_descriptor(&original.seed.descriptor().unwrap()).encoded_len()
        );
        let parts = original
            .seed
            .freeze(original.deployment_bytes)
            .expect("same priced creation");
        let envelope = OperationEnvelope::with_default_wait(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationKind::CreateTask,
        );
        let intent =
            novarocks_coordination::creation::CreateTaskIntent::new(envelope, task.identity, parts);
        assert_eq!(
            task.creation.size.request,
            novarocks_rpc_codec::operation::wire_size::batch_item(
                novarocks_rpc_codec::operation::wire_size::create(
                    intent.envelope(),
                    intent.parts().fragment().content().len(),
                    intent.parts().deployment().len()
                )
                .unwrap()
            )
            .unwrap()
        );
    }
    assert!(originals.is_empty());
    novarocks_attempt::graph::TaskGraph::from_frozen(frozen)
        .expect("Core accepts the exact manifest topology");
}

pub(super) fn unstarted_multicast_graph() -> TaskGraph {
    multicast_graph(&chain_schedule(&[0, 1], &[1]), &backends(3))
}

fn multicast_graph(
    schedule: &SchedulingPlan,
    processes: &BTreeMap<usize, WorkerProcessId>,
) -> TaskGraph {
    let edges = multicast_edges();
    // Intentionally reverse the graph edge order to prove the binding follows
    // static sink positions, not edge order.
    let leaf_targets = [
        (ROOT_FRAGMENT, LEAF_TO_ROOT_NODE),
        (MIDDLE_FRAGMENT, LEAF_TO_MIDDLE_NODE),
    ];
    build_protocol_graph(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        schedule,
        &edges,
        processes,
        &mut FakePlans::new(schedule, &edges, 64)
            .with_leaf_sink(multicast_sink(&edges, leaf_targets)),
    )
    .expect("multicast graph")
}

#[test]
fn multicast_sink_edges_bind_actual_graph_ids_and_endpoint_changes_only_deployment() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0, 1], &[1]);
    let graph = multicast_graph(&schedule, &processes);
    let statement_stages =
        novarocks_query::preparation::statement_plan::statement_stages(&graph, &chain_numbers());
    let leaf_stage = graph
        .tasks()
        .find(|task| task.fragment_id() == LEAF_FRAGMENT)
        .unwrap()
        .stage_id();
    let middle_stage = graph
        .tasks()
        .find(|task| task.fragment_id() == MIDDLE_FRAGMENT)
        .unwrap()
        .stage_id();
    let root_stage = graph.root_identity().stage_id();
    let stage = |id| {
        statement_stages
            .iter()
            .find(|stage| stage.stage == id)
            .unwrap()
    };
    assert!(stage(leaf_stage).table_scan);
    assert_eq!(stage(middle_stage).upstream.as_ref(), &[leaf_stage]);
    assert_eq!(
        stage(root_stage).upstream.as_ref(),
        &[middle_stage, leaf_stage]
    );
    let leaves = graph
        .tasks()
        .filter(|task| task.fragment_id() == LEAF_FRAGMENT)
        .map(TaskNode::task_id)
        .collect::<Vec<_>>();
    assert_eq!(leaves.len(), 2);
    let leaf_fragment = Arc::clone(graph.seed(leaves[0]).expect("leaf seed").fragment());
    assert!(
        Arc::ptr_eq(
            &leaf_fragment,
            graph.seed(leaves[1]).expect("leaf seed").fragment()
        ),
        "placement cannot alter the frozen fragment"
    );
    let first_descriptor = descriptor_of(&graph, leaves[0]);
    let expected = [LEAF_TO_ROOT_NODE, LEAF_TO_MIDDLE_NODE]
        .into_iter()
        .map(|node_id| {
            first_descriptor
                .topology()
                .outbound()
                .iter()
                .find(|edge| edge.destination_node_id().get() == node_id)
                .expect("scheduled edge")
                .edge_id()
                .get()
        })
        .collect::<Vec<_>>();
    assert_eq!(expected, [3, 1]);
    let deployments = frozen_deployments(graph);
    for id in leaves.iter() {
        let mut ids = deployments[id]
            .topology
            .as_ref()
            .unwrap()
            .outbound
            .iter()
            .map(|edge| edge.edge_id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [1, 3]);
    }

    let mut moved = schedule.clone();
    for placement in moved.by_fragment.values_mut().flatten() {
        if placement.worker_index == 1 {
            placement.endpoint = RuntimeEndpoint::new("127.0.0.9", 19099).expect("moved endpoint");
        }
    }
    let moved_graph = multicast_graph(&moved, &processes);
    assert_eq!(
        leaf_fragment.content().bytes(),
        moved_graph
            .seed(leaves[0])
            .expect("moved leaf seed")
            .fragment()
            .content()
            .bytes(),
        "endpoint is absent from the frozen fragment"
    );
    assert_ne!(
        encode_task_descriptor(&first_descriptor).encode_to_vec(),
        encode_task_descriptor(&descriptor_of(&moved_graph, leaves[0])).encode_to_vec(),
        "the task-local topology carries the changed endpoint"
    );
}

#[test]
fn router_route_positions_bind_their_actual_exchange_edge_ids() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0], &[1]);
    let edges = multicast_edges();
    let graph = build_protocol_graph(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &processes,
        &mut FakePlans::new(&schedule, &edges, 64).with_leaf_sink(router_sink(
            &edges,
            [
                (ROOT_FRAGMENT, LEAF_TO_ROOT_NODE),
                (MIDDLE_FRAGMENT, LEAF_TO_MIDDLE_NODE),
            ],
        )),
    )
    .expect("router graph");
    let leaf = graph
        .tasks()
        .find(|task| task.fragment_id() == LEAF_FRAGMENT)
        .map(TaskNode::task_id)
        .expect("leaf task");
    let descriptor = descriptor_of(&graph, leaf);
    let expected = [LEAF_TO_ROOT_NODE, LEAF_TO_MIDDLE_NODE]
        .into_iter()
        .map(|node_id| {
            descriptor
                .topology()
                .outbound()
                .iter()
                .find(|edge| edge.destination_node_id().get() == node_id)
                .expect("router edge")
                .edge_id()
                .get()
        })
        .collect::<Vec<_>>();
    assert_eq!(expected, [3, 1]);
}

fn same_node_targets_bind_distinct_edges(router: bool) {
    let processes = backends(3);
    let schedule = chain_schedule(&[0], &[1]);
    // Exchange node IDs are local to their target fragment. Both consumers
    // can legally name node zero, including a CTE multicast or MERGE router.
    let edges = vec![
        stream_edge(LEAF_FRAGMENT, MIDDLE_FRAGMENT, 0),
        stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
        stream_edge(LEAF_FRAGMENT, ROOT_FRAGMENT, 0),
    ];
    let targets = [(ROOT_FRAGMENT, 0), (MIDDLE_FRAGMENT, 0)];
    let graph = build_protocol_graph(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &processes,
        &mut FakePlans::new(&schedule, &edges, 64).with_leaf_sink(if router {
            router_sink(&edges, targets)
        } else {
            multicast_sink(&edges, targets)
        }),
    )
    .expect("same node IDs in different fragments have distinct edges");
    let leaf = graph
        .tasks()
        .find(|task| task.fragment_id() == LEAF_FRAGMENT)
        .map(TaskNode::task_id)
        .expect("leaf task");
    let descriptor = descriptor_of(&graph, leaf);
    let target_stages = [ROOT_FRAGMENT, MIDDLE_FRAGMENT].map(|fragment| {
        graph
            .tasks()
            .find(|task| task.fragment_id() == fragment)
            .expect("target stage")
            .stage_id()
    });
    let expected = target_stages.map(|stage| {
        descriptor
            .topology()
            .outbound()
            .iter()
            .find(|edge| {
                edge.destination_node_id().get() == 0
                    && edge
                        .destinations()
                        .iter()
                        .all(|destination| destination.task().stage_id() == stage)
            })
            .expect("exact target fragment and node")
            .edge_id()
            .get()
    });
    assert_ne!(expected[0], expected[1]);
    assert_eq!(expected, [3, 1]);
}

#[test]
fn cte_multicast_same_node_ids_bind_by_target_fragment() {
    same_node_targets_bind_distinct_edges(false);
}

#[test]
fn merge_router_same_node_ids_bind_by_target_fragment() {
    same_node_targets_bind_distinct_edges(true);
}

#[test]
fn static_sink_unknown_target_fragment_fails_closed() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0], &[1]);
    let edges = vec![
        stream_edge(LEAF_FRAGMENT, MIDDLE_FRAGMENT, 0),
        stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
        stream_edge(LEAF_FRAGMENT, ROOT_FRAGMENT, 0),
    ];
    let error = build_protocol_graph(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &processes,
        &mut FakePlans::new(&schedule, &edges, 64)
            .with_leaf_sink(multicast_sink(&edges, [(ROOT_FRAGMENT, 0), (99, 0)])),
    )
    .expect_err("a static sink cannot guess the target from a reused node ID");
    assert!(
        error
            .to_string()
            .contains("static sink targets absent fragment 99")
    );
}

#[test]
fn a_static_plan_beyond_the_old_descriptor_bound_is_built() {
    let processes = backends(1);
    let schedule = chain_schedule(&[0], &[0]);
    let graph = build_graph(&schedule, &chain_edges(), &processes, 16 * 1024 * 1024 + 1)
        .expect("message and preparation owners govern large immutable plans");
    assert!(graph.stages().len() > 0);
}

#[test]
fn graph_freezes_257_outbound_edges_and_inbound_nodes() {
    let schedule = chain_schedule(&[0], &[0]);
    let mut edges = chain_edges();
    edges.pop();
    edges.extend((0..257).map(|node| stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, node)));

    let graph = build_graph(&schedule, &edges, &backends(1), 0).unwrap();
    assert_eq!(graph.edges().len(), 258);
    let producer = graph
        .tasks()
        .find(|task| task.fragment_id() == MIDDLE_FRAGMENT)
        .unwrap()
        .task_id();
    let consumer = graph
        .tasks()
        .find(|task| task.fragment_id() == ROOT_FRAGMENT)
        .unwrap()
        .task_id();
    let deployment = frozen_deployments(graph);
    let producer_meta = &deployment[&producer];
    assert_eq!(producer_meta.topology.as_ref().unwrap().outbound.len(), 257);
    let consumer_meta = &deployment[&consumer];
    assert_eq!(consumer_meta.topology.as_ref().unwrap().inbound.len(), 257);
}

#[test]
fn graph_binds_wide_membership_and_freezes_scan_nodes() {
    let mut schedule = chain_schedule(&[0], &vec![0; 4_097]);
    schedule.by_fragment.get_mut(&LEAF_FRAGMENT).unwrap()[0].scan_nodes = (0..1_025).collect();
    let graph = build_graph(&schedule, &chain_edges(), &backends(1), 0).unwrap();
    assert_eq!(graph.tasks().len(), 4_099);
    let leaf = graph
        .tasks()
        .find(|task| task.fragment_id() == LEAF_FRAGMENT)
        .unwrap()
        .task_id();
    let root = graph
        .tasks()
        .find(|task| task.fragment_id() == ROOT_FRAGMENT)
        .unwrap()
        .task_id();
    let root_descriptor = descriptor_of(&graph, root);
    assert_eq!(
        root_descriptor.topology().inbound()[0].sources().len(),
        4_097
    );

    let (_, mut seeds) = graph.into_seeds();
    let seed = seeds.remove(&leaf).unwrap();
    assert_eq!(seed.split_plan_nodes().len(), 1_025);
    let lengths = seed.size_without_projection().unwrap();
    let parts = seed.freeze(lengths).unwrap();
    let raw = parts.deployment().bytes().clone();
    let deployment = wire::TaskDescriptor::decode(raw).unwrap();
    let descriptor = novarocks_rpc_codec::descriptor::decode_task_descriptor(
        &deployment,
        novarocks_rpc_codec::FieldPath::root("descriptor"),
    )
    .unwrap();
    assert_eq!(
        descriptor.topology().outbound()[0].destinations().len(),
        4_097
    );
    assert_eq!(descriptor.identity().task_id(), leaf);
}

fn protocol_frozen_fragments(
    schedule: &SchedulingPlan,
    plans: &mut FakePlans<'_>,
) -> Result<BTreeMap<FragmentId, Arc<FragmentArtifact>>, TaskExecutionError> {
    let mut fragments = BTreeMap::new();
    for &fragment in schedule.by_fragment.keys() {
        plans.take_plan(fragment, 0)?;
        fragments.insert(fragment, Arc::clone(&plans.frozen[&fragment]));
    }
    Ok(fragments)
}

#[cfg(novarocks_dev_controls)]
pub(crate) fn activation_manifest(execution: QueryExecutionId) -> TaskManifestBinding {
    let schedule = chain_schedule(&[0, 1], &[0, 1]);
    let edges = chain_edges();
    let mut plans = FakePlans::new(&schedule, &edges, 64);
    let fragments = protocol_frozen_fragments(&schedule, &mut plans).unwrap();
    TaskManifestBinding::protocol_fixture_for_test(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &backends(2),
        fragments,
    )
    .unwrap()
}

fn build_protocol_graph(
    execution: QueryExecutionId,
    coordinator: CoordinatorProcessId,
    schedule: &SchedulingPlan,
    edges: &[novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
    processes: &BTreeMap<usize, WorkerProcessId>,
    plans: &mut FakePlans<'_>,
) -> Result<TaskGraph, TaskExecutionError> {
    let fragments = protocol_frozen_fragments(schedule, plans)?;
    let manifest = TaskManifestBinding::protocol_fixture_for_test(
        execution,
        coordinator,
        schedule,
        edges,
        processes,
        fragments,
    )
    .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?;
    let graph =
        build_task_graph_from_manifest(manifest.graph_inputs(), plans, &super::creation::CREATION)
            .map_err(TaskExecutionError::from);
    // The graph now owns only its original per-task fragment aliases. The
    // temporary fixture template must really retire before callers count them.
    drop(manifest);
    graph
}

fn build_graph(
    schedule: &SchedulingPlan,
    edges: &[novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts],
    processes: &BTreeMap<usize, WorkerProcessId>,
    plan_bytes: usize,
) -> Result<TaskGraph, TaskExecutionError> {
    build_protocol_graph(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        schedule,
        edges,
        processes,
        &mut FakePlans::new(schedule, edges, plan_bytes),
    )
}

#[test]
fn stage_and_task_ids_follow_the_static_schedule_and_reuse_its_kernel_keys() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0, 1], &[1, 2]);
    let graph = build_graph(&schedule, &chain_edges(), &processes, 512).expect("a legal graph");

    // One stage per fragment, in the schedule's own ascending fragment order.
    let stages = graph
        .stages()
        .map(|stage| (stage.stage_id().get(), stage.fragment_id()))
        .collect::<Vec<_>>();
    assert_eq!(
        stages,
        vec![(1, LEAF_FRAGMENT), (2, MIDDLE_FRAGMENT), (3, ROOT_FRAGMENT)]
    );

    // Task ids come from one counter over the attempt and are never reused.
    let ids = graph
        .tasks()
        .map(|task| task.task_id().get())
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);

    for (task, (stage, id)) in graph
        .tasks()
        .zip([(1_i64, 1_i64), (1, 2), (2, 3), (2, 4), (3, 5)])
    {
        let expected = novarocks_cluster_types::UniqueId::new(1, (stage << 32) | id);
        assert_eq!(task.task_key(), expected);
        let descriptor = descriptor_of(&graph, task.task_id());
        assert_eq!(descriptor.task_key(), expected);
    }
}

#[test]
fn every_destination_and_source_names_the_original_task() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0, 1], &[1, 2]);
    let graph = build_graph(&schedule, &chain_edges(), &processes, 512).expect("a legal graph");

    let original = |identity: TaskIdentity| {
        graph
            .task(identity.task_id())
            .expect("the destination is a graph task")
            .identity()
    };

    for task in graph.tasks() {
        let descriptor = descriptor_of(&graph, task.task_id());
        for edge in descriptor.topology().outbound() {
            assert!(!edge.destinations().is_empty());
            for destination in edge.destinations() {
                assert_eq!(destination.task(), original(destination.task()));
                assert_eq!(
                    destination.destination_node_id(),
                    edge.destination_node_id()
                );
            }
        }
        for inbound in descriptor.topology().inbound() {
            for source in inbound.sources() {
                assert_eq!(source.task(), original(source.task()));
            }
            // The producer's sender count and the consumer's expectation are
            // derived once per exchange node, so they cannot disagree; each
            // producer counts at its own position in that union.
            let expected = inbound.expected_sender_count();
            let mut ordinals = BTreeSet::new();
            for producer in inbound.sources() {
                let producer_descriptor = descriptor_of(&graph, producer.task().task_id());
                let edge = producer_descriptor
                    .topology()
                    .outbound()
                    .iter()
                    .find(|edge| edge.destination_node_id() == inbound.node_id())
                    .expect("the producer has an edge into this node");
                assert_eq!(edge.sender_count(), expected);
                assert!(
                    ordinals.insert(edge.sender_ordinal()),
                    "two producers of one node may not count at one position"
                );
            }
        }
    }
}

#[test]
fn a_scheduled_backend_without_a_frozen_process_identity_is_refused() {
    let processes = backends(2);
    let schedule = chain_schedule(&[0, 1], &[0]);
    let edges = chain_edges();
    let fragments =
        protocol_frozen_fragments(&schedule, &mut FakePlans::new(&schedule, &edges, 512))
            .expect("original fragments");
    let error = TaskManifestBinding::protocol_missing_backend_for_test(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &processes,
        fragments,
        1,
    )
    .expect_err("a placement needs a frozen backend process identity");
    assert_eq!(
        error.kind(),
        novarocks_query::preparation::contract::DistributedQueryErrorKind::ContractViolation
    );
    assert!(
        error
            .message()
            .contains("names backend process absent from the frozen endpoint snapshot")
    );
    assert!(error.message().contains(&processes[&1].to_string()));
}

#[test]
fn a_union_node_counts_every_producer_of_every_edge_that_feeds_it() {
    let processes = backends(3);
    let schedule = chain_schedule(&[0, 1, 2], &[1, 2]);
    // The leaves feed the middle and, with the middle, one root node.
    let edges = vec![
        stream_edge(LEAF_FRAGMENT, MIDDLE_FRAGMENT, LEAF_TO_MIDDLE_NODE),
        stream_edge(LEAF_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
        stream_edge(MIDDLE_FRAGMENT, ROOT_FRAGMENT, MIDDLE_TO_ROOT_NODE),
    ];
    let graph = build_graph(&schedule, &edges, &processes, 64).expect("a union graph");
    let root = descriptor_of(&graph, graph.root_task());
    let inbound = root
        .topology()
        .inbound()
        .iter()
        .find(|inbound| inbound.node_id().get() == MIDDLE_TO_ROOT_NODE)
        .expect("the union node");
    assert_eq!(
        inbound.sources().len(),
        5,
        "three leaves and two middles feed the union node"
    );
    let mut ordinals = BTreeSet::new();
    for source in inbound.sources() {
        let producer = descriptor_of(&graph, source.task().task_id());
        let edge = producer
            .topology()
            .outbound()
            .iter()
            .find(|edge| edge.destination_node_id() == inbound.node_id())
            .expect("the producer has an edge into the union node");
        assert_eq!(edge.sender_count(), inbound.expected_sender_count());
        assert!(ordinals.insert(edge.sender_ordinal()));
    }
    assert_eq!(
        ordinals,
        (0..5).collect::<BTreeSet<_>>(),
        "every producer of the union counts at its own position"
    );
}

#[test]
fn original_manifest_and_passive_activation_form_one_attempt_projection() {
    use novarocks_attempt::{
        AttemptCore, Core,
        ids::IdSeed,
        publication::{ProtocolMembership, ProtocolPublication},
    };
    use novarocks_coordination::header::{
        NodeExecutionCreationHeaderFacts, NodeExecutionCreationHeaderSource,
    };
    use novarocks_coordination_types::{AttemptActivationIdentity, MonotonicInstant};
    use novarocks_execution::task_execution::{
        CredentialDomainId, CredentialEpoch, CredentialUpdate, NodeExecutionRef,
    };
    use novarocks_query::preparation::manifest_projection::{
        AttemptManifestProjection, ManifestAttemptInputs,
    };
    use std::time::Duration;

    // The original fixture's exact opaque creation header facts, without its retired
    // QA drive or any Task execution, Work or runtime owner.
    struct FakeCreationHeader;
    impl NodeExecutionCreationHeaderSource for FakeCreationHeader {
        fn facts_for(
            &self,
            _node_execution: NodeExecutionRef,
        ) -> Result<NodeExecutionCreationHeaderFacts, novarocks_coordination::creation::GraphError>
        {
            Ok(NodeExecutionCreationHeaderFacts {
                timing: novarocks_execution_types::testkit::node_execution_timing(),
                identity: novarocks_connector_types::testkit::statement_operation_identity(),
                query_deadline: None,
                catalog_binding: Arc::new(novarocks_rpc_codec::domain::WireContent::new(
                    b"test.catalog",
                    novarocks_proto::catalog::NodeExecutionCatalogAssignment::default(),
                )),
                initial_runtime_filter: Arc::new(novarocks_rpc_codec::domain::WireContent::new(
                    b"test.filter",
                    wire::RuntimeFilterContribution::default(),
                )),
                query_options: Arc::new(novarocks_rpc_codec::domain::WireContent::new(
                    b"test.options",
                    wire::QueryOptions {
                        query_max_run_time_ms: Some(30_000),
                        task_concurrency: Some(1),
                        ..Default::default()
                    },
                )),
                initial_credential: CredentialUpdate::new(
                    CredentialDomainId::new(7),
                    CredentialEpoch::FIRST,
                    Arc::new(
                        novarocks_rpc_codec::domain::WireCredential::decode(
                            &[],
                            novarocks_rpc_codec::FieldPath::root("test.credential"),
                        )
                        .unwrap(),
                    ),
                ),
            })
        }
    }

    let schedule = chain_schedule(&[0, 1], &[1]);
    let edges = chain_edges();
    let processes = backends(2);
    let mut plans = FakePlans::new(&schedule, &edges, 64);
    let fragments = protocol_frozen_fragments(&schedule, &mut plans).unwrap();
    let manifest = TaskManifestBinding::protocol_fixture_for_test(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &schedule,
        &edges,
        &processes,
        fragments,
    )
    .unwrap();
    // Passive values are supplied by the LP activation owner. This test checks
    // their unchanged projection to the original graph.
    let activation = AttemptActivationIdentity::from_parts(1, manifest.execution(), 1);
    let wait_caps = novarocks_execution_types::OperationWaitCaps::DEFAULT;
    let statement_deadline = Some(MonotonicInstant::from_origin(Duration::from_secs(99)));
    let root = manifest.root();
    let plan_seal = manifest.plan();
    let task_count = manifest.tasks().len();
    let roster = manifest
        .node_executions()
        .iter()
        .map(|member| {
            let backend = member.backend();
            (
                member.node_execution(),
                backend.target().descriptor().clone(),
            )
        })
        .collect::<Vec<_>>();
    let mut next = NonZeroU64::new(10).unwrap();
    let mut inputs = ManifestAttemptInputs::freeze(
        &manifest,
        &mut plans,
        novarocks_coordinator_rpc::pricing::transport_limits(TransportBudget::DEFAULT),
        &crate::task_execution::creation::CREATION,
    )
    .unwrap();
    let prices = inputs
        .graph
        .price_creations(wait_caps.for_kind(OperationKind::CreateTask))
        .unwrap();
    let mut prepared = inputs.prepare_publications(prices).unwrap();
    let mut protocol_facts = prepared.publications.protocol_facts.take().unwrap();
    drop(manifest);

    let mut creation_header_preparation =
        CreationHeaderMaterialPreparation::new(novarocks_coordinator_rpc::pricing::price_header);
    creation_header_preparation
        .freeze(
            &FakeCreationHeader,
            roster.iter().map(|row| row.0),
            wait_caps.for_kind(novarocks_execution_types::OperationKind::CreationHeader),
        )
        .unwrap();
    let projected = AttemptManifestProjection::from_prepared_manifest(
        prepared,
        &mut creation_header_preparation,
        AttemptActivationInputs {
            identity: activation,

            ids: IdSeed::new(1, 100),
            initial_now: MonotonicInstant::from_origin(Duration::from_secs(2)),
            lifecycle: novarocks_coordination_types::AttemptLifecyclePolicy {
                completion:
                    novarocks_coordination_types::AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: true,
                observe_task_summaries: false,
            },
            observe_dev_root: false,
            observe_lifecycle_diagnostics: false,
        },
        AttemptPlanPolicy {
            retry: Default::default(),
            wait_caps,
            statement_deadline,
            max_error_duration: Duration::from_secs(30),
        },
        None,
        &mut next,
    )
    .unwrap();
    let plan = &projected.start.plan;
    assert_eq!(projected.start.activation.identity, activation);
    assert_eq!(plan.wait_caps, wait_caps);
    assert_eq!(plan.statement_deadline, statement_deadline);
    assert_eq!(plan.graph.root, root);
    assert_eq!(plan.graph.tasks.len(), task_count);
    assert_eq!(plan.graph.edges.len(), edges.len());
    assert_eq!(plan.headers.len(), roster.len());
    assert!(
        projected
            .backends
            .iter()
            .eq(roster.iter().map(|entry| &entry.1))
    );
    assert_eq!(
        next.get() as usize,
        10 + projected.creations.len() + plan.headers.len()
    );
    assert!(
        projected
            .members
            .iter()
            .map(|member| &member.node_execution)
            .eq(plan.headers.keys())
    );
    for (node_execution, backend) in roster {
        let member = projected
            .members
            .iter()
            .find(|member| member.node_execution == node_execution)
            .unwrap();
        assert_eq!(&member.endpoint, backend.endpoint());
        assert!(
            !projected
                .creations
                .contains_key(&plan.headers[&node_execution].material)
        );
    }
    for task in plan.graph.tasks.values() {
        assert_eq!(
            projected.creations[&task.creation.resource].seed.identity(),
            task.identity
        );
    }
    let initial = ProtocolPublication {
        owner_revision: 0,
        initial_membership: Some(Arc::new(ProtocolMembership {
            writers: plan.writers.clone(),
            summary_sources: plan.summary_sources.clone(),
        })),
        changes: Vec::new(),
        selected_failure: None,
        root_success_sealed: false,
    };
    let mut publication = projected.publications.protocol;
    assert!(
        publication
            .publish_core_batch(activation, &initial)
            .unwrap()
    );
    assert!(
        protocol_facts
            .take_changes(activation, root, plan_seal)
            .unwrap()
            .unwrap()
            .is_initial()
    );

    <Core as AttemptCore>::new(
        projected.start,
        novarocks_coordinator_rpc::pricing::price_task,
    )
    .expect("Core accepts the original wait caps and exact manifest projection");
}

pub(crate) fn start() -> novarocks_attempt::start::AttemptStart {
    use novarocks_attempt::{
        config::FrozenTransportLimits,
        ids::IdSeed,
        start::{
            AttemptStart, FrozenAttemptPlan, FrozenCreation, FrozenHeader, FrozenTask,
            FrozenTaskGraph, OperationSize, PayloadRef,
        },
    };
    use novarocks_coordination_types::{
        AttemptActivation, AttemptActivationIdentity, AttemptCompletionPolicy,
        AttemptLifecyclePolicy, MonotonicInstant,
    };
    use std::time::Duration;
    let positive = |n| NonZeroU64::new(n).unwrap();
    let graph = crate::task_execution::tests::unstarted_chain_graph();
    let root = graph.root_identity();
    let original = graph.task(root.task_id()).unwrap();
    let node_execution = original.node_execution();
    let activation = AttemptActivationIdentity::from_parts(92, root.query_execution_id(), 1);
    AttemptStart {
        activation: AttemptActivation {
            identity: activation,
            policy: AttemptLifecyclePolicy {
                completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: false,
                observe_task_summaries: false,
            },
        },
        plan: FrozenAttemptPlan {
            graph: FrozenTaskGraph {
                root,
                tasks: [(
                    root.task_id(),
                    FrozenTask {
                        identity: root,
                        node_execution,
                        fragment_id: original.fragment_id(),
                        split_plan_nodes: Box::new([]),
                        creation: FrozenCreation {
                            resource: PayloadRef(positive(1)),
                            size: OperationSize {
                                request: 256,
                                reply: 256,
                            },
                        },
                    },
                )]
                .into(),
                stages: [(root.stage_id(), Box::<[_]>::from([root]))].into(),
                edges: Default::default(),
            },
            writers: Default::default(),
            summary_sources: Default::default(),
            wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
            max_error_duration: Duration::from_secs(20),
            statement_deadline: None,
            headers: [(
                node_execution,
                FrozenHeader {
                    material: PayloadRef(positive(2)),
                    size: OperationSize {
                        request: 256,
                        reply: 256,
                    },
                    has_runtime_filter: false,
                },
            )]
            .into(),
            transport: {
                let limits = novarocks_rpc_codec::TransportBudget::DEFAULT.message_limits();
                let field = |control| {
                    let method = novarocks_coordinator_rpc::wire::apply_method(control);
                    novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
                        novarocks_coordinator_rpc::transport::apply_response_limit(limits, method),
                    )
                };
                FrozenTransportLimits {
                    ordinary_request_max_bytes: limits.request_max_bytes(false),
                    ordinary_response_max_bytes: limits.response_max_bytes(false),
                    control_request_max_bytes: limits.request_max_bytes(true),
                    control_response_max_bytes: limits.response_max_bytes(true),
                    ordinary_response_limit_field_bytes: field(false),
                    control_response_limit_field_bytes: field(true),
                }
            },
            retry: Default::default(),
            dynamic_filters: None,
            require_all_task_terminals: false,
        },
        ids: IdSeed::new(1, 100),
        initial_now: MonotonicInstant::from_origin(Duration::ZERO),
        observe_dev_root: false,
        observe_lifecycle_diagnostics: false,
    }
}

// This chain sends no split updates. Every installed scan still publishes
// its actual empty queue, including the closed state at termination.
pub(crate) fn chain_queues(
    nodes: &[novarocks_execution_types::PlanNodeId],
    closed: bool,
) -> novarocks_execution_types::SplitProgressSnapshot {
    nodes
        .iter()
        .copied()
        .map(|plan_node_id| novarocks_execution_types::SplitProgress {
            plan_node_id,
            received_through: None,
            dequeued_through: None,
            queued_items: 0,
            queued_bytes: 0,
            window_bytes: novarocks_rpc_codec::connector_read::SPLIT_QUEUE_WINDOW_BYTES,
            closed,
        })
        .collect()
}

pub(crate) fn accepted(op: &OperationIntent) -> OperationReply {
    use novarocks_attempt::{
        effect::TaskDomainIntent,
        input::{AckPayload, OperationReplyResult},
    };
    use novarocks_execution_types::{
        CreateTaskReceipt, NodeExecutionReceipt, NodeExecutionState, OperationOutcome,
        TaskDomainReceipt, TaskStatus, UpdateTaskReceipt, operation::OperationResult,
    };
    let acknowledgement = match op {
        OperationIntent::CreationHeader { node_execution, .. } => AckPayload::NodeExecution(
            NodeExecutionReceipt::new(*node_execution, NodeExecutionState::Active),
        ),
        OperationIntent::CreateTask { identity, .. } => AckPayload::Create(Box::new(
            CreateTaskReceipt::new(*identity, TaskStatus::created(*identity)),
        )),
        OperationIntent::UpdateTask {
            identity, domain, ..
        } => {
            let receipt = match domain.as_ref() {
                TaskDomainIntent::OpenExchangeEdges { edges } => {
                    TaskDomainReceipt::OpenExchangeEdges {
                        opened: edges.clone(),
                    }
                }
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    TaskDomainReceipt::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    }
                }
                other => panic!(
                    "no split or dynamic input exists in the frozen preinstalled prefix: {other:?}"
                ),
            };
            AckPayload::Update(UpdateTaskReceipt::new(*identity, receipt))
        }
        other => panic!("unexpected operation during initial subscriptions: {other:?}"),
    };

    OperationReply {
        operation_id: op.operation_id(),
        kind: op.kind(),
        result: OperationReplyResult::Worker(OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(acknowledgement),
        }),
    }
}
