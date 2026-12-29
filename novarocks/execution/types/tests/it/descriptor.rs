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

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::task_execution::descriptor::{
    DescriptorError, ExchangeDestination, ExchangeEdge, ExchangeInbound, ExchangeSource,
    ExchangeTopology, TaskDescriptor,
};
use novarocks_execution_types::task_execution::domain::ExchangeEdgeId;
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{DataStreamPartitionType, FragmentNodeId, RuntimeEndpoint};
use std::num::{NonZeroU32, NonZeroUsize};

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).expect("nonzero"))
        .expect("nonzero query")
}

fn task(stage: u32, id: u32, backend: WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        execution(),
        StageId::new(stage).expect("nonzero stage"),
        TaskId::new(id).expect("nonzero task"),
        backend,
    )
}

fn endpoint() -> RuntimeEndpoint {
    RuntimeEndpoint::new("127.0.0.1", 9060).expect("valid endpoint")
}

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("nonzero")
}

fn edge_id(value: u32) -> ExchangeEdgeId {
    ExchangeEdgeId::new(value).expect("nonzero edge")
}

fn destination(target: TaskIdentity, node: i32) -> ExchangeDestination {
    ExchangeDestination::new(target, endpoint(), FragmentNodeId::new(node))
}

fn edge(
    id: u32,
    node: i32,
    destinations: Vec<ExchangeDestination>,
    ordinal: u32,
    senders: u32,
) -> Result<ExchangeEdge, DescriptorError> {
    ExchangeEdge::try_new(
        edge_id(id),
        FragmentNodeId::new(node),
        DataStreamPartitionType::HashPartitioned,
        destinations,
        ordinal,
        count(senders),
    )
}

fn source(from: TaskIdentity) -> ExchangeSource {
    ExchangeSource::new(from, from.task_id().get() - 1)
}

fn descriptor(
    identity: TaskIdentity,
    inbound: Vec<ExchangeInbound>,
    outbound: Vec<ExchangeEdge>,
) -> TaskDescriptor {
    TaskDescriptor::new(
        identity,
        novarocks_cluster_types::CoordinatorProcessId::try_from_bytes(
            identity.worker_process_id().to_bytes(),
        )
        .unwrap(),
        NonZeroUsize::new(4).expect("nonzero dop"),
        ExchangeTopology::try_new(outbound, inbound).expect("legal topology"),
    )
}

#[test]
fn an_edges_sender_ordinal_must_be_below_its_sender_count() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    assert_eq!(
        edge(1, 10, vec![destination(task(2, 1, backend), 10)], 3, 3),
        Err(DescriptorError::SenderOrdinalOutOfRange {
            ordinal: 3,
            count: 3
        })
    );
    let legal = edge(1, 10, vec![destination(task(2, 1, backend), 10)], 2, 3).expect("legal edge");
    assert_eq!(legal.sender_ordinal(), 2);
    assert_eq!(legal.sender_count(), count(3));
}

/// The sender count is the target node's complete producer union, which
/// several edges share. An edge carrying one destination may therefore
/// count more senders than it has producers, and every destination of an
/// edge reads the same position.
#[test]
fn an_edges_sender_position_is_shared_by_every_destination() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let edge = edge(
        4,
        10,
        vec![
            destination(task(2, 1, backend), 10),
            destination(task(2, 2, backend), 10),
            destination(task(2, 3, backend), 10),
        ],
        5,
        7,
    )
    .expect("legal edge");
    assert_eq!(edge.destinations().len(), 3);
    assert_eq!((edge.sender_ordinal(), edge.sender_count()), (5, count(7)));
}

#[test]
fn an_edge_needs_destinations_that_all_sit_on_its_node() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    assert_eq!(
        edge(1, 10, Vec::new(), 0, 1),
        Err(DescriptorError::EdgeWithoutDestinations(edge_id(1)))
    );
    assert_eq!(
        edge(1, 10, vec![destination(task(2, 1, backend), 11)], 0, 1),
        Err(DescriptorError::EdgeDestinationNodeMismatch(edge_id(1)))
    );
    let edge = edge(
        1,
        10,
        vec![
            destination(task(2, 1, backend), 10),
            destination(task(2, 2, backend), 10),
        ],
        0,
        1,
    )
    .expect("legal edge");
    assert_eq!(edge.destinations().len(), 2);
    assert_eq!(
        edge.partitioning(),
        DataStreamPartitionType::HashPartitioned
    );
}

#[test]
fn an_edge_has_distinct_destination_tasks() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let target = task(2, 1, backend);
    let repeated = destination(target, 10);
    assert_eq!(
        edge(1, 10, vec![repeated.clone(), repeated], 0, 1),
        Err(DescriptorError::DuplicateEdgeDestination(edge_id(1))),
        "a repeated destination would double-count senders on this edge"
    );

    assert!(
        edge(
            1,
            10,
            vec![
                destination(task(2, 1, backend), 10),
                destination(task(2, 2, backend), 10),
            ],
            0,
            1,
        )
        .is_ok(),
        "two distinct destinations remain legal"
    );
}

#[test]
fn an_inbound_nodes_sender_count_is_exactly_its_frozen_source_set() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    assert_eq!(
        ExchangeInbound::try_new(
            FragmentNodeId::new(10),
            Vec::new(),
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
        ),
        Err(DescriptorError::InboundWithoutSources(FragmentNodeId::new(
            10
        )))
    );
    let repeated = source(task(1, 1, backend));
    assert_eq!(
        ExchangeInbound::try_new(
            FragmentNodeId::new(10),
            vec![repeated, repeated],
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
        ),
        Err(DescriptorError::DuplicateInboundSource(
            FragmentNodeId::new(10)
        ))
    );
    let inbound = ExchangeInbound::try_new(
        FragmentNodeId::new(10),
        vec![source(task(1, 1, backend)), source(task(1, 2, backend))],
        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
    )
    .expect("legal inbound");
    assert_eq!(inbound.expected_sender_count(), count(2));
    assert!(inbound.accepts_source(task(1, 2, backend)));
    assert!(!inbound.accepts_source(task(1, 3, backend)));
    assert_eq!(
        inbound
            .source_by_task(task(1, 2, backend))
            .map(|s| s.task()),
        Some(task(1, 2, backend))
    );
    assert_eq!(inbound.source_by_task(task(4, 4, backend)), None);

    for (invalid, received) in [
        (
            vec![
                ExchangeSource::new(task(1, 1, backend), 0),
                ExchangeSource::new(task(1, 2, backend), 0),
            ],
            vec![0, 0],
        ),
        (
            vec![
                ExchangeSource::new(task(1, 1, backend), 0),
                ExchangeSource::new(task(1, 2, backend), 2),
            ],
            vec![0, 2],
        ),
    ] {
        assert_eq!(
            ExchangeInbound::try_new(
                FragmentNodeId::new(11),
                invalid,
                novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
            ),
            Err(DescriptorError::InvalidInboundSenderOrdinals {
                node: FragmentNodeId::new(11),
                expected: vec![0, 1],
                received,
            })
        );
    }
}

#[test]
fn topology_rejects_duplicate_edges_and_duplicate_inbound_nodes() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let random_edge = |id: u32| {
        ExchangeEdge::try_new(
            edge_id(id),
            FragmentNodeId::new(10),
            DataStreamPartitionType::Random,
            vec![destination(task(2, 1, backend), 10)],
            0,
            count(1),
        )
        .expect("legal edge")
    };
    assert_eq!(
        ExchangeTopology::try_new(vec![random_edge(1), random_edge(1)], Vec::new()),
        Err(DescriptorError::DuplicateEdgeId)
    );

    let inbound = || {
        ExchangeInbound::try_new(
            FragmentNodeId::new(20),
            vec![source(task(1, 1, backend))],
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )
        .expect("legal inbound")
    };
    assert_eq!(
        ExchangeTopology::try_new(Vec::new(), vec![inbound(), inbound()]),
        Err(DescriptorError::DuplicateInboundNode)
    );

    let topology = ExchangeTopology::try_new(vec![random_edge(1), random_edge(2)], vec![inbound()])
        .expect("legal topology");
    assert_eq!(topology.edge_ids().count(), 2);
    assert!(topology.edge(edge_id(2)).is_some());
    assert!(topology.edge(edge_id(3)).is_none());
    assert!(topology.inbound_node(FragmentNodeId::new(20)).is_some());
    assert!(topology.inbound_node(FragmentNodeId::new(21)).is_none());
}

#[test]
fn descriptor_holds_the_exact_outbound_edge_facts() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let outbound = vec![
        ExchangeEdge::try_new(
            edge_id(1),
            FragmentNodeId::new(10),
            DataStreamPartitionType::Random,
            vec![destination(task(2, 1, backend), 10)],
            0,
            count(1),
        )
        .expect("legal edge"),
        ExchangeEdge::try_new(
            edge_id(2),
            FragmentNodeId::new(11),
            DataStreamPartitionType::Unpartitioned,
            vec![destination(task(3, 1, backend), 11)],
            1,
            count(2),
        )
        .expect("legal edge"),
    ];
    let descriptor = descriptor(task(1, 1, backend), Vec::new(), outbound);
    let edges = descriptor.topology().outbound();
    assert_eq!(edges.len(), 2);
    assert_eq!(edges[0].edge_id(), edge_id(1));
    assert_eq!(edges[0].destination_node_id(), FragmentNodeId::new(10));
    assert_eq!(edges[0].partitioning(), DataStreamPartitionType::Random);
    assert_eq!(edges[0].destinations().len(), 1);
    assert_eq!(edges[0].destinations()[0].task(), task(2, 1, backend));
    assert_eq!(edges[1].edge_id(), edge_id(2));
    assert_eq!(edges[1].destination_node_id(), FragmentNodeId::new(11));
    assert_eq!(
        edges[1].partitioning(),
        DataStreamPartitionType::Unpartitioned
    );
    assert_eq!(edges[1].destinations().len(), 1);
    assert_eq!(edges[1].destinations()[0].task(), task(3, 1, backend));
    assert_eq!(
        (edges[1].sender_ordinal(), edges[1].sender_count()),
        (1, count(2))
    );
}

#[test]
fn descriptor_equality_is_an_exact_comparison_of_typed_facts() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let identity = task(9, 1, backend);
    let source_a = task(1, 1, backend);
    let source_b = task(1, 2, backend);
    let inbound = |first: u32, second: u32| {
        vec![
            ExchangeInbound::try_new(
                FragmentNodeId::new(20),
                vec![
                    ExchangeSource::new(source_a, first),
                    ExchangeSource::new(source_b, second),
                ],
                novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            )
            .expect("legal inbound"),
        ]
    };
    let first = descriptor(identity, inbound(0, 1), Vec::new());
    assert_eq!(first, descriptor(identity, inbound(0, 1), Vec::new()));
    assert_ne!(
        first,
        descriptor(identity, inbound(1, 0), Vec::new()),
        "a different source-to-ordinal ownership is a different value"
    );
    assert_ne!(
        first,
        descriptor(task(9, 2, backend), inbound(0, 1), Vec::new())
    );
}

#[test]
fn the_descriptor_exposes_its_typed_facts() {
    let descriptor = descriptor(
        task(1, 1, novarocks_cluster_types::testkit::worker_process_id()),
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(descriptor.task_key(), descriptor.identity().task_key());
    let node = descriptor.node_execution();
    assert_eq!(
        node.coordinator_process_id(),
        descriptor.coordinator_process_id()
    );
    assert_eq!(node.worker_process_id(), descriptor.worker_process_id());
    assert_eq!(
        node.query_execution_id(),
        descriptor.identity().query_execution_id()
    );
    assert_eq!(
        descriptor.width(),
        std::num::NonZeroUsize::new(4).unwrap().into()
    );
}
