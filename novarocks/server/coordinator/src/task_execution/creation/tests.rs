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

//! Inspect exact creation ownership and metadata sizing before request materialization.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use novarocks_cluster_types::UniqueId;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution::exec::fragment::program::FragmentNodeId;
use novarocks_execution::exec::fragment::sink::DataStreamPartitionType;
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::task_execution::{
    ExchangeEdgeId, NodeExecutionRef, OperationEnvelope, OperationKind, TaskIdentity,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_physical_plan::PipelineDopDomain;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::operation::encode_create_task;
use prost::Message;

use super::*;
use crate::rpc::fragment_encoder::frozen::FragmentArtifact;

thread_local! {
    static METADATA_FREEZES: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn record_metadata_freeze() {
    METADATA_FREEZES.with(|count| count.set(count.get() + 1));
}

/// How many creation metadata carriers this thread has frozen. Tests read
/// the delta around the call they measure.
pub(crate) fn metadata_freezes_on_this_thread() -> usize {
    METADATA_FREEZES.with(Cell::get)
}

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(3, 4), AttemptId::new(1).expect("nonzero"))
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
    RuntimeEndpoint::new("127.0.0.1", 9060).expect("endpoint")
}

fn producer_artifact() -> Arc<FragmentArtifact> {
    crate::rpc::fragment_encoder::frozen::tests::frozen_package(
        1,
        0,
        [5; 16],
        PipelineDopDomain {
            min: 1,
            max: 4,
            requires_power_of_two: false,
        },
        Some((
            novarocks_physical_plan::EdgeId::new(0),
            2,
            20,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )),
        0,
    )
}

/// Producers of stage 1 feed three consumers of stage 2 on one edge.
struct Fixture {
    topology: Arc<AttemptTopology>,
    producers: Vec<TaskIdentity>,
    backend: WorkerProcessId,
    coordinator: CoordinatorProcessId,
}

fn fixture() -> Fixture {
    fixture_with_producers(2)
}

fn fixture_with_producers(width: u32) -> Fixture {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let producers = (1..=width)
        .map(|id| task(1, id, backend))
        .collect::<Vec<_>>();
    let consumers = [
        task(2, width + 1, backend),
        task(2, width + 2, backend),
        task(2, width + 3, backend),
    ];
    let edge = SharedEdge::new(
        ExchangeEdgeId::new(1).expect("nonzero edge"),
        FragmentNodeId::new(20),
        DataStreamPartitionType::HashPartitioned,
        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        NonZeroU32::new(width).expect("nonzero"),
        producers
            .iter()
            .enumerate()
            .map(|(ordinal, task)| {
                EdgeProducer::new(*task, UniqueId::new(1, ordinal as i64), ordinal as u32)
            })
            .collect(),
        consumers
            .iter()
            .enumerate()
            .map(|(index, task)| {
                EdgeDestination::new(*task, UniqueId::new(2, index as i64), endpoint())
            })
            .collect(),
    )
    .unwrap();
    let view = TaskTopologyView::new(vec![edge.edge_id()], BTreeMap::new());
    let topology =
        Arc::new(AttemptTopology::try_new(vec![edge], &[&view]).expect("a legal topology"));
    Fixture {
        topology,
        producers,
        backend,
        coordinator: novarocks_cluster_types::testkit::coordinator_process_id(),
    }
}

#[test]
fn position_shard_roster_follows_the_whole_inbound_sender_union() {
    use novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;

    let fixture = fixture();
    let original = fixture.topology.edges.values().next().unwrap();
    let [first, second] = original.producers.as_ref() else {
        panic!("expected exactly two fixture sources");
    };
    let node = original.destination_node_id;
    let edge = |id, producer| {
        SharedEdge::new(
            id,
            node,
            original.partitioning,
            MustDrain,
            original.sender_count,
            vec![producer],
            original.destinations.to_vec(),
        )
        .unwrap()
    };
    let mut left = edge(original.edge_id, *second);
    let mut right = edge(ExchangeEdgeId::new(2).unwrap(), *first);
    let ids = [left.edge_id, right.edge_id];
    let view = TaskTopologyView::new(Vec::new(), BTreeMap::from([(node, ids.to_vec())]));

    left.bind_position_shard_source_dops(|task| {
        assert_eq!(task, fixture.producers[1]);
        Ok(NonZeroU32::new(4).unwrap())
    })
    .unwrap();
    let failure =
        AttemptTopology::try_new(vec![left.clone(), right.clone()], &[&view]).unwrap_err();
    assert!(failure.to_string().contains("full sender set"));

    right
        .bind_position_shard_source_dops(|task| {
            assert_eq!(task, fixture.producers[0]);
            Ok(NonZeroU32::new(1).unwrap())
        })
        .unwrap();
    let topology = AttemptTopology::try_new(vec![left, right], &[&view]).unwrap();
    let inbound = topology.inbound(node, &ids).unwrap();
    assert_eq!(inbound.sources()[0].sender_ordinal(), 1);
    assert_eq!(inbound.sources()[1].sender_ordinal(), 0);
    assert_eq!(
        inbound
            .position_shard_source_dops()
            .unwrap()
            .iter()
            .map(|dop| dop.get())
            .collect::<Vec<_>>(),
        [1, 4],
    );
}

#[test]
fn position_shard_creation_freezes_the_exact_priced_inbound_roster() {
    let fixture = fixture();
    let seed = |shards| {
        let mut edge = fixture.topology.edges.values().next().unwrap().clone();
        edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
        let receiver = &edge.destinations[0];
        let (identity, task_key) = (receiver.task, receiver.task_key);
        if shards {
            edge.bind_position_shard_source_dops(|task| {
                let width = if task == fixture.producers[0] { 1 } else { 300 };
                Ok(NonZeroU32::new(width).unwrap())
            })
            .unwrap();
        }
        let view = TaskTopologyView::new(
            Vec::new(),
            BTreeMap::from([(edge.destination_node_id, vec![edge.edge_id()])]),
        );
        TaskCreationSeed::new(
            Arc::new(AttemptTopology::try_new(vec![edge], &[&view]).unwrap()),
            view,
            producer_artifact(),
            Arc::from([]),
            TaskCreationFacts {
                identity,
                node_execution: NodeExecutionRef::new(
                    execution(),
                    fixture.coordinator,
                    fixture.backend,
                ),
                task_key,
                pipeline_dop: NonZeroUsize::new(1).unwrap(),
                split_plan_nodes: Vec::new(),
                instance_ordinal: 0,
                initial_scan_ranges: BTreeMap::new(),
            },
        )
    };
    let ordinary = seed(false).size_without_projection().unwrap();
    let shards = seed(true);
    let priced = shards.size_without_projection().unwrap();
    let roster = proto::TaskPositionShardSourceDops {
        sender_dops: vec![1, 300],
    };
    let roster_wire =
        novarocks_rpc_codec::creation::size::message(4, roster.encoded_len()).unwrap();
    let metadata_delta = priced.lengths.metadata - ordinary.lengths.metadata;
    assert!(metadata_delta >= roster_wire);
    let parts = shards.freeze(priced.lengths).unwrap();
    assert_eq!(parts.lengths(), priced.lengths);
    let metadata = proto::CreationMetadata::decode(parts.metadata().bytes().clone()).unwrap();
    let topology = metadata.descriptor.unwrap().topology.unwrap();
    assert_eq!(
        topology.inbound[0].position_shard_source_dops.as_ref(),
        Some(&roster)
    );
}

#[test]
fn inbound_preserves_must_drain_and_rejects_mixed_delivery() {
    let fixture = fixture();
    let mut edge = fixture.topology.edges.values().next().unwrap().clone();
    edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
    let first_id = edge.edge_id;
    let node = edge.destination_node_id;
    let mut topology = AttemptTopology::try_new(vec![edge.clone()], &[]).unwrap();
    let input = topology.inbound(node, &[first_id]).unwrap();
    assert_eq!(
        input.delivery(),
        novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
    );
    edge.edge_id = ExchangeEdgeId::new(2).unwrap();
    edge.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven;
    let second_id = edge.edge_id;
    topology.edges.insert(second_id, edge);
    let error = topology.inbound(node, &[first_id, second_id]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("conflicting delivery requirements")
    );
    assert!(topology.inbound(node, &[]).is_err());
}

fn scan_range() -> ScanRangeParams {
    ScanRangeParams::parse(proto::ScanRangeParams {
        range: Some(proto::ScanRange {
            kind: Some(proto::scan_range::Kind::File(proto::FileScanRange {
                file_format: "PARQUET".to_owned(),
                full_path: Some("s3://bucket/data.parquet".to_owned()),
                ..Default::default()
            })),
        }),
        ..Default::default()
    })
    .expect("a legal scan range")
}

fn seed(fixture: &Fixture, producer: usize) -> TaskCreationSeed {
    let identity = fixture.producers[producer];
    TaskCreationSeed::new(
        Arc::clone(&fixture.topology),
        TaskTopologyView::new(
            vec![ExchangeEdgeId::new(1).expect("nonzero edge")],
            BTreeMap::new(),
        ),
        producer_artifact(),
        Arc::from(vec![ExchangeEdgeId::new(1).expect("nonzero edge")]),
        TaskCreationFacts {
            identity,
            node_execution: NodeExecutionRef::new(
                execution(),
                fixture.coordinator,
                fixture.backend,
            ),
            task_key: UniqueId::new(1, producer as i64),
            pipeline_dop: NonZeroUsize::new(2).expect("nonzero"),
            split_plan_nodes: Vec::new(),
            instance_ordinal: producer as u32,
            initial_scan_ranges: BTreeMap::from([(7, vec![scan_range()]), (9, Vec::new())]),
        },
    )
}

pub(crate) fn original_creation_seed() -> TaskCreationSeed {
    seed(&fixture(), 0)
}

#[test]
fn producer_roster_width_does_not_add_lookup_work_to_quote_or_freeze() {
    for producers in [4_097, 8_194] {
        let fixture = fixture_with_producers(producers);
        let original = seed(&fixture, (producers - 1) as usize);
        // Observe the actual index at both lifecycle sites, using the
        // last producer and a fixed destination count in both runs.
        let before = PRODUCER_ORDINAL_LOOKUPS.with(Cell::get);
        let lengths = original.size_without_projection().unwrap().lengths;
        let after_quote = PRODUCER_ORDINAL_LOOKUPS.with(Cell::get);
        let parts = original.freeze(lengths).unwrap();
        let after_freeze = PRODUCER_ORDINAL_LOOKUPS.with(Cell::get);
        assert_eq!(after_quote - before, 1);
        assert_eq!(after_freeze - after_quote, 1);

        let metadata = proto::CreationMetadata::decode(parts.metadata().bytes().clone()).unwrap();
        let edge = &metadata.descriptor.unwrap().topology.unwrap().outbound[0];
        assert_eq!(edge.sender_ordinal, producers - 1);
        assert_eq!(edge.sender_count, producers);
    }
}

#[test]
fn a_producers_descriptor_expands_the_shared_edge_at_its_own_position() {
    let fixture = fixture();
    let descriptor = seed(&fixture, 1).descriptor().expect("a legal descriptor");
    let [edge] = descriptor.topology().outbound() else {
        panic!("one outbound edge");
    };
    assert_eq!(edge.destinations().len(), 3);
    assert_eq!(
        (edge.sender_ordinal(), edge.sender_count().get()),
        (1, 2),
        "the second producer counts at ordinal one of two"
    );
}

#[test]
fn freezing_encodes_the_priced_metadata_once_and_the_codec_decodes_it() {
    let fixture = fixture();
    let seed = seed(&fixture, 0);
    let fragment = Arc::clone(seed.fragment());
    let priced = seed.lengths().expect("priced");
    let before = metadata_freezes_on_this_thread();
    let parts = seed.freeze(priced).expect("frozen");
    assert_eq!(metadata_freezes_on_this_thread() - before, 1);
    assert_eq!(parts.lengths(), priced);
    assert!(
        parts
            .fragment()
            .content()
            .shares_backing_with(fragment.content()),
        "a creation reuses its fragment's frozen static bytes"
    );

    let metadata = proto::CreationMetadata::decode(parts.metadata().bytes().clone())
        .expect("frozen metadata decodes");
    let assignment = metadata.assignment.expect("assignment");
    assert_eq!(assignment.instance_ordinal, 0);
    assert_eq!(assignment.sink_edge_ids, vec![1]);
    assert_eq!(
        assignment
            .initial_scan_ranges
            .iter()
            .map(|node| (node.plan_node_id, node.ranges.len()))
            .collect::<Vec<_>>(),
        vec![(7, 1), (9, 0)],
        "an empty entry still names the node as this task's"
    );

    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::CreateTask,
    );
    let operation = encode_create_task(envelope, parts.fragment().content(), parts.metadata());
    assert_eq!(
        novarocks_rpc_codec::operation::wire_size::pending_create(
            envelope.max_wait(),
            parts.fragment().content().len(),
            parts.lengths().metadata
        )
        .unwrap(),
        novarocks_rpc_codec::operation::wire_size::batch_item(operation.encoded_len()).unwrap(),
        "the repeated operation includes its exact framing"
    );
}

#[test]
fn a_creation_may_not_outgrow_the_length_it_was_admitted_at() {
    let fixture = fixture();
    let seed = seed(&fixture, 0);
    let priced = seed.lengths().expect("priced");
    let understated = CreationLengths {
        metadata: priced.metadata - 1,
        assignment: priced.assignment,
    };
    assert!(
        seed.freeze(understated).is_err(),
        "a reservation smaller than the frozen metadata is refused"
    );
}
