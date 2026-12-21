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

use novarocks_execution::runtime::task::TaskSinkAssignment;
use novarocks_execution_types::ExchangeEdgeId;
use novarocks_execution_types::FragmentNodeId;
use novarocks_execution_types::task_execution::descriptor::{
    DataStreamPartitionType, ExchangeEdge, ExchangeTopology,
};
use novarocks_execution_types::task_execution::descriptor::{ExchangeDestination, RuntimeEndpoint};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_rpc_codec::ProtocolErrorKind;
use novarocks_worker_execution::task_submission::compiled_task_sink_assignment;
use std::num::NonZeroU32;
fn task(execution: QueryExecutionId, task: u32) -> TaskIdentity {
    TaskIdentity::new(
        execution,
        StageId::new(2).expect("nonzero stage"),
        TaskId::new(task).expect("nonzero task"),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(1, 2),
        AttemptId::new(1).expect("nonzero attempt"),
    )
    .expect("execution id")
}

#[test]
fn every_destination_of_an_edge_counts_the_producer_at_the_edges_position() {
    let execution = execution();
    let edge = ExchangeEdge::try_new(
        ExchangeEdgeId::new(3).expect("nonzero edge"),
        FragmentNodeId::new(9),
        DataStreamPartitionType::Unpartitioned,
        (1..=3)
            .map(|task_id| {
                ExchangeDestination::new(
                    task(execution, task_id),
                    RuntimeEndpoint::new("be.local", 8060).expect("endpoint"),
                    FragmentNodeId::new(9),
                )
            })
            .collect(),
        4,
        NonZeroU32::new(6).expect("sender count"),
    )
    .expect("edge");
    let topology = ExchangeTopology::try_new(vec![edge], vec![]).expect("topology");
    let assignment = compiled_task_sink_assignment(
        &compiled_stream(9, DataStreamPartitionType::Unpartitioned),
        &[],
        &[3],
        &topology,
    )
    .expect("the one stream branch is bound to the one edge");
    let TaskSinkAssignment::StreamDestinations { destinations, .. } = assignment else {
        panic!("a stream sink binds one destination list");
    };
    assert_eq!(destinations.len(), 3);
    for (destination, frozen) in destinations
        .iter()
        .zip(topology.outbound()[0].destinations())
    {
        assert_eq!(destination.task_identity(), frozen.task());
        assert_eq!(
            (destination.sender_ordinal(), destination.sender_count()),
            (4, 6),
            "each destination reads the edge's producer position"
        );
    }
}

#[test]
fn router_binds_connector_and_summary_to_their_exact_frozen_edges() {
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_execution_types::ExchangeDeliveryRequirement;
    use novarocks_local_program::{
        ProgramOutputRole, StaticLayout, StaticRouterRoute, StaticSinkProgram, StaticStreamBranch,
        StaticStreamContract, StaticStreamRouting,
    };
    use std::sync::Arc;
    let slots = [10, 11, 12].map(novarocks_local_program::SlotId::new);
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }
    let layout = StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(
            ["inserted", "replaced", "deleted"]
                .map(|name| Field::new(name, DataType::Int64, false))
                .to_vec(),
        )),
        Arc::from(slots),
        (0..3)
            .map(|_| {
                (
                    novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false)
                        .typed_binding()
                        .clone(),
                    None,
                )
            })
            .collect(),
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    )
    .unwrap();
    let branch = |id, node, columns, role| {
        StaticStreamBranch::try_new(
            ExchangeEdgeId::new(id).unwrap(),
            node,
            DataStreamPartitionType::Unpartitioned,
            vec![],
            columns,
            StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role,
                delivery: ExchangeDeliveryRequirement::MustDrain,
                routing: StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
    };
    let sink = StaticSinkProgram::try_change_stream_router(
        vec![branch(
            7,
            9,
            vec![novarocks_local_program::SlotId::new(2)],
            ProgramOutputRole::ConnectorRoute {
                target: novarocks_connector_types::WriteTargetOrdinal::try_new(0).unwrap(),
            },
        )],
        &[],
        novarocks_local_program::SlotId::new(1),
        vec![StaticRouterRoute {
            branch: 0,
            accepted_effects: Arc::from([
                novarocks_connector_types::ConnectorRowMutationEffect::Insert,
            ]),
        }],
    )
    .unwrap();
    let outputs = [novarocks_local_program::StaticSummaryBranch::try_new(
        novarocks_result_types::SummaryKind::WriteCounts,
        novarocks_local_program::StaticSummaryAuthor::RouterSink,
        branch(
            2,
            10,
            slots.to_vec(),
            ProgramOutputRole::Summary(novarocks_result_types::SummaryKind::WriteCounts),
        ),
        layout,
    )
    .unwrap()];
    let execution = execution();
    let edge = |id, node| {
        ExchangeEdge::try_new(
            ExchangeEdgeId::new(id).unwrap(),
            FragmentNodeId::new(node),
            DataStreamPartitionType::Unpartitioned,
            vec![ExchangeDestination::new(
                task(execution, id),
                RuntimeEndpoint::new("be.local", 8060).unwrap(),
                FragmentNodeId::new(node),
            )],
            0,
            NonZeroU32::MIN,
        )
        .unwrap()
    };
    let topology = ExchangeTopology::try_new(vec![edge(2, 10), edge(7, 9)], vec![]).unwrap();
    let assignment = compiled_task_sink_assignment(&sink, &outputs, &[7, 2], &topology).unwrap();
    let TaskSinkAssignment::DestinationGroups { groups, .. } = assignment else {
        panic!("router requires independent output groups")
    };
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0][0].task_identity().task_id().get(), 7);
    assert_eq!(groups[1][0].task_identity().task_id().get(), 2);
    for edges in [vec![7], vec![2, 7], vec![7, 7]] {
        assert!(compiled_task_sink_assignment(&sink, &outputs, &edges, &topology).is_err());
    }
}

fn compiled_stream(
    dest_node_id: i32,
    partitioning: DataStreamPartitionType,
) -> novarocks_local_program::StaticSinkProgram {
    novarocks_local_program::StaticSinkProgram::DataStream {
        branch: novarocks_local_program::StaticStreamBranch::try_new(
            ExchangeEdgeId::new(3).unwrap(),
            dest_node_id,
            partitioning,
            Vec::new(),
            vec![novarocks_local_program::SlotId::new(0)],
            novarocks_local_program::StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role: novarocks_local_program::ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                routing: novarocks_local_program::StaticStreamRouting::Ordinary,
            },
        )
        .expect("compiled stream branch"),
    }
}

fn one_edge_topology(partitioning: DataStreamPartitionType) -> ExchangeTopology {
    let execution = execution();
    let edge = ExchangeEdge::try_new(
        ExchangeEdgeId::new(3).expect("nonzero edge"),
        FragmentNodeId::new(9),
        partitioning,
        (1..=2)
            .map(|task_id| {
                ExchangeDestination::new(
                    task(execution, task_id),
                    RuntimeEndpoint::new("be.local", 8060).expect("endpoint"),
                    FragmentNodeId::new(9),
                )
            })
            .collect(),
        0,
        NonZeroU32::new(1).expect("sender count"),
    )
    .expect("edge");
    ExchangeTopology::try_new(vec![edge], vec![]).expect("topology")
}

#[test]
fn compiled_stream_sink_binds_its_one_edge_by_node_and_partitioning() {
    let topology = one_edge_topology(DataStreamPartitionType::Unpartitioned);
    let assignment = compiled_task_sink_assignment(
        &compiled_stream(9, DataStreamPartitionType::Unpartitioned),
        &[],
        &[3],
        &topology,
    )
    .expect("the compiled branch binds the one edge");
    let TaskSinkAssignment::StreamDestinations { destinations, .. } = assignment else {
        panic!("a stream sink binds one destination list");
    };
    assert_eq!(destinations.len(), 2);
    assert_eq!(
        destinations
            .iter()
            .map(|d| d.task_identity().task_id().get())
            .collect::<Vec<_>>(),
        [1, 2]
    );

    let wrong_node = compiled_task_sink_assignment(
        &compiled_stream(8, DataStreamPartitionType::Unpartitioned),
        &[],
        &[3],
        &topology,
    )
    .expect_err("destination node mismatch");
    assert!(
        wrong_node
            .to_string()
            .contains("destination node disagrees"),
        "{wrong_node}"
    );
    let wrong_partitioning = compiled_task_sink_assignment(
        &compiled_stream(9, DataStreamPartitionType::HashPartitioned),
        &[],
        &[3],
        &topology,
    )
    .expect_err("partitioning mismatch");
    assert!(
        wrong_partitioning
            .to_string()
            .contains("partitioning disagrees"),
        "{wrong_partitioning}"
    );
}

#[test]
fn compiled_result_sink_binds_no_edge_and_refuses_a_stray_one() {
    let assignment = compiled_task_sink_assignment(
        &novarocks_local_program::StaticSinkProgram::Result,
        &[],
        &[],
        &ExchangeTopology::default(),
    )
    .expect("a result sink has no outbound edge");
    assert!(matches!(assignment, TaskSinkAssignment::None));
    let stray = compiled_task_sink_assignment(
        &novarocks_local_program::StaticSinkProgram::Result,
        &[],
        &[3],
        &one_edge_topology(DataStreamPartitionType::Unpartitioned),
    )
    .expect_err("a result sink cannot own an outbound edge");
    assert!(stray.to_string().contains("exactly once"), "{stray}");
}

#[test]
fn sink_branch_allocation_uses_explicit_edge_ids_even_when_nodes_match() {
    let execution = execution();
    let destination = |edge_id: u32| {
        ExchangeEdge::try_new(
            ExchangeEdgeId::new(edge_id).expect("nonzero edge"),
            FragmentNodeId::new(9),
            DataStreamPartitionType::Unpartitioned,
            vec![ExchangeDestination::new(
                task(execution, edge_id),
                RuntimeEndpoint::new("be.local", 8060).expect("endpoint"),
                FragmentNodeId::new(9),
            )],
            0,
            NonZeroU32::new(1).expect("sender count"),
        )
        .expect("edge")
    };
    let topology =
        ExchangeTopology::try_new(vec![destination(1), destination(2)], vec![]).expect("topology");
    let compiled = |id| {
        novarocks_local_program::StaticStreamBranch::try_new(
            ExchangeEdgeId::new(id).unwrap(),
            9,
            DataStreamPartitionType::Unpartitioned,
            vec![],
            vec![],
            novarocks_local_program::StaticStreamContract {
                role: novarocks_local_program::ProgramOutputRole::Relational,
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                routing: novarocks_local_program::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
        .with_multicast(novarocks_local_program::StaticMulticastInput::Coupled)
    };
    let sink = novarocks_local_program::StaticSinkProgram::try_multicast(
        vec![compiled(2), compiled(1)],
        None,
        &[],
    )
    .unwrap();
    let assignment = compiled_task_sink_assignment(&sink, &[], &[2, 1], &topology).unwrap();
    let TaskSinkAssignment::DestinationGroups { groups, .. } = assignment else {
        panic!("expected both branches")
    };
    assert_eq!(groups[0][0].task_identity().task_id().get(), 2);
    assert_eq!(groups[1][0].task_identity().task_id().get(), 1);
}

#[test]
fn multicast_projection_is_bound_to_its_own_destination_group() {
    use novarocks_local_program::SlotId;
    use novarocks_local_program::{
        ProgramOutputRole, StaticSinkProgram, StaticStreamBranch, StaticStreamContract,
        StaticStreamRouting,
    };

    let execution = execution();
    let node = FragmentNodeId::new(9);
    let partitioning = DataStreamPartitionType::Unpartitioned;
    let destination = |stage| {
        ExchangeDestination::new(
            TaskIdentity::new(
                execution,
                StageId::new(stage).unwrap(),
                TaskId::new(1).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            RuntimeEndpoint::new("be.local", 8060).unwrap(),
            node,
        )
    };
    let left = destination(2);
    let right = destination(3);
    let edge = |id, destination, sender| {
        ExchangeEdge::try_new(
            ExchangeEdgeId::new(id).unwrap(),
            node,
            partitioning,
            vec![destination],
            sender,
            NonZeroU32::new(3).unwrap(),
        )
        .unwrap()
    };
    let topology = ExchangeTopology::try_new(
        vec![edge(3, right.clone(), 2), edge(10, left.clone(), 1)],
        vec![],
    )
    .unwrap();
    let branch = |slot, edge| {
        StaticStreamBranch::try_new(
            ExchangeEdgeId::new(edge).unwrap(),
            node.get(),
            partitioning,
            vec![],
            vec![SlotId::new(slot)],
            StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role: ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                routing: StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
        .with_multicast(novarocks_local_program::StaticMulticastInput::Coupled)
    };
    let sink =
        StaticSinkProgram::try_multicast(vec![branch(1, 10), branch(0, 3)], None, &[]).unwrap();
    let assignment = compiled_task_sink_assignment(&sink, &[], &[10, 3], &topology).unwrap();
    let TaskSinkAssignment::DestinationGroups { groups, .. } = assignment else {
        panic!("one distinct destination group per multicast projection");
    };
    assert_eq!(groups.len(), 2);
    for ((branch, group), (slot, destination, sender)) in sink
        .branches()
        .iter()
        .zip(&groups)
        .zip([(1, left, 1), (0, right, 2)])
    {
        assert_eq!(branch.output_columns(), &[SlotId::new(slot)]);
        let [actual] = group.as_slice() else {
            panic!("expected exactly one frozen destination");
        };
        assert_eq!(actual.task_identity(), destination.task());
        assert_eq!(
            (actual.sender_ordinal(), actual.sender_count()),
            (sender, 3)
        );
    }
    let extra = compiled_task_sink_assignment(&sink, &[], &[10, 3, 7], &topology)
        .expect_err("the existing binding still owns coverage after the multicast prefix");
    assert!(extra.detail().contains("exactly once"));
}

#[test]
fn split_remains_unavailable_through_rpc_sink_binding() {
    let stream = compiled_stream(9, DataStreamPartitionType::Unpartitioned);
    let split = novarocks_local_program::StaticSinkProgram::SplitDataStream {
        branches: stream.branches().to_vec().into(),
        split_exprs: [].into(),
        fanout: false,
    };
    let err = compiled_task_sink_assignment(
        &split,
        &[],
        &[3],
        &one_edge_topology(DataStreamPartitionType::Unpartitioned),
    )
    .expect_err("split keeps its named capability refusal");
    assert_eq!(err.kind(), &ProtocolErrorKind::InvalidValue);
    assert_eq!(err.detail(), "compiled split sinks are not executable yet");
}

#[test]
fn compiled_stream_requires_exactly_one_assigned_edge() {
    for ids in [vec![], vec![3, 3], vec![0], vec![7]] {
        assert!(
            compiled_task_sink_assignment(
                &compiled_stream(9, DataStreamPartitionType::Unpartitioned),
                &[],
                &ids,
                &one_edge_topology(DataStreamPartitionType::Unpartitioned)
            )
            .is_err()
        );
    }
}
