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

use std::num::{NonZeroU32, NonZeroUsize};

use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution_types::task_execution::descriptor::{
    DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeInbound, ExchangeSource,
    ExchangeTopology, RuntimeEndpoint, TaskDescriptor,
};
use novarocks_execution_types::task_execution::domain::ExchangeEdgeId;
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{FragmentNodeId, FragmentSinkKind};

use novarocks_worker_execution::task_instance::project_task_instance;

fn task(stage: u32, task: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(7, 8), AttemptId::new(1).expect("attempt"))
            .expect("execution"),
        StageId::new(stage).expect("stage"),
        TaskId::new(task).expect("task"),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

/// A consumer of two inbound nodes and the producer of one outbound edge.
fn descriptor() -> TaskDescriptor {
    let inbound = |node: i32, sources: u32| {
        ExchangeInbound::try_new(
            FragmentNodeId::new(node),
            (0..sources)
                .map(|ordinal| ExchangeSource::new(task(1, ordinal + 1), ordinal))
                .collect(),
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )
        .expect("legal inbound")
    };
    let edge = ExchangeEdge::try_new(
        ExchangeEdgeId::new(5).expect("edge"),
        FragmentNodeId::new(30),
        DataStreamPartitionType::Unpartitioned,
        vec![ExchangeDestination::new(
            task(3, 1),
            RuntimeEndpoint::new("be.local", 8060).expect("endpoint"),
            FragmentNodeId::new(30),
        )],
        1,
        NonZeroU32::new(4).expect("senders"),
    )
    .expect("legal edge");
    TaskDescriptor::new(
        task(2, 1),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        NonZeroUsize::new(3).expect("dop"),
        ExchangeTopology::try_new(vec![edge], vec![inbound(20, 2), inbound(21, 1)])
            .expect("legal topology"),
    )
}

#[test]
fn a_task_instance_is_projected_from_each_fact_owner() {
    let descriptor = descriptor();
    let node_execution_options = QueryOptions {
        pipeline_dop: Some(8),
        ..QueryOptions::default()
    };
    let instance = project_task_instance(
        &descriptor,
        node_execution_options,
        FragmentSinkKind::DataStream,
    );

    assert_eq!(
        instance.query_id,
        QueryId::new(7, 8),
        "the identity's query"
    );
    assert_eq!(
        instance.worker_process_id,
        descriptor.identity().worker_process_id(),
        "the admitted task's exact backend process"
    );
    assert_eq!(
        instance.task_key.get(),
        descriptor.identity().task_key(),
        "the descriptor's kernel key"
    );
    assert_eq!(
        instance.pipeline_dop.get(),
        3,
        "the descriptor's parallelism, not the node execution's"
    );
    assert_eq!(
        instance.query_options.pipeline_dop(),
        Some(8),
        "the node execution's options are taken as installed"
    );
    assert_eq!(
        instance
            .exchange_inputs
            .iter()
            .map(|(node, input)| (node.get(), input.sender_count().get()))
            .collect::<Vec<_>>(),
        vec![(20, 2), (21, 1)],
        "each inbound node's sender count is its complete frozen source set"
    );
    assert!(!instance.typed_result_sink);

    let root = project_task_instance(
        &descriptor,
        QueryOptions::default(),
        FragmentSinkKind::Result,
    );
    assert!(
        root.typed_result_sink,
        "only a validated result sink is typed"
    );
}
