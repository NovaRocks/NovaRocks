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

//! Shared exchange membership for control and transport tests.
use super::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

pub fn execution() -> QueryExecutionId {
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

/// Producers of stage 1 feed three consumers of stage 2 on one edge.
pub struct Fixture {
    pub topology: Arc<AttemptTopology>,
    pub producers: Vec<TaskIdentity>,
    pub backend: WorkerProcessId,
    pub coordinator: CoordinatorProcessId,
}

pub fn fixture() -> Fixture {
    fixture_with_producers(2)
}

pub fn fixture_with_producers(width: u32) -> Fixture {
    connected(width, 3)
}

pub fn connected(width: u32, destinations: u32) -> Fixture {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let producers = (1..=width)
        .map(|id| task(1, id, backend))
        .collect::<Vec<_>>();
    let consumers = (1..=destinations).map(|i| task(2, width + i, backend));
    let edge = SharedEdge::new(
        ExchangeEdgeId::new(1).expect("nonzero edge"),
        FragmentNodeId::new(20),
        DataStreamPartitionType::HashPartitioned,
        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        NonZeroU32::new(width).expect("nonzero"),
        producers
            .iter()
            .enumerate()
            .map(|(ordinal, task)| EdgeProducer::new(*task, ordinal as u32))
            .collect(),
        consumers
            .map(|task| EdgeDestination::new(task, endpoint()))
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

impl Fixture {
    pub fn edge(&self) -> &SharedEdge {
        self.topology.edges.values().next().unwrap()
    }
    pub fn seed(
        &self,
        producer: usize,
        fragment: Arc<dyn FrozenFragment>,
        services: &'static CreationServices,
    ) -> TaskCreationSeed {
        let identity = self.producers[producer];
        TaskCreationSeed::new(
            Arc::clone(&self.topology),
            TaskTopologyView::new(
                vec![ExchangeEdgeId::new(1).expect("nonzero edge")],
                BTreeMap::new(),
            ),
            fragment,
            TaskCreationFacts {
                identity,
                node_execution: NodeExecutionRef::new(execution(), self.coordinator, self.backend),
                width: std::num::NonZeroUsize::new(2).expect("nonzero").into(),
                split_plan_nodes: Vec::new(),
            },
            services,
        )
    }
}
