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

//! Neutral preparation cost and exchange routing facts from a decoded create.
//! Only the winning preparation interprets the frozen package.

use novarocks_execution_types::{CreateTask, OperationOutcome, TaskCreationInput};
use novarocks_worker_decisions::{creation::CreationCost, node_execution::TaskShape};
use std::mem::{size_of, size_of_val};

pub(crate) fn measure(
    request: &CreateTask,
    input: &TaskCreationInput,
    ingress_retained_bytes: usize,
) -> CreationCost {
    CreationCost {
        input_retained_bytes: input.retained_bytes() as u64,
        ingress_retained_bytes: ingress_retained_bytes as u64,
        structural_bytes: structural_bytes(request).unwrap_or(u64::MAX),
    }
}

fn structural_bytes(request: &CreateTask) -> Option<u64> {
    let topology = request.descriptor().topology();
    let mut bytes = (size_of::<CreateTask>() as u64)
        .checked_add(size_of_val(topology.outbound()) as u64)?
        .checked_add(size_of_val(topology.inbound()) as u64)?;
    for edge in topology.outbound() {
        bytes = bytes.checked_add(size_of_val(edge.destinations()) as u64)?;
    }
    for inbound in topology.inbound() {
        bytes = bytes.checked_add(size_of_val(inbound.sources()) as u64)?;
    }
    Some(bytes)
}

/// Frozen before routing the original create item.
pub struct TaskCreationProjection {
    pub(crate) cost: CreationCost,
    pub(crate) shape: TaskShape,
}

impl TaskCreationProjection {
    pub fn project(
        request: &CreateTask,
        input: &TaskCreationInput,
        ingress_retained_bytes: usize,
    ) -> Result<Self, OperationOutcome> {
        let cost = CreationCost {
            input_retained_bytes: input.retained_bytes() as u64,
            ingress_retained_bytes: ingress_retained_bytes as u64,
            structural_bytes: structural_bytes(request)
                .ok_or(OperationOutcome::ResourceExhausted)?,
        };
        cost.preparation_bytes()
            .ok_or(OperationOutcome::ResourceExhausted)?;
        let topology = request.descriptor().topology();
        let shape = TaskShape {
            edges: topology.edge_ids().collect(),
            destinations: topology
                .outbound()
                .iter()
                .flat_map(|edge| {
                    edge.destinations()
                        .iter()
                        .map(move |destination| (edge.edge_id(), destination.task()))
                })
                .collect(),
        };
        Ok(Self { cost, shape })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{
        AttemptId, DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeEdgeId,
        ExchangeTopology, FragmentNodeId, FrozenBytes, QueryExecutionId, QueryId, RuntimeEndpoint,
        StageId, TaskDescriptor, TaskId, TaskIdentity, testkit::task_operation_id,
    };
    use std::num::{NonZeroU32, NonZeroUsize};

    #[test]
    fn projection_accounts_for_topology_and_retains_the_exact_destinations() {
        let query = QueryExecutionId::new(QueryId::new(7, 42), AttemptId::new(1).unwrap()).unwrap();
        let task = |id| {
            TaskIdentity::new(
                query,
                StageId::new(1).unwrap(),
                TaskId::new(id).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        };
        let a = task(2);
        let b = task(3);
        let node = FragmentNodeId::new(3);
        let edge_id = ExchangeEdgeId::from_physical_ordinal(1).unwrap();
        let destination = |target| {
            ExchangeDestination::new(
                target,
                RuntimeEndpoint::new("127.0.0.1", 9010).unwrap(),
                node,
            )
        };
        let edge = ExchangeEdge::try_new(
            edge_id,
            node,
            DataStreamPartitionType::HashPartitioned,
            vec![destination(a), destination(b)],
            0,
            NonZeroU32::MIN,
        )
        .unwrap();
        let topology = ExchangeTopology::try_new(vec![edge], Vec::new()).unwrap();
        let request = CreateTask::new(
            task_operation_id(),
            TaskDescriptor::new(
                task(1),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                NonZeroUsize::MIN,
                topology,
            ),
        );
        let input = TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![3, 5, 8]));
        let projection = TaskCreationProjection::project(&request, &input, 27).unwrap();
        assert_eq!(projection.shape.edges, [edge_id].into());
        assert_eq!(
            projection.shape.destinations,
            [(edge_id, a), (edge_id, b)].into()
        );
        assert_eq!(
            projection.cost,
            CreationCost {
                input_retained_bytes: input.retained_bytes() as u64,
                ingress_retained_bytes: 27,
                structural_bytes: (size_of::<CreateTask>()
                    + size_of::<ExchangeEdge>()
                    + 2 * size_of::<ExchangeDestination>())
                    as u64,
            }
        );
    }
}
