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

//! Task descriptor codec.
//!
//! The descriptor is a neutral value on both sides: identity, kernel key,
//! parallelism, split plan nodes, and the complete push exchange topology.
//! It carries no physical plan. The static plan travels as its own immutable
//! carrier, which only the backend that wins a task's creation decodes; see
//! [`crate::creation`].
// Design: ADR-0161 (docs/adr/ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md)

use std::num::{NonZeroU32, NonZeroUsize};

use novarocks_execution_types::DataStreamPartitionType;
use novarocks_execution_types::FragmentNodeId;
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_execution_types::task_execution::descriptor::{
    ExchangeDestination, ExchangeEdge, ExchangeInbound, ExchangeSource, ExchangeTopology,
    TaskDescriptor,
};
use novarocks_execution_types::task_execution::domain::ExchangeEdgeId;
use novarocks_proto::novarocks;

use crate::identity::{decode_task_identity, encode_task_identity};
use crate::{FieldPath, ProtocolError};
use crate::{duplicate, inconsistent, invalid, invalid_enum, missing, out_of_range};

fn decode_partitioning(
    value: i32,
    path: FieldPath,
) -> Result<DataStreamPartitionType, ProtocolError> {
    match novarocks::ExchangePartitioning::try_from(value) {
        Ok(novarocks::ExchangePartitioning::Unpartitioned) => {
            Ok(DataStreamPartitionType::Unpartitioned)
        }
        Ok(novarocks::ExchangePartitioning::Random) => Ok(DataStreamPartitionType::Random),
        Ok(novarocks::ExchangePartitioning::Hash) => Ok(DataStreamPartitionType::HashPartitioned),
        Ok(novarocks::ExchangePartitioning::BucketShuffleHash) => {
            Ok(DataStreamPartitionType::BucketShuffleHashPartitioned)
        }
        Ok(novarocks::ExchangePartitioning::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "exchange partitioning must be a known non-default value",
        )),
    }
}

fn encode_partitioning(value: DataStreamPartitionType) -> i32 {
    let encoded = match value {
        DataStreamPartitionType::Unpartitioned => novarocks::ExchangePartitioning::Unpartitioned,
        DataStreamPartitionType::Random => novarocks::ExchangePartitioning::Random,
        DataStreamPartitionType::HashPartitioned => novarocks::ExchangePartitioning::Hash,
        DataStreamPartitionType::BucketShuffleHashPartitioned => {
            novarocks::ExchangePartitioning::BucketShuffleHash
        }
    };
    encoded as i32
}

fn decode_nonnegative_node(value: i32, path: FieldPath) -> Result<FragmentNodeId, ProtocolError> {
    if value < 0 {
        return Err(out_of_range(path, "node id must be nonnegative"));
    }
    Ok(FragmentNodeId::new(value))
}

fn decode_destination(
    src: &novarocks::TaskExchangeDestination,
    path: FieldPath,
) -> Result<ExchangeDestination, ProtocolError> {
    let task = src.task.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("task"),
            "exchange destination requires a task identity",
        )
    })?;
    let task = decode_task_identity(task, path.clone().field("task"))?;
    let endpoint = src.endpoint.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("endpoint"),
            "exchange destination requires an endpoint",
        )
    })?;
    let endpoint = RuntimeEndpoint::new(endpoint.host.clone(), endpoint.port as i32)
        .map_err(|error| invalid(path.clone().field("endpoint"), error))?;
    let node = decode_nonnegative_node(src.destination_node_id, path.field("destination_node_id"))?;
    Ok(ExchangeDestination::new(task, endpoint, node))
}

fn encode_destination(value: &ExchangeDestination) -> novarocks::TaskExchangeDestination {
    novarocks::TaskExchangeDestination {
        task: Some(encode_task_identity(value.task())),
        endpoint: Some(novarocks::QueryControlEndpoint {
            host: value.endpoint().host().to_owned(),
            // A validated runtime endpoint always holds a nonzero u16 port.
            port: value.endpoint().port() as u32,
        }),
        destination_node_id: value.destination_node_id().get(),
    }
}

fn decode_edge(
    src: &novarocks::TaskExchangeEdge,
    path: FieldPath,
) -> Result<ExchangeEdge, ProtocolError> {
    let edge_id = ExchangeEdgeId::new(src.edge_id)
        .map_err(|error| invalid(path.clone().field("edge_id"), error.to_string()))?;
    let node = decode_nonnegative_node(
        src.destination_node_id,
        path.clone().field("destination_node_id"),
    )?;
    let partitioning = decode_partitioning(src.partitioning, path.clone().field("partitioning"))?;
    let sender_count = NonZeroU32::new(src.sender_count).ok_or_else(|| {
        invalid(
            path.clone().field("sender_count"),
            "sender count must be nonzero",
        )
    })?;
    if src.sender_ordinal >= sender_count.get() {
        return Err(out_of_range(
            path.clone().field("sender_ordinal"),
            "sender ordinal must be strictly below the sender count",
        ));
    }
    if src.destinations.is_empty() {
        return Err(missing(
            path.clone().field("destinations"),
            "exchange edge requires at least one destination",
        ));
    }
    let mut destinations = Vec::with_capacity(src.destinations.len());
    for (index, destination) in src.destinations.iter().enumerate() {
        destinations.push(decode_destination(
            destination,
            path.clone().field("destinations").index(index),
        )?);
    }
    ExchangeEdge::try_new(
        edge_id,
        node,
        partitioning,
        destinations,
        src.sender_ordinal,
        sender_count,
    )
    .map_err(|error| inconsistent(path, error.to_string()))
}

fn encode_edge(value: &ExchangeEdge) -> novarocks::TaskExchangeEdge {
    novarocks::TaskExchangeEdge {
        edge_id: value.edge_id().get(),
        destination_node_id: value.destination_node_id().get(),
        partitioning: encode_partitioning(value.partitioning()),
        destinations: value
            .destinations()
            .iter()
            .map(encode_destination)
            .collect(),
        sender_ordinal: value.sender_ordinal(),
        sender_count: value.sender_count().get(),
    }
}

fn decode_inbound(
    src: &novarocks::TaskExchangeInbound,
    path: FieldPath,
) -> Result<ExchangeInbound, ProtocolError> {
    let node = decode_nonnegative_node(
        src.destination_node_id,
        path.clone().field("destination_node_id"),
    )?;
    let delivery = match novarocks::ExchangeDeliveryRequirement::try_from(src.delivery) {
        Ok(novarocks::ExchangeDeliveryRequirement::DemandDriven) => {
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
        }
        Ok(novarocks::ExchangeDeliveryRequirement::MustDrain) => {
            novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
        }
        Ok(novarocks::ExchangeDeliveryRequirement::Unspecified) | Err(_) => {
            return Err(invalid_enum(
                path.field("delivery"),
                "inbound delivery must be a known non-default value",
            ));
        }
    };
    if src.sources.is_empty() {
        return Err(missing(
            path.clone().field("sources"),
            "inbound exchange node requires at least one frozen source",
        ));
    }
    let mut sources = Vec::with_capacity(src.sources.len());
    for (index, source) in src.sources.iter().enumerate() {
        let source_path = path.clone().field("sources").index(index);
        let task = source.task.as_ref().ok_or_else(|| {
            missing(
                source_path.clone().field("task"),
                "exchange source requires a task identity",
            )
        })?;
        let task = decode_task_identity(task, source_path.clone().field("task"))?;
        sources.push(ExchangeSource::new(task, source.sender_ordinal));
    }
    let inbound = ExchangeInbound::try_new(node, sources, delivery).map_err(|error| match error {
        novarocks_execution_types::task_execution::descriptor::DescriptorError::DuplicateInboundSource(
            _,
        ) => duplicate(path.clone(), error.to_string()),
        novarocks_execution_types::task_execution::descriptor::DescriptorError::InvalidInboundSenderOrdinals {
            ..
        } => inconsistent(path.clone(), error.to_string()),
        _ => inconsistent(path.clone(), error.to_string()),
    })?;
    let Some(roster) = &src.position_shard_source_dops else {
        return Ok(inbound);
    };
    let roster_path = path.field("position_shard_source_dops");
    let dops_path = roster_path.clone().field("sender_dops");
    if roster.sender_dops.len() != inbound.sources().len() {
        return Err(inconsistent(
            dops_path,
            "position-shard roster must cover the exact frozen sender set",
        ));
    }
    let dops = roster
        .sender_dops
        .iter()
        .enumerate()
        .map(|(ordinal, &dop)| {
            NonZeroU32::new(dop).ok_or_else(|| {
                out_of_range(
                    dops_path.clone().index(ordinal),
                    "position-shard sender DOP must be positive",
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    inbound
        .try_with_position_shard_source_dops(dops)
        .map_err(|error| inconsistent(roster_path, error.to_string()))
}

fn encode_inbound(value: &ExchangeInbound) -> novarocks::TaskExchangeInbound {
    novarocks::TaskExchangeInbound {
        destination_node_id: value.node_id().get(),
        delivery: (match value.delivery() {
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven => {
                novarocks::ExchangeDeliveryRequirement::DemandDriven
            }
            novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain => {
                novarocks::ExchangeDeliveryRequirement::MustDrain
            }
        }) as i32,
        sources: value
            .sources()
            .iter()
            .map(|source| novarocks::TaskExchangeSource {
                task: Some(encode_task_identity(source.task())),
                sender_ordinal: source.sender_ordinal(),
            })
            .collect(),
        position_shard_source_dops: value.position_shard_source_dops().map(|dops| {
            novarocks::TaskPositionShardSourceDops {
                sender_dops: dops.iter().map(|dop| dop.get()).collect(),
            }
        }),
    }
}

/// Decodes the frozen push exchange topology of one task.
pub fn decode_topology(
    src: &novarocks::TaskExchangeTopology,
    path: FieldPath,
) -> Result<ExchangeTopology, ProtocolError> {
    let mut outbound = Vec::with_capacity(src.outbound.len());
    for (index, edge) in src.outbound.iter().enumerate() {
        outbound.push(decode_edge(
            edge,
            path.clone().field("outbound").index(index),
        )?);
    }
    let mut inbound = Vec::with_capacity(src.inbound.len());
    for (index, node) in src.inbound.iter().enumerate() {
        inbound.push(decode_inbound(
            node,
            path.clone().field("inbound").index(index),
        )?);
    }
    ExchangeTopology::try_new(outbound, inbound).map_err(|error| duplicate(path, error.to_string()))
}

pub fn encode_topology(value: &ExchangeTopology) -> novarocks::TaskExchangeTopology {
    novarocks::TaskExchangeTopology {
        outbound: value.outbound().iter().map(encode_edge).collect(),
        inbound: value.inbound().iter().map(encode_inbound).collect(),
    }
}

/// Decodes an immutable task descriptor.
///
/// Only the descriptor's own structure is proved here: identity, a nonzero
/// parallelism, bounded and unique split plan nodes, and a locally consistent
/// topology. Its relation to the static plan is proved by the backend that
/// wins the task's creation, which is the only owner that decodes that plan.
pub fn decode_task_descriptor(
    src: &novarocks::TaskDescriptor,
    path: FieldPath,
) -> Result<TaskDescriptor, ProtocolError> {
    let identity = src.identity.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("identity"),
            "task descriptor requires an identity",
        )
    })?;
    let identity = decode_task_identity(identity, path.clone().field("identity"))?;

    let coordinator_path = path.clone().field("coordinator_process_id");
    let coordinator = crate::identity::decode_coordinator_process_id(
        src.coordinator_process_id.as_ref().ok_or_else(|| {
            missing(
                coordinator_path.clone(),
                "task descriptor requires a coordinator process",
            )
        })?,
        coordinator_path,
    )?;
    use novarocks::task_descriptor::Width;
    use novarocks_execution_types::descriptor::TaskWidth;
    let width = match src.width.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("width"),
            "task descriptor requires a width choice",
        )
    })? {
        Width::WorkerLocal(_) => TaskWidth::WorkerLocal,
        Width::Bound(value) => {
            TaskWidth::Bound(NonZeroUsize::new(*value as usize).ok_or_else(|| {
                invalid(
                    path.clone().field("bound"),
                    "bound task width must be nonzero",
                )
            })?)
        }
    };

    let topology = src.topology.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("topology"),
            "task descriptor requires an exchange topology",
        )
    })?;
    let topology = decode_topology(topology, path.clone().field("topology"))?;

    Ok(TaskDescriptor::new(identity, coordinator, width, topology))
}

pub fn encode_task_descriptor(value: &TaskDescriptor) -> novarocks::TaskDescriptor {
    novarocks::TaskDescriptor {
        identity: Some(encode_task_identity(value.identity())),
        coordinator_process_id: Some(crate::identity::encode_coordinator_process_id(
            value.coordinator_process_id(),
        )),
        width: Some(match value.width() {
            novarocks_execution_types::descriptor::TaskWidth::WorkerLocal => {
                novarocks::task_descriptor::Width::WorkerLocal(Default::default())
            }
            novarocks_execution_types::descriptor::TaskWidth::Bound(value) => {
                novarocks::task_descriptor::Width::Bound(value.get() as u32)
            }
        }),
        topology: Some(encode_topology(value.topology())),
    }
}

#[cfg(test)]
mod inbound_delivery_tests {
    use super::*;

    #[test]
    fn inbound_delivery_rejects_unspecified_or_unknown() {
        let inbound = |delivery| novarocks::TaskExchangeInbound {
            destination_node_id: 1,
            sources: Vec::new(),
            delivery,
            position_shard_source_dops: None,
        };
        for delivery in [0, -1, 99] {
            let error = decode_inbound(&inbound(delivery), FieldPath::root("inbound")).unwrap_err();
            assert_eq!(error.kind(), &crate::ProtocolErrorKind::InvalidEnum);
            assert_eq!(error.path().to_string(), "inbound.delivery");
        }
    }
}
