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

//! Exact encoded sizes from frozen task membership. No channels or I/O.
use novarocks_coordination::creation::{CreationCodec, GraphError, TaskCreationSeed};
use novarocks_execution_types::{MaxWait, TaskDescriptor};
use prost::Message;

pub const CREATION_CODEC: CreationCodec = CreationCodec {
    deployment,
    create,
    encode: |descriptor: &TaskDescriptor| {
        novarocks_rpc_codec::descriptor::encode_task_descriptor(descriptor).encode_to_vec()
    },
};

/// Stateless codec arithmetic shared by the real core and protocol fixtures.
pub fn price_task(
    fields: novarocks_attempt::dispatch::TaskOperationFields<'_>,
) -> Result<novarocks_attempt::start::OperationSize, novarocks_attempt::error::TaskExecutionError> {
    use novarocks_attempt::{
        dispatch::TaskOperationFields, effect::TaskDomainIntent, start::OperationSize,
    };
    use novarocks_rpc_codec::operation::wire_size::{self, UpdateFields};
    let sizes = match fields {
        TaskOperationFields::Update {
            identity,
            wait,
            domain,
        } => {
            let fields = match domain {
                TaskDomainIntent::SplitAssignment { queued_bytes, .. } => {
                    UpdateFields::Split(*queued_bytes)
                }
                TaskDomainIntent::OpenExchangeEdges { edges } => UpdateFields::Open(edges),
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    UpdateFields::Withdraw(destinations)
                }
                TaskDomainIntent::TaskDynamicFilter { version, payload } => {
                    UpdateFields::Filter(*version, payload.queued_bytes)
                }
            };
            wire_size::task_update_sizes(wait, identity, fields)
        }
        TaskOperationFields::Cancel(request) => wire_size::cancel(request, true)
            .and_then(wire_size::batch_item)
            .and_then(|item| Ok((item, wire_size::cancel_reply_bound()?))),
    };
    let (request, reply) = sizes.map_err(|_| {
        novarocks_attempt::error::TaskExecutionError::Schedule(
            "Task operation size overflow".into(),
        )
    })?;
    Ok(OperationSize { request, reply })
}

/// Price one deployment from its borrowed membership before allocation.
fn deployment(seed: &TaskCreationSeed) -> Result<usize, GraphError> {
    use novarocks_rpc_codec::creation::size as wire_size;
    use prost::encoding::encoded_len_varint;
    let failure = || GraphError::Schedule("creation sizing overflow".into());
    let add = |a: usize, b: usize| a.checked_add(b).ok_or_else(failure);
    let mut topology_bytes = 0usize;
    for edge_id in seed.outbound() {
        let edge = seed.edge(*edge_id)?;
        let ordinal = edge.producer_ordinal(seed.identity())?;
        let mut bytes = wire_size::edge_header(
            edge.edge_id.get(),
            edge.destination_node_id.get(),
            edge.partitioning,
            ordinal,
            edge.sender_count.get(),
        );
        for destination in edge.destinations.iter() {
            let destination = wire_size::destination(
                destination.task,
                destination.endpoint.host(),
                destination.endpoint.port() as u16,
                edge.destination_node_id.get(),
            )
            .map_err(|_| failure())?;
            bytes = add(
                bytes,
                wire_size::message(4, destination).map_err(|_| failure())?,
            )?;
        }
        topology_bytes = add(
            topology_bytes,
            wire_size::message(1, bytes).map_err(|_| failure())?,
        )?;
    }
    for (node, edge_ids) in seed.inbound() {
        let mut bytes = 0usize;
        let mut source_dop_bytes = 0usize;
        let mut delivery = None;
        for edge_id in edge_ids.iter() {
            let edge = seed.edge(*edge_id)?;
            if delivery.is_some_and(|d| d != edge.delivery) {
                return Err(GraphError::Schedule(
                    "creation delivery requirements conflict".into(),
                ));
            }
            delivery = Some(edge.delivery);
            for producer in edge.producers.iter() {
                let source = wire_size::source(producer.task, producer.sender_ordinal)
                    .map_err(|_| failure())?;
                bytes = add(bytes, wire_size::message(2, source).map_err(|_| failure())?)?;
                if let Some(dop) = producer.position_shard_dop {
                    source_dop_bytes =
                        add(source_dop_bytes, encoded_len_varint(u64::from(dop.get())))?;
                }
            }
        }
        let delivery = delivery
            .ok_or_else(|| GraphError::Schedule("creation input has no producer edge".into()))?;
        bytes = add(bytes, wire_size::inbound_header(node.get(), delivery))?;
        if source_dop_bytes != 0 {
            let roster = wire_size::packed(1, source_dop_bytes).map_err(|_| failure())?;
            bytes = add(bytes, wire_size::message(4, roster).map_err(|_| failure())?)?;
        }
        topology_bytes = add(
            topology_bytes,
            wire_size::message(2, bytes).map_err(|_| failure())?,
        )?;
    }
    wire_size::descriptor(seed.identity(), seed.width(), topology_bytes).map_err(|_| failure())
}

fn create(
    wait: MaxWait,
    fragment_bytes: usize,
    deployment_bytes: usize,
) -> Result<novarocks_attempt::start::OperationSize, GraphError> {
    let size = novarocks_attempt::start::OperationSize {
        request: novarocks_rpc_codec::operation::wire_size::pending_create(
            wait,
            fragment_bytes,
            deployment_bytes,
        )
        .map_err(|_| GraphError::Schedule("Create request length overflow".into()))?,
        reply: novarocks_rpc_codec::operation::wire_size::create_reply_bound()
            .map_err(|_| GraphError::Schedule("Create reply length overflow".into()))?,
    };
    Ok(size)
}

pub fn price_header(
    node_execution: novarocks_execution_types::NodeExecutionRef,
    facts: &novarocks_coordination::header::NodeExecutionCreationHeaderFacts,
    wait: MaxWait,
) -> Result<(novarocks_attempt::start::OperationSize, bool), GraphError> {
    use novarocks_rpc_codec::{domain::stored_message, operation::wire_size};
    let filter = stored_message::<novarocks_proto::novarocks::RuntimeFilterContribution>(
        facts.initial_runtime_filter.as_ref(),
    )
    .ok_or_else(|| GraphError::Schedule("missing original runtime filter contribution".into()))?;
    let has_runtime_filter = filter.install.is_some();
    let request = wire_size::pending_creation_header(
        wait,
        wire_size::PendingCreationHeader {
            node_execution,
            identity: &facts.identity,
            catalog_binding: facts.catalog_binding.as_ref(),
            initial_runtime_filter: facts.initial_runtime_filter.as_ref(),
            query_options: facts.query_options.as_ref(),
            initial_credential: &facts.initial_credential,
            has_query_deadline: facts.query_deadline.is_some(),
            timing: facts.timing,
        },
    )
    .map_err(|_| GraphError::Schedule("invalid creation header content or wire size".into()))?;
    let reply = wire_size::creation_header_reply_bound()
        .map_err(|_| GraphError::Schedule("creation header reply overflow".into()))?;

    Ok((
        novarocks_attempt::start::OperationSize { request, reply },
        has_runtime_filter,
    ))
}

pub fn transport_limits(
    transport: novarocks_rpc_codec::TransportBudget,
) -> novarocks_attempt::config::FrozenTransportLimits {
    use novarocks_attempt::config::FrozenTransportLimits;
    use novarocks_rpc_codec::rpc::RpcMethod;
    let message_limits = transport.message_limits();
    let response_field = |control| {
        let method = if control {
            RpcMethod::ApplyTaskControlOperations
        } else {
            RpcMethod::ApplyTaskOperations
        };
        novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
            crate::transport::apply_response_limit(message_limits, method),
        )
    };
    FrozenTransportLimits {
        ordinary_request_max_bytes: message_limits.request_max_bytes(false),
        ordinary_response_max_bytes: message_limits.response_max_bytes(false),
        control_request_max_bytes: message_limits.request_max_bytes(true),
        control_response_max_bytes: message_limits.response_max_bytes(true),
        ordinary_response_limit_field_bytes: response_field(false),
        control_response_limit_field_bytes: response_field(true),
    }
}

#[cfg(test)]
mod tests;
