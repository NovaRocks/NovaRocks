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

//! The build input of one endpoint with an empty row type.

use super::*;
use crate::exec::chunk::ChunkSchema;
use novarocks_execution_types::{
    ExchangeInbound, ExchangeSource, ExchangeTopology, StageId, TaskId, TaskIdentity,
};

/// One demand-driven input of `task` whose senders are the first `senders`
/// Tasks of stage 99, and their streams in ordinal order.
pub(crate) fn input(
    task: TaskIdentity,
    node: i32,
    senders: u32,
) -> (ExchangeEndpointInput, Vec<ExchangeStreamIdentity>) {
    let sources = (0..senders)
        .map(|ordinal| {
            let source = TaskIdentity::new(
                task.query_execution_id(),
                StageId::new(99).unwrap(),
                TaskId::new(ordinal + 1).unwrap(),
                task.worker_process_id(),
            );
            ExchangeSource::new(source, ordinal)
        })
        .collect();
    from_sources(task, node, sources)
}

pub(crate) fn from_sources(
    task: TaskIdentity,
    node: i32,
    sources: Vec<ExchangeSource>,
) -> (ExchangeEndpointInput, Vec<ExchangeStreamIdentity>) {
    let node = FragmentNodeId::new(node);
    let streams = sources
        .iter()
        .map(|source| ExchangeStreamIdentity::try_new(*source, task, node).unwrap())
        .collect();
    let inbound =
        ExchangeInbound::try_new(node, sources, ExchangeDeliveryRequirement::DemandDriven).unwrap();
    let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound]).unwrap();
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let schema = Arc::new(ChunkSchema::try_new_typed(Vec::new(), storage).unwrap());
    let input = ExchangeEndpointInput {
        key: ExchangeKey {
            task,
            node_id: node.get(),
        },
        inbound: topology.inbound_index().clone(),
        order: ExchangeInputOrder::Unordered,
        wire_schema: schema.clone(),
        local_schema: schema,
        creation_factory: crate::runtime::task::exchange::test_receiver_creation_factory(),
        control: Arc::default(),
        memory: None,
        #[cfg(novarocks_dev_controls)]
        observer: None,
    };
    (input, streams)
}
