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
//! Real receive endpoints for tests that own or address them.

use novarocks_execution::exec::chunk::ChunkSchema;
use novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use novarocks_execution::exec::pipeline::pipeline::representation_construction_profile;
use novarocks_execution::runtime::exchange::{
    ExchangeEndpointFactory, ExchangeEndpointInput, ExchangeEndpointObserver, ExchangeKey,
    ExchangeReceiveEndpoint, TestEventObserver,
};
use novarocks_execution::runtime::layout_probe::LayoutProbe;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeInbound, ExchangeInputOrder, ExchangeSource,
    ExchangeStreamIdentity, ExchangeTopology, FragmentNodeId, StageId, TaskId, TaskIdentity,
};
use std::sync::Arc;

/// One open, demand-driven input of `task` with an empty row type. Its senders
/// are the first `senders` Tasks of stage 99 on the same Worker process, and
/// their streams come back in ordinal order.
pub fn endpoint(
    task: TaskIdentity,
    node: i32,
    senders: u32,
    observer: Option<Arc<dyn TestEventObserver>>,
) -> (Arc<ExchangeReceiveEndpoint>, Vec<ExchangeStreamIdentity>) {
    let node = FragmentNodeId::new(node);
    let sources: Vec<_> = (0..senders)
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
    let streams = sources
        .iter()
        .map(|source| ExchangeStreamIdentity::try_new(*source, task, node).unwrap())
        .collect();
    let factory = ExchangeEndpointFactory::default();
    let endpoint = endpoint_from(&factory, task, node, sources, observer);
    (endpoint, streams)
}

/// One open, demand-driven input of `task` with an empty row type that reads
/// `sources` and reports to the listener of `factory`.
pub fn endpoint_from(
    factory: &ExchangeEndpointFactory,
    task: TaskIdentity,
    node: FragmentNodeId,
    sources: Vec<ExchangeSource>,
    observer: Option<Arc<dyn TestEventObserver>>,
) -> Arc<ExchangeReceiveEndpoint> {
    let inbound =
        ExchangeInbound::try_new(node, sources, ExchangeDeliveryRequirement::DemandDriven).unwrap();
    let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound]).unwrap();
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let schema = Arc::new(ChunkSchema::try_new_typed(Vec::new(), storage).unwrap());
    let layouts = LayoutProbe::new("exchange endpoint fixture");
    layouts.reject_above(64 * 1024 * 1024);
    factory
        .create(ExchangeEndpointInput {
            key: ExchangeKey {
                task,
                node_id: node.get(),
            },
            inbound: topology.inbound_index().clone(),
            order: ExchangeInputOrder::Unordered,
            wire_schema: schema.clone(),
            local_schema: schema,
            creation_factory: try_runtime_input_construction_factory(
                representation_construction_profile().unwrap(),
                layouts,
                Arc::default(),
            )
            .unwrap(),
            control: Arc::default(),
            memory: None,
            observer: observer.map(|observer| ExchangeEndpointObserver {
                observer,
                origin: std::time::Instant::now(),
            }),
        })
        .unwrap()
}
