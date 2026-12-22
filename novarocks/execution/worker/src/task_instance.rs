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

//! Project the runtime instance from the deployment and established options.
//! Compiled scans and outputs are bound separately during preparation.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution::runtime::task::{
    ExchangeInputAssignment, ExchangeInputAssignments, TaskKey,
};
use novarocks_execution_types::FragmentSinkKind;
use novarocks_execution_types::QueryId;
use novarocks_execution_types::task_execution::descriptor::TaskDescriptor;

/// The immutable Execution facts of one fragment instance.
#[derive(Debug)]
pub struct RpcTaskInstanceInput {
    pub query_id: QueryId,
    pub worker_process_id: WorkerProcessId,
    pub task_key: TaskKey,
    pub query_options: QueryOptions,
    pub pipeline_dop: NonZeroUsize,
    pub exchange_inputs: ExchangeInputAssignments,
    pub typed_result_sink: bool,
}

/// The descriptor freezes the complete source set at every receiver.
pub fn project_task_instance(
    descriptor: &TaskDescriptor,
    query_options: QueryOptions,
    sink_kind: FragmentSinkKind,
) -> RpcTaskInstanceInput {
    // The complete inbound source set is the sender count; the topology froze
    // it once, so there is no second count to reconcile it with.
    let exchange_inputs = descriptor
        .topology()
        .inbound()
        .iter()
        .map(|inbound| {
            let senders = NonZeroUsize::new(inbound.sources().len())
                .expect("a validated inbound exchange node has sources");
            let assignment = ExchangeInputAssignment::new(senders);
            let assignment = if sink_kind == FragmentSinkKind::Result
                && inbound.delivery()
                    == novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
            {
                assignment.with_source_roster(std::sync::Arc::from(inbound.sources()))
            } else {
                assignment
            };
            (inbound.node_id(), assignment)
        })
        .collect::<BTreeMap<_, _>>();

    let identity = descriptor.identity();
    RpcTaskInstanceInput {
        query_id: identity.query_execution_id().query_id(),
        worker_process_id: identity.worker_process_id(),
        task_key: TaskKey::new(descriptor.task_key()),
        query_options,
        pipeline_dop: descriptor.pipeline_dop(),
        exchange_inputs: ExchangeInputAssignments::new(exchange_inputs),
        typed_result_sink: sink_kind == FragmentSinkKind::Result,
    }
}
