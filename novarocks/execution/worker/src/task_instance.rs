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

use std::num::NonZeroUsize;
use std::sync::Arc;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution::runtime::task::{ExchangeInputAssignments, TaskKey};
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
}

/// The descriptor freezes the complete source set at every receiver.
pub fn project_task_instance(
    descriptor: &TaskDescriptor,
    query_options: QueryOptions,
    pipeline_dop: NonZeroUsize,
) -> RpcTaskInstanceInput {
    let identity = descriptor.identity();
    RpcTaskInstanceInput {
        query_id: identity.query_execution_id().query_id(),
        worker_process_id: identity.worker_process_id(),
        task_key: TaskKey::new(descriptor.task_key()),
        query_options,
        pipeline_dop,
        exchange_inputs: ExchangeInputAssignments::new(Arc::clone(
            descriptor.topology().inbound_index(),
        )),
    }
}
