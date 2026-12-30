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

//! One reading of a Worker node, taken when a viewer asks for it.

use std::time::Instant;

use novarocks_cluster_types::{NodeReading, WorkerProcessId};
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_rpc_codec::{node_status, rpc::RpcMethod};

use super::{
    WorkerCalls,
    control_read::{ControlReadError, read_control},
};

pub async fn get_node_status(
    runtime: &WorkerCalls,
    endpoint: &RuntimeEndpoint,
    process_id: WorkerProcessId,
    deadline: Instant,
) -> Result<NodeReading, ControlReadError> {
    let (_, reply) = read_control(
        runtime,
        endpoint,
        process_id,
        RpcMethod::GetNodeStatus,
        deadline,
        |_| node_status::request(process_id),
        |mut grpc, wire| async move { grpc.get_node_status(wire).await },
    )
    .await?;
    node_status::decode(process_id, reply)
        .map_err(|error| ControlReadError::Rejected(error.to_string()))
}
