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

//! The memory report of one Worker process.

use std::{num::NonZeroUsize, time::Instant};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_rpc_codec::{memory_info::MemoryInfoRequest, rpc::RpcMethod};

use super::{
    WorkerCalls,
    control_read::{ControlReadError, read_control},
};

pub use novarocks_coordination::cluster_memory::MemoryInfoError;
use novarocks_coordination::cluster_memory::{MemoryInfo, MemoryReader};

impl MemoryReader for WorkerCalls {
    async fn read(
        &self,
        endpoint: &RuntimeEndpoint,
        process_id: WorkerProcessId,
        deadline: Instant,
    ) -> Result<MemoryInfo, MemoryInfoError> {
        get_memory_info(self, endpoint, process_id, deadline).await
    }
}

pub async fn get_memory_info(
    runtime: &WorkerCalls,
    endpoint: &RuntimeEndpoint,
    process_id: WorkerProcessId,
    deadline: Instant,
) -> Result<MemoryInfo, MemoryInfoError> {
    let request = |limit| {
        MemoryInfoRequest::new(
            process_id,
            NonZeroUsize::new(limit).expect("validated control response limit is nonzero"),
        )
    };
    let (limit, reply) = read_control(
        runtime,
        endpoint,
        process_id,
        RpcMethod::GetMemoryInfo,
        deadline,
        |limit| request(limit).to_proto(),
        |mut grpc, wire| async move { grpc.get_memory_info(wire).await },
    )
    .await
    .map_err(|error| match error {
        ControlReadError::Timeout => MemoryInfoError::Timeout,
        ControlReadError::Rejected(reason) => MemoryInfoError::Rejected(reason),
        ControlReadError::Transport(reason) => MemoryInfoError::Transport(reason),
    })?;
    request(limit)
        .decode(reply)
        .map(|report| MemoryInfo {
            process_id: report.process_id,
            capacity_bytes: report.capacity_bytes,
            accounted_bytes: report.accounted_bytes,
            residual_bytes: report.residual_bytes,
            balances: report.balances,
        })
        .map_err(|error| MemoryInfoError::Invalid(error.to_string()))
}

#[cfg(test)]
mod tests;
