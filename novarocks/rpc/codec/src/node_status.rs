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

//! One process-bound reading of a Worker node on the Control lane.

use std::time::Duration;

use novarocks_cluster_types::{NodeReading, WorkerProcessId};
use novarocks_proto::novarocks as wire;

use crate::membership::WorkerProcessId as WireProcessId;
use crate::memory_info::check_process;
use crate::{FieldPath, ProtocolError, missing, out_of_range};

const REQUEST: &str = "get_node_status_request";
const RESPONSE: &str = "get_node_status_response";

pub fn request(process_id: WorkerProcessId) -> wire::GetNodeStatusRequest {
    wire::GetNodeStatusRequest {
        expected_process_id: Some(WireProcessId::from_domain(process_id).as_proto().clone()),
    }
}

pub fn check_request(
    raw: &wire::GetNodeStatusRequest,
    process_id: WorkerProcessId,
) -> Result<(), ProtocolError> {
    let path = FieldPath::root(REQUEST).field("expected_process_id");
    check_process(&raw.expected_process_id, process_id, path)
}

pub fn respond(process_id: WorkerProcessId, reading: NodeReading) -> wire::GetNodeStatusResponse {
    wire::GetNodeStatusResponse {
        process_id: Some(WireProcessId::from_domain(process_id).as_proto().clone()),
        processors: Some(reading.processors),
        uptime_millis: Some(u64::try_from(reading.uptime.as_millis()).unwrap_or(u64::MAX)),
        process_cpu_load: reading.process_cpu_load,
        system_cpu_load: reading.system_cpu_load,
        memory_limit_bytes: Some(reading.memory_limit_bytes),
        allocator_bytes: reading.allocator_bytes,
        other_resident_bytes: reading.other_resident_bytes,
    }
}

pub fn decode(
    process_id: WorkerProcessId,
    raw: wire::GetNodeStatusResponse,
) -> Result<NodeReading, ProtocolError> {
    let path = FieldPath::root(RESPONSE);
    check_process(&raw.process_id, process_id, path.field("process_id"))?;
    let absent = |name| missing(path.field(name), "node reading is required");
    let load = |name, value: Option<f64>| match value {
        Some(share) if !(0.0..=1.0).contains(&share) => Err(out_of_range(
            path.field(name),
            "a processor share lies between 0 and 1",
        )),
        value => Ok(value),
    };
    Ok(NodeReading {
        processors: raw.processors.ok_or_else(|| absent("processors"))?,
        uptime: Duration::from_millis(raw.uptime_millis.ok_or_else(|| absent("uptime_millis"))?),
        process_cpu_load: load("process_cpu_load", raw.process_cpu_load)?,
        system_cpu_load: load("system_cpu_load", raw.system_cpu_load)?,
        memory_limit_bytes: raw
            .memory_limit_bytes
            .ok_or_else(|| absent("memory_limit_bytes"))?,
        allocator_bytes: raw.allocator_bytes,
        other_resident_bytes: raw.other_resident_bytes,
    })
}
