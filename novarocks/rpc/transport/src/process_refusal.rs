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

use novarocks_proto::novarocks as proto;
use prost::Message;

/// Trailers-only refusal of a call whose execution is not in this process.
/// The details are the existing WorkerProcessId protobuf for the actual
/// responder, so the caller can tell a replaced process from the original one.
pub fn process_refusal(actual: novarocks_cluster_types::WorkerProcessId) -> tonic::Status {
    let actual = novarocks_rpc_codec::membership::WorkerProcessId::from_domain(actual);
    tonic::Status::with_details(
        tonic::Code::FailedPrecondition,
        "the addressed execution is not in this Worker process",
        actual.as_proto().encode_to_vec().into(),
    )
}

/// Read the authenticated responder carried by such a refusal.
pub fn refusing_process(
    status: &tonic::Status,
) -> Option<novarocks_cluster_types::WorkerProcessId> {
    if status.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    let raw = proto::WorkerProcessId::decode(status.details()).ok()?;
    novarocks_rpc_codec::membership::WorkerProcessId::parse(raw)
        .ok()?
        .domain()
        .ok()
}
