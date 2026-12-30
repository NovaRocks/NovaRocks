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

//! In-memory reads of this process on the original authenticated Control listener.

use std::{sync::Arc, time::Instant};

use novarocks_cluster_types::{NodeReader, WorkerProcessId};
use novarocks_execution_types::QueryId;
use novarocks_memory::LocalMemoryManager;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::{
    ProtocolError, ProtocolErrorKind, memory_info::MemoryInfoRequest, node_status,
};
use novarocks_rpc_trust::{AuthenticatedRpcCaller, RpcProcessIdentity};
use tonic::{Request, Status};

use crate::rpc_ingress::RpcIngressOwnership;

/// Both process reads accept only a coordinator on the Control ingress. The
/// result is the response limit of that ingress.
fn admit<T>(request: &Request<T>) -> Result<usize, Status> {
    match request
        .extensions()
        .get::<AuthenticatedRpcCaller>()
        .and_then(AuthenticatedRpcCaller::process_identity)
    {
        Some(RpcProcessIdentity::Coordinator(_)) => {}
        Some(RpcProcessIdentity::Worker(_)) => {
            return Err(Status::permission_denied(
                "only a coordinator may read a worker process",
            ));
        }
        None => {
            return Err(Status::unauthenticated(
                "reading a worker process requires an authenticated process identity",
            ));
        }
    }
    let ingress = request.extensions().get::<Arc<RpcIngressOwnership>>();
    let limit = ingress
        .and_then(|owner| owner.control_response_max_bytes())
        .ok_or_else(|| {
            Status::failed_precondition("reading a worker process requires control ingress")
        })?;
    if ingress.is_some_and(|owner| Instant::now() >= owner.deadline()) {
        return Err(Status::deadline_exceeded("worker process read expired"));
    }
    Ok(limit)
}

pub(super) fn node_status(
    request: Request<proto::GetNodeStatusRequest>,
    process_id: WorkerProcessId,
    reader: Option<&NodeReader>,
) -> Result<proto::GetNodeStatusResponse, Status> {
    admit(&request)?;
    node_status::check_request(request.get_ref(), process_id).map_err(status)?;
    let read = reader.ok_or_else(|| Status::unavailable("worker node reading is unavailable"))?;
    Ok(node_status::respond(process_id, read()))
}

pub(super) fn respond(
    request: Request<proto::GetMemoryInfoRequest>,
    process_id: WorkerProcessId,
    manager: Option<&LocalMemoryManager>,
) -> Result<proto::GetMemoryInfoResponse, Status> {
    let limit = admit(&request)?;
    let request = MemoryInfoRequest::parse_for_worker(request.into_inner(), process_id, limit)
        .map_err(status)?;
    let snapshot = manager
        .and_then(LocalMemoryManager::worker_snapshot)
        .ok_or_else(|| Status::unavailable("worker memory pool is unavailable"))?;
    request
        .respond(
            snapshot.capacity_bytes,
            snapshot.accounted_bytes,
            snapshot.residual_bytes,
            snapshot
                .balances
                .into_iter()
                .map(|(id, bytes)| (QueryId::new(id.high() as i64, id.low() as i64), bytes)),
        )
        .map_err(status)
}

fn status(error: ProtocolError) -> Status {
    let detail = error.to_string();
    match error.kind() {
        ProtocolErrorKind::Capacity => Status::resource_exhausted(detail),
        ProtocolErrorKind::Conflict => Status::failed_precondition(detail),
        _ => Status::invalid_argument(detail),
    }
}
