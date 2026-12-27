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

//! Single-call adapters for the coordinator membership service.
use crate::{data_runtime::WorkerCalls, transport as calls};
use futures::future::BoxFuture;
use novarocks_cluster_types::{NodeVersion, RpcEndpoint, WorkerProcessId};
use novarocks_coordination::{
    HeartbeatOutcome,
    topology::{
        CatalogManifestPageRequest, CatalogManifestPageResponse, HeartbeatChannelGeneration,
        HeartbeatReply, LocalProbeFailure, MembershipRpc,
    },
};
use novarocks_execution_types::RuntimeEndpoint;
use std::time::{Duration, Instant};

impl MembershipRpc for WorkerCalls {
    fn deployment_id(&self) -> String {
        self.rpc_trust().deployment_id().as_str().to_owned()
    }
    fn control_response_limit(&self) -> usize {
        self.task_message_limits().control_response_max_bytes
    }
    fn register_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
        generation: &HeartbeatChannelGeneration,
    ) {
        self.register_heartbeat_channel(endpoint, generation)
    }
    fn invalidate_heartbeat_channel(
        &self,
        generation: HeartbeatChannelGeneration,
        retire_ready_connections: bool,
    ) {
        self.invalidate_heartbeat_channel(generation, retire_ready_connections)
    }
    fn invalidate_peer(&self, process: WorkerProcessId) {
        self.invalidate_peer(process)
    }
    fn probe(
        &self,
        endpoint: RpcEndpoint,
        generation: HeartbeatChannelGeneration,
        timeout: Duration,
        version: NodeVersion,
        require_manifest: bool,
    ) -> BoxFuture<'_, HeartbeatReply> {
        Box::pin(async move {
            heartbeat(
                self,
                endpoint,
                generation,
                timeout,
                &version,
                require_manifest,
            )
            .await
        })
    }
    fn fetch_page(
        &self,
        endpoint: RuntimeEndpoint,
        request: CatalogManifestPageRequest,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<CatalogManifestPageResponse, String>> {
        Box::pin(async move {
            let wire = novarocks_rpc_codec::catalog_manifest::CatalogManifestPageRequest::new(
                request.process_id,
                request.root,
                request.offset,
                request.maximum_response_bytes,
            );
            let page = calls::fetch_catalog_manifest_page(self, &endpoint, wire, deadline)
                .await?
                .into_proto();
            Ok(CatalogManifestPageResponse {
                request,
                entries: page.entries,
                last: page.last,
            })
        })
    }
}

pub async fn heartbeat(
    data_runtime: &WorkerCalls,
    endpoint: RpcEndpoint,
    generation: HeartbeatChannelGeneration,
    timeout: Duration,
    local_version: &NodeVersion,
    require_catalog_manifest: bool,
) -> HeartbeatReply {
    let reply = calls::heartbeat(
        data_runtime,
        endpoint,
        generation,
        timeout,
        local_version,
        require_catalog_manifest,
    )
    .await;

    match reply {
        Ok(calls::HeartbeatReply {
            descriptor,
            reported_state,
            num_cores,
            now_ms,
            channel,
        }) => HeartbeatReply {
            outcome: Ok(HeartbeatOutcome::Ok {
                descriptor,
                reported_state,
                num_cores,
                now_ms,
            }),
            channel: channel.map(|acquired| {
                let calls = data_runtime.clone();
                Box::new(move || {
                    calls.discard_heartbeat_response_channel(&acquired);
                }) as Box<dyn FnOnce() + Send>
            }),
        },
        Err(calls::HeartbeatError::Failed(err)) => HeartbeatOutcome::Failed { err }.into(),
        Err(calls::HeartbeatError::LocalInternal(error)) => HeartbeatReply {
            outcome: Err(LocalProbeFailure(error)),
            channel: None,
        },
    }
}
