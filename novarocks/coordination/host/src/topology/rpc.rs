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

//! Requests made by the membership writer and its read jobs.
use super::*;
use futures::future::BoxFuture;
use novarocks_execution_types::{CatalogManifestPage, CatalogManifestRoot};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Copy)]
pub struct MembershipMetrics {
    pub announce: fn(&'static str),
    pub heartbeat: fn(&'static str),
    pub publish: fn(WorkerTopologyMetricsSnapshot),
    pub heartbeat_time: fn(Duration),
}

pub trait MembershipRpc: Send + Sync {
    fn deployment_id(&self) -> String;
    fn control_response_limit(&self) -> usize;
    fn register_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
        generation: &HeartbeatChannelGeneration,
    );
    fn invalidate_heartbeat_channel(
        &self,
        generation: HeartbeatChannelGeneration,
        retire_ready_connections: bool,
    );
    fn invalidate_peer(&self, process: WorkerProcessId);
    fn probe(
        &self,
        endpoint: RpcEndpoint,
        generation: HeartbeatChannelGeneration,
        timeout: Duration,
        version: NodeVersion,
        require_manifest: bool,
    ) -> BoxFuture<'_, HeartbeatReply>;
    fn fetch_page(
        &self,
        endpoint: RuntimeEndpoint,
        request: CatalogManifestPageRequest,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<CatalogManifestPageResponse, String>>;
}

#[derive(Debug)]
pub struct LocalProbeFailure(pub String);

pub struct HeartbeatReply {
    pub outcome: Result<HeartbeatOutcome, LocalProbeFailure>,
    /// Discards the acquired channel only if the same physical slot is still current.
    pub channel: Option<Box<dyn FnOnce() + Send>>,
}

impl From<HeartbeatOutcome> for HeartbeatReply {
    fn from(outcome: HeartbeatOutcome) -> Self {
        Self {
            outcome: Ok(outcome),
            channel: None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CatalogManifestPageRequest {
    pub process_id: WorkerProcessId,
    pub root: CatalogManifestRoot,
    pub offset: u64,
    pub maximum_response_bytes: NonZeroUsize,
}

pub struct CatalogManifestPageResponse {
    pub request: CatalogManifestPageRequest,
    pub entries: Vec<u8>,
    pub last: bool,
}

impl CatalogManifestPageResponse {
    pub(super) fn page(&self) -> CatalogManifestPage<'_> {
        CatalogManifestPage {
            process_id: self.request.process_id,
            root: self.request.root,
            offset: self.request.offset,
            bytes: &self.entries,
            last: self.last,
        }
    }
}

/// A topology-owned lifetime for one address pool. Retiring it fences a slot
/// before removing the cache rows, including callers that have yet to dial.
#[derive(Clone, Debug)]
pub struct HeartbeatChannelGeneration {
    retired: Arc<AtomicBool>,
}

impl Default for HeartbeatChannelGeneration {
    fn default() -> Self {
        Self::new()
    }
}
impl HeartbeatChannelGeneration {
    pub fn new() -> Self {
        Self {
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
}

impl PartialEq for HeartbeatChannelGeneration {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.retired, &other.retired)
    }
}

impl Eq for HeartbeatChannelGeneration {}

impl std::hash::Hash for HeartbeatChannelGeneration {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&Arc::as_ptr(&self.retired), state);
    }
}
