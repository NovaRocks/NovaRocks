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

//! Process-owned collection and atomic publication of authenticated catalog pages.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::{AbortHandle, Abortable};
use futures::stream::{FuturesUnordered, StreamExt};
use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_execution_types::{
    CatalogManagementMode, CatalogManifestCommitment, CatalogManifestProgress,
    CatalogManifestReader, RuntimeEndpoint, VerifiedCatalogManifest,
};
use novarocks_rpc_codec::catalog_manifest::{
    CatalogManifestPageRequest, CatalogManifestPageResponse,
};

use super::{
    CoordinatorNodeManager, Event, Membership, Registration, advance_if_membership_changed,
    revision_members, update_endpoint_owner,
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;

#[derive(Clone, Copy)]
pub(super) struct CatalogManifestFetchLimits {
    response_bytes: NonZeroUsize,
}

impl CatalogManifestFetchLimits {
    #[cfg(test)]
    pub(super) fn test() -> Self {
        Self {
            response_bytes: NonZeroUsize::new(96).unwrap(),
        }
    }

    pub(super) fn from_runtime(runtime: &CoordinatorDataRuntime) -> Result<Self, String> {
        let response_bytes = NonZeroUsize::new(
            novarocks_execution_types::result_support::NONROOT_WIRE_LOGICAL_BYTES
                .min(runtime.task_message_limits().control_response_max_bytes),
        )
        .ok_or("invalid catalog manifest page response budget")?;
        Ok(Self { response_bytes })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ManifestSource {
    registration_id: u64,
    pub(super) process_id: WorkerProcessId,
    endpoint: RuntimeEndpoint,
    commitment: CatalogManifestCommitment,
}

impl ManifestSource {
    pub(super) fn from_registration(row: &Registration) -> Option<Self> {
        let facts = row.process.as_ref()?;
        if !facts.can_fetch_manifest() || facts.catalog_manifest.is_some() {
            return None;
        }
        Some(Self {
            registration_id: row.id,
            process_id: facts.descriptor.process_id(),
            endpoint: facts.descriptor.control_endpoint().clone(),
            commitment: facts.descriptor.catalog_manifest()?,
        })
    }
}

impl CoordinatorNodeManager {
    pub(super) async fn run_catalog_manifest_collector<Fetch, Read>(
        &self,
        instance: u64,
        limits: CatalogManifestFetchLimits,
        fetch: Fetch,
    ) where
        Fetch: Fn(RuntimeEndpoint, CatalogManifestPageRequest, Instant) -> Read + Send + Sync,
        Read: Future<Output = Result<CatalogManifestPageResponse, String>> + Send,
    {
        let mut targets = self.manifest_targets.subscribe();
        let mut active = BTreeMap::<RpcEndpoint, (ManifestSource, AbortHandle)>::new();
        let mut fetches = FuturesUnordered::new();
        // Retry failed pulls at the role's existing observation cadence.
        // A failure cannot synchronously spin or consume the heartbeat round.
        let mut completed = BTreeSet::new();
        let mut retry = tokio::time::interval(self.heartbeat_interval);
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let current = targets.borrow_and_update().clone();
            for (endpoint, (source, abort)) in &active {
                if current.get(endpoint) != Some(source) {
                    abort.abort();
                }
            }
            let candidates = current
                .values()
                .filter(|source| {
                    !active.contains_key(source.endpoint.rpc_endpoint())
                        && !completed.contains(&(source.registration_id, source.process_id))
                })
                .cloned()
                .collect::<Vec<_>>();

            for source in candidates {
                let (abort, registration) = AbortHandle::new_pair();
                active.insert(
                    source.endpoint.rpc_endpoint().clone(),
                    (source.clone(), abort),
                );
                let fetch = &fetch;
                let page_timeout = self.heartbeat_interval;
                fetches.push(async move {
                    let result = Abortable::new(
                        read_manifest(
                            &source,
                            limits.response_bytes,
                            page_timeout,
                            |request, deadline| fetch(source.endpoint.clone(), request, deadline),
                        ),
                        registration,
                    )
                    .await;
                    (source, result)
                });
            }

            tokio::select! {
                _ = targets.changed() => {},
                _ = retry.tick() => {
                    completed.clear();
                }
                Some((source, result)) = fetches.next(), if !fetches.is_empty() => {
                    active.remove(source.endpoint.rpc_endpoint());
                    if let Ok(result) = result {
                        // Do not issue a duplicate first page while the
                        // membership writer is consuming this completion.
                        completed.insert((source.registration_id, source.process_id));
                        if !self.report(Event::Manifest {instance, source, result}) {return;}
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn publish_catalog_manifest(&self, source: &ManifestSource, manifest: VerifiedCatalogManifest) {
        Membership::new(self).publish_catalog_manifest(source, manifest);
    }
}

impl Membership<'_> {
    pub(super) fn publish_catalog_manifest(
        &mut self,
        source: &ManifestSource,
        manifest: VerifiedCatalogManifest,
    ) {
        let state = &mut self.state;
        if state.terminal_error.is_some() {
            return;
        }
        let before = revision_members(state);
        let Some(row) = state.registrations.get_mut(source.endpoint.rpc_endpoint()) else {
            return;
        };
        if ManifestSource::from_registration(row).as_ref() != Some(source)
            || manifest.process_id() != source.process_id
            || manifest.root() != source.commitment.root()
            || (source.commitment.mode() == CatalogManagementMode::DevMemory
                && !manifest.handles().is_empty())
        {
            return;
        }
        let process = row.process.as_mut().expect("validated manifest source");
        process.catalog_manifest = Some(Arc::new(manifest));
        update_endpoint_owner(
            &mut state.endpoint_owners,
            source.endpoint.rpc_endpoint(),
            process,
        );
        row.publish_process_observation();
        row.refresh_memory_membership();
        let changed = advance_if_membership_changed(state, before).unwrap_or(false);
        self.publish(false, changed);
    }
}

async fn read_manifest<F, Read>(
    source: &ManifestSource,
    response_bytes: NonZeroUsize,
    page_timeout: Duration,
    mut fetch: F,
) -> Result<VerifiedCatalogManifest, String>
where
    F: FnMut(CatalogManifestPageRequest, Instant) -> Read,
    Read: Future<Output = Result<CatalogManifestPageResponse, String>>,
{
    let root = source.commitment.root();
    let mut reader = CatalogManifestReader::new(source.process_id, root);
    loop {
        let request = CatalogManifestPageRequest::new(
            source.process_id,
            root,
            reader.next_offset(),
            response_bytes,
        );
        let deadline = Instant::now()
            .checked_add(page_timeout)
            .ok_or("catalog manifest page deadline cannot be represented")?;
        let response = fetch(request, deadline).await?;
        match reader
            .accept_page(response.page())
            .map_err(|error| error.to_string())?
        {
            CatalogManifestProgress::NeedPage(next) => reader = next,
            CatalogManifestProgress::Verified(result) => return Ok(result),
        }
    }
}

#[cfg(test)]
mod tests;
