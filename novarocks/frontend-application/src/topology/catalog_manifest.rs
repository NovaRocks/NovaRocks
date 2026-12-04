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
use novarocks_execution_contract::{
    BackendReportedState, CatalogManagementMode, CatalogManifestCommitment,
    CatalogManifestProgress, CatalogManifestReader, RuntimeEndpoint, VerifiedCatalogManifest,
    native_result_support::NativeResultSupportGeometry,
};
use novarocks_proto_codec::catalog_manifest::{
    CatalogManifestPageRequest, CatalogManifestPageResponse,
};
use novarocks_types::BackendProcessId;

use super::{
    BackendFacts, ClusterBackendService, NodeVersionStatus, advance_if_membership_changed,
    revision_members,
};
use crate::native::data_runtime::FrontendDataRuntime;

#[derive(Clone, Copy)]
pub(super) struct CatalogManifestFetchLimits {
    concurrent_targets: NonZeroUsize,
    response_bytes: NonZeroUsize,
}

impl CatalogManifestFetchLimits {
    pub(super) fn from_runtime(runtime: &FrontendDataRuntime) -> Result<Self, String> {
        let geometry = NativeResultSupportGeometry::V1;
        // Use one outstanding page per supported live process and keep each
        // encoded response within the original non-root wire backing. The
        // configured Tonic control limit may be more restrictive.
        let concurrent_targets = usize::try_from(geometry.transport_maximum_live_backends)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or("invalid native catalog manifest concurrency")?;
        let response_bytes = usize::try_from(geometry.transport_nonroot_wire_logical_bytes)
            .ok()
            .and_then(|geometry| {
                NonZeroUsize::new(
                    geometry.min(runtime.task_message_limits().control_response_max_bytes),
                )
            })
            .ok_or("invalid native catalog manifest page response budget")?;
        Ok(Self {
            concurrent_targets,
            response_bytes,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ManifestSource {
    process_id: BackendProcessId,
    endpoint: RuntimeEndpoint,
    commitment: CatalogManifestCommitment,
}

impl ManifestSource {
    fn from_facts(facts: &BackendFacts, now: Instant) -> Option<Self> {
        if !facts.announce_lease_valid
            || facts.announce_lease_expires_at <= now
            || !facts.exact_identity_verified
            || facts.version_status != NodeVersionStatus::Match
            || facts.reported_state != BackendReportedState::Running
            || !facts.endpoint_owned
            || facts.superseded
            || facts.catalog_manifest.is_some()
        {
            return None;
        }
        Some(Self {
            process_id: facts.descriptor.process_id(),
            endpoint: facts.descriptor.control_endpoint().clone(),
            commitment: facts.descriptor.catalog_manifest()?,
        })
    }
}

impl ClusterBackendService {
    pub(super) async fn run_catalog_manifest_collector<Fetch, Read>(
        self: Arc<Self>,
        limits: CatalogManifestFetchLimits,
        fetch: Fetch,
    ) where
        Fetch: Fn(RuntimeEndpoint, CatalogManifestPageRequest, Instant) -> Read + Send + Sync,
        Read: Future<Output = Result<CatalogManifestPageResponse, String>> + Send,
    {
        let mut active = BTreeMap::<BackendProcessId, (ManifestSource, AbortHandle)>::new();
        let mut fetches = FuturesUnordered::new();
        // Retry failed pulls at the role's existing observation cadence.
        // A failure cannot synchronously spin or consume the heartbeat round.
        let mut failed = BTreeSet::new();
        let mut retry = tokio::time::interval(self.heartbeat_interval);
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if self.heartbeat_is_stopping() {
                return;
            }
            let candidates = {
                let state = self.state.lock().expect("frontend topology lock poisoned");
                let now = Instant::now();
                for (process_id, (source, abort)) in &active {
                    let current = state
                        .processes
                        .get(process_id)
                        .and_then(|facts| ManifestSource::from_facts(facts, now));
                    if current.as_ref() != Some(source) {
                        abort.abort();
                    }
                }
                state
                    .processes
                    .values()
                    .filter_map(|facts| ManifestSource::from_facts(facts, now))
                    .filter(|source| {
                        !active.contains_key(&source.process_id)
                            && !failed.contains(&source.process_id)
                    })
                    .take(limits.concurrent_targets.get() - active.len())
                    .collect::<Vec<_>>()
            };

            for source in candidates {
                let (abort, registration) = AbortHandle::new_pair();
                active.insert(source.process_id, (source.clone(), abort));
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
                _ = self.catalog_manifest_wake.notified() => {},
                _ = retry.tick() => {
                    failed.clear();
                }
                Some((source, result)) = fetches.next(), if !fetches.is_empty() => {
                    active.remove(&source.process_id);
                    if let Ok(result) = result {
                        match result {
                            Ok(manifest) => self.publish_catalog_manifest(&source, manifest),
                            Err(error) => {
                                failed.insert(source.process_id);
                                tracing::debug!(process_id = %source.process_id, %error,
                                    "backend catalog manifest pull did not complete");
                            }
                        }
                    }
                }
            }
        }
    }

    fn publish_catalog_manifest(&self, source: &ManifestSource, manifest: VerifiedCatalogManifest) {
        // The stop fence and topology publication are serialized; shutdown
        // cannot run the collector's final stop and then admit a late result.
        let lifecycle = self.heartbeat_signal.lock().unwrap();
        if lifecycle.stopping {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if state.terminal_error.is_some() {
            return;
        }
        let before = revision_members(&state);
        let Some(facts) = state.processes.get_mut(&source.process_id) else {
            return;
        };
        if ManifestSource::from_facts(facts, Instant::now()).as_ref() != Some(source)
            || manifest.process_id() != source.process_id
            || manifest.root() != source.commitment.root()
            || (source.commitment.mode() == CatalogManagementMode::DevMemory
                && !manifest.handles().is_empty())
        {
            return;
        }
        facts.catalog_manifest = Some(Arc::new(manifest));
        let changed = advance_if_membership_changed(&mut state, before).unwrap_or(false);
        drop(state);
        drop(lifecycle);
        self.publish_observation(changed, false);
    }

    pub(super) async fn join_catalog_manifest_collector_until(
        &self,
        deadline: Instant,
    ) -> Result<(), String> {
        loop {
            let terminal = {
                let mut owner = self
                    .catalog_manifest_task
                    .lock()
                    .map_err(|_| "lock frontend catalog manifest collector failed".to_string())?;
                match owner.as_ref() {
                    Some(task) if task.is_finished() => owner.take(),
                    Some(_) => None,
                    None => return Ok(()),
                }
            };
            if let Some(task) = terminal {
                return task.await.map_err(|error| {
                    format!("frontend catalog manifest collector failed: {error}")
                });
            }
            let now = Instant::now();
            if now >= deadline {
                return Err("frontend catalog manifest collector did not stop before the shared shutdown deadline".into());
            }
            tokio::time::sleep(Duration::from_millis(10).min(deadline.duration_since(now))).await;
        }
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
