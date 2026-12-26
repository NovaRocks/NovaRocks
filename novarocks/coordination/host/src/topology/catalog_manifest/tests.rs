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

use super::*;
use crate::topology::{ClusterWorkerOpenConfig, NodeVersionStatus};
use crate::{WorkerProcessObservation, WorkerProcessObservationPort, WorkerTopologyPort};
use novarocks_cluster_types::ClusterRole;
use novarocks_cluster_types::NodeVersion;
use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion};
use novarocks_execution_types::{CatalogManifest, WorkerProcessDescriptor};
use tokio::sync::Notify;

const LOCAL_VERSION: &str = "novarocks-00000006";

impl CatalogManifestPageRequest {
    fn respond(
        self,
        process: WorkerProcessId,
        material: &CatalogManifest,
        limit: usize,
    ) -> Result<CatalogManifestPageResponse, String> {
        let reply = novarocks_rpc_codec::catalog_manifest::CatalogManifestPageRequest::new(
            self.process_id,
            self.root,
            self.offset,
            self.maximum_response_bytes,
        )
        .respond(process, material, limit)
        .map_err(|e| e.to_string())?
        .into_proto();
        Ok(CatalogManifestPageResponse {
            request: self,
            entries: reply.entries,
            last: reply.last,
        })
    }
}

fn service(strict: bool) -> Arc<CoordinatorNodeManager> {
    let config = ClusterWorkerOpenConfig::new(
        ClusterRole::Coordinator,
        NodeVersion::try_new(LOCAL_VERSION).unwrap(),
        Duration::from_secs(1),
        1,
    )
    .unwrap();
    let config = if strict {
        config.with_required_catalog_manifest(CatalogManagementMode::Static)
    } else {
        config
    };
    Arc::new(CoordinatorNodeManager::new(
        &config,
        "manifest-topology".into(),
        |_, _| unreachable!(),
    ))
}

fn backend(
    port: i32,
    version: &str,
    commitment: Option<CatalogManifestCommitment>,
) -> WorkerProcessDescriptor {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let descriptor = WorkerProcessDescriptor::try_new(
        process,
        RuntimeEndpoint::new("be.test", port).unwrap(),
        RuntimeEndpoint::new("control.test", port + 1000).unwrap(),
        "manifest-topology",
        "test",
        NodeVersion::try_new(version).unwrap(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap();
    match commitment {
        Some(commitment) => descriptor.with_catalog_manifest(commitment).unwrap(),
        None => descriptor,
    }
}

fn observe(service: &CoordinatorNodeManager, descriptor: &WorkerProcessDescriptor) {
    service.observe_backend_for_test(descriptor);
}

fn manifest(name: &str) -> Arc<CatalogManifest> {
    Arc::new(
        CatalogManifest::try_from_handles([CatalogHandle::new(
            CatalogName::try_from_canonical(name).unwrap(),
            CatalogVersion::from_bytes([3; 32]),
        )])
        .unwrap(),
    )
}

#[test]
fn a_same_version_requires_a_manifest_and_a_different_version_is_excluded() {
    let strict = service(true);
    let same = backend(9100, LOCAL_VERSION, None);
    observe(&strict, &same);
    let row = &strict.backend_rows().unwrap()[0];
    assert!(!row.eligible);
    assert_eq!(
        row.last_heartbeat_result,
        Some("invalid_catalog_commitment")
    );

    let commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, manifest("foreign").root());
    let foreign = backend(9101, "novarocks-00000007", Some(commitment));
    observe(&strict, &foreign);
    let state = strict.published.borrow();
    let row = &state.registrations[foreign.control_endpoint().rpc_endpoint()];
    let facts = row.process.as_ref().unwrap();
    assert!(facts.exact_identity_verified);
    assert_eq!(facts.version_status, NodeVersionStatus::Mismatch);
    assert!(ManifestSource::from_registration(row).is_none());
    drop(state);
    let snapshot = strict.snapshot().unwrap();
    assert_eq!(
        snapshot.catalog_management_mode(),
        Some(CatalogManagementMode::Static)
    );
    assert!(snapshot.targets().is_empty());

    let fixture = service(false);
    observe(&fixture, &same);
    let snapshot = fixture.snapshot().unwrap();
    assert_eq!(snapshot.catalog_management_mode(), None);
    assert_eq!(snapshot.targets().len(), 1);
    assert!(snapshot.targets()[0].catalog_manifest().is_none());
}

#[test]
fn a_valid_successor_with_an_incompatible_catalog_mode_is_observed_without_placement() {
    let service = service(true);
    let root = manifest("source").root();
    let old = backend(
        9100,
        LOCAL_VERSION,
        Some(CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            root,
        )),
    );
    observe(&service, &old);
    let binding = service.registered_observation(&old);
    let replacement = backend(
        9100,
        LOCAL_VERSION,
        Some(CatalogManifestCommitment::new(
            CatalogManagementMode::DevMemory,
            root,
        )),
    );
    observe(&service, &replacement);
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.identity_verified && !row.eligible);
    assert!(row.diagnostic_status.contains("CatalogModeMismatch"));
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Replaced {
            current_process: replacement.process_id()
        }
    );
}

#[test]
fn replacement_is_observed_before_placement_and_cannot_use_an_old_manifest() {
    let service = service(true);
    let material = manifest("shared");
    let commitment = CatalogManifestCommitment::new(CatalogManagementMode::Static, material.root());

    let retired = backend(9100, LOCAL_VERSION, Some(commitment));
    observe(&service, &retired);
    let pending_manifest = |process: &WorkerProcessDescriptor| {
        let state = service.published.borrow();
        ManifestSource::from_registration(
            &state.registrations[process.control_endpoint().rpc_endpoint()],
        )
        .unwrap()
    };
    let old_source = pending_manifest(&retired);
    let before = service.snapshot().unwrap();
    assert!(before.targets().is_empty());
    let placement_changes = service.subscribe_changes();
    let process_changes = service.subscribe_process_changes();

    let binding = service.registered_observation(&retired);
    let replacement = backend(9100, LOCAL_VERSION, Some(commitment));
    observe(&service, &replacement);
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Replaced {
            current_process: replacement.process_id(),
        }
    );
    assert!(process_changes.has_changed().unwrap());
    assert!(!placement_changes.has_changed().unwrap());

    let verified = |source: &ManifestSource| {
        let reader = CatalogManifestReader::new(source.process_id, source.commitment.root());
        let page = material.page(source.process_id, 0, 1024).unwrap();
        let CatalogManifestProgress::Verified(manifest) = reader.accept_page(page).unwrap() else {
            panic!("the test manifest fits one page");
        };
        manifest
    };
    service.publish_catalog_manifest(&old_source, verified(&old_source));
    assert!(service.snapshot().unwrap().places_the_same_work_as(&before));
    assert!(!placement_changes.has_changed().unwrap());

    let replacement_source = pending_manifest(&replacement);
    service.publish_catalog_manifest(&replacement_source, verified(&replacement_source));
    let after = service.snapshot().unwrap();
    assert_eq!(after.revision(), before.revision() + 1);
    assert!(placement_changes.has_changed().unwrap());
    let [target] = after.targets() else {
        panic!("the verified replacement is the sole placement target");
    };
    assert_eq!(target.process_id(), Ok(replacement.process_id()));
    assert_eq!(target.catalog_manifest().unwrap().root(), commitment.root());

    use crate::topology::REGISTRATION_TTL;
    let now = Instant::now() + REGISTRATION_TTL;
    let endpoint = replacement.control_endpoint().rpc_endpoint().clone();
    service
        .register(endpoint.clone(), replacement.process_id(), Some(now))
        .unwrap();
    service.complete_probe(
        &service.test_probe(&endpoint, now),
        crate::topology::test_heartbeat(&replacement),
        Some(now),
    );
    service.publish_catalog_manifest(&replacement_source, verified(&replacement_source));
    assert!(service.snapshot().unwrap().targets().is_empty());
    let new_source = pending_manifest(&replacement);
    service.publish_catalog_manifest(&new_source, verified(&new_source));
    assert_eq!(
        service.snapshot().unwrap().targets()[0].process_id(),
        Ok(replacement.process_id())
    );
}

struct ReportDrop(Arc<Notify>);

impl Drop for ReportDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

async fn wait_target(service: &CoordinatorNodeManager, target: WorkerProcessId) {
    let mut revisions = service.subscribe_changes();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if service
                .snapshot()
                .unwrap()
                .targets()
                .iter()
                .any(|entry| entry.process_id() == Ok(target) && entry.catalog_manifest().is_some())
            {
                return;
            }
            revisions.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

type Responders = Arc<parking_lot::Mutex<BTreeMap<RpcEndpoint, (WorkerProcessDescriptor, usize)>>>;

fn managed() -> (Arc<CoordinatorNodeManager>, Responders) {
    let mut manager = service(true);
    let responders = Responders::default();
    let replies = responders.clone();
    Arc::get_mut(&mut manager).unwrap().heartbeat_probe = Arc::new(move |endpoint, _| {
        let mut rows = replies.lock();
        let (descriptor, count) = rows.get_mut(&endpoint).unwrap();
        *count += 1;
        let outcome = crate::topology::test_heartbeat(descriptor);
        Box::pin(async move { outcome.into() })
    });
    (manager, responders)
}

async fn announce(
    service: &CoordinatorNodeManager,
    responders: &Responders,
    descriptor: &WorkerProcessDescriptor,
) {
    let endpoint = descriptor.control_endpoint().rpc_endpoint().clone();
    responders
        .lock()
        .insert(endpoint.clone(), (descriptor.clone(), 0));
    service
        .register_backend(endpoint, descriptor.process_id())
        .await
        .unwrap();
}

fn coordination() -> crate::topology::CoordinationExecutor {
    crate::topology::CoordinationExecutor::for_test(tokio::runtime::Handle::current())
}

#[tokio::test]
async fn a_partial_slow_manifest_does_not_block_another_process_and_is_cancelled_on_replacement() {
    let (service, responders) = managed();
    let slow_manifest = manifest(&"x".repeat(200));
    let fast_manifest = manifest("fast");
    let slow_commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, slow_manifest.root());
    let fast_commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, fast_manifest.root());
    let slow = backend(9100, LOCAL_VERSION, Some(slow_commitment));
    let fast = backend(9101, LOCAL_VERSION, Some(fast_commitment));
    let replacement = backend(9100, LOCAL_VERSION, Some(fast_commitment));

    let slow_id = slow.process_id();
    let blocked_on_second_page = Arc::new(Notify::new());
    let read_exited = Arc::new(Notify::new());
    let blocked = blocked_on_second_page.clone();
    let exited = read_exited.clone();
    let limits = CatalogManifestFetchLimits {
        response_bytes: NonZeroUsize::new(96).unwrap(),
    };
    service.start(&coordination(), limits, move |_, request, _| {
        let slow_manifest = slow_manifest.clone();
        let fast_manifest = fast_manifest.clone();
        let blocked = blocked.clone();
        let exited = exited.clone();
        async move {
            if request.process_id == slow_id && request.offset != 0 {
                let _guard = ReportDrop(exited);
                blocked.notify_one();
                return std::future::pending().await;
            }
            let manifest = if request.process_id == slow_id {
                slow_manifest
            } else {
                fast_manifest
            };
            request
                .respond(request.process_id, &manifest, 96)
                .map_err(|err| err.to_string())
        }
    });
    announce(&service, &responders, &slow).await;
    announce(&service, &responders, &fast).await;
    tokio::time::timeout(Duration::from_secs(4), blocked_on_second_page.notified())
        .await
        .unwrap();
    wait_target(&service, fast.process_id()).await;
    let snapshot = service.snapshot().unwrap();
    assert_eq!(snapshot.targets().len(), 1);
    assert_eq!(
        snapshot.targets()[0].process_id().unwrap(),
        fast.process_id()
    );

    tokio::time::timeout(Duration::from_secs(3), async {
        while responders.lock()[slow.control_endpoint().rpc_endpoint()].1 < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    announce(&service, &responders, &replacement).await;
    tokio::time::timeout(Duration::from_secs(4), read_exited.notified())
        .await
        .unwrap();
    wait_target(&service, replacement.process_id()).await;
    let snapshot = service.snapshot().unwrap();
    assert_eq!(snapshot.targets().len(), 2);
    assert!(
        snapshot
            .targets()
            .iter()
            .all(|target| target.process_id().unwrap() != slow_id)
    );
    service
        .shutdown_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    assert!(service.root.lock().await.is_none());
}

#[tokio::test]
async fn thirty_two_blocked_processes_do_not_hold_the_next_manifest() {
    let (service, responders) = managed();
    let data = manifest("next");
    let commitment = CatalogManifestCommitment::new(CatalogManagementMode::Static, data.root());
    let fast = backend(9900, LOCAL_VERSION, Some(commitment));
    let fast_id = fast.process_id();
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    let started = blocked.clone();
    // Each pending page keeps its own position until its future exits.
    let positions = Arc::new(tokio::sync::Semaphore::new(32));
    let waiting = positions.clone();
    service.start(
        &coordination(),
        CatalogManifestFetchLimits {
            response_bytes: NonZeroUsize::new(96).unwrap(),
        },
        move |_, request, _| {
            let data = data.clone();
            let started = started.clone();
            let waiting = waiting.clone();
            async move {
                if request.process_id != fast_id {
                    let _position = waiting.try_acquire_owned().unwrap();
                    started.add_permits(1);
                    return std::future::pending().await;
                }
                request
                    .respond(fast_id, &data, 96)
                    .map_err(|err| err.to_string())
            }
        },
    );
    for index in 0..32 {
        announce(
            &service,
            &responders,
            &backend(9200 + index, LOCAL_VERSION, Some(commitment)),
        )
        .await;
    }
    tokio::time::timeout(Duration::from_secs(4), blocked.acquire_many(32))
        .await
        .unwrap()
        .unwrap()
        .forget();
    announce(&service, &responders, &fast).await;
    wait_target(&service, fast_id).await;
    assert_eq!(blocked.available_permits(), 0);
    assert_eq!(positions.available_permits(), 0);
    assert_eq!(service.snapshot().unwrap().targets().len(), 1);
    service
        .shutdown_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(positions.available_permits(), 32);
    assert!(service.root.lock().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn interrupted_collection_starts_at_page_zero_after_the_observation_period() {
    let (service, responders) = managed();
    let material = manifest(&"x".repeat(200));
    let commitment = CatalogManifestCommitment::new(CatalogManagementMode::Static, material.root());
    let process = backend(9200, LOCAL_VERSION, Some(commitment));
    let attempts = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recorded = attempts.clone();
    service.start(
        &coordination(),
        CatalogManifestFetchLimits::test(),
        move |_, request, _| {
            let material = material.clone();
            let recorded = recorded.clone();
            async move {
                let offset = request.offset;
                let mut pages = recorded.lock();
                pages.push((offset, tokio::time::Instant::now()));
                assert!(
                    pages.len() != 2,
                    "page reader failed after a partial manifest"
                );
                request
                    .respond(request.process_id, &material, 96)
                    .map_err(|err| err.to_string())
            }
        },
    );
    announce(&service, &responders, &process).await;
    wait_target(&service, process.process_id()).await;
    {
        let pages = attempts.lock();
        assert_eq!(pages[0].0, 0);
        assert_ne!(pages[1].0, 0);
        assert_eq!(pages[2].0, 0);
        assert!(pages[2].1 >= pages[1].1 + Duration::from_secs(1));
    }
    service
        .shutdown_until((tokio::time::Instant::now() + Duration::from_secs(1)).into_std())
        .await
        .unwrap();
}
