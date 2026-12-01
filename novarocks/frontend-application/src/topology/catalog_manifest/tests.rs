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
use crate::topology::{ClusterBackendOpenConfig, Compatibility};
use novarocks_execution_contract::{
    AdmissionEpochCapability, BackendProcessDescriptor, CatalogManifest,
};
use novarocks_query_application::api::BackendTopologyPort;
use novarocks_spi::connector::{CatalogHandle, CatalogVersion, ConnectorInstanceId};
use novarocks_types::{ClusterRole, NativeCompatibilityId};
use tokio::sync::Notify;

const LOCAL: NativeCompatibilityId = NativeCompatibilityId::new([6; 32]);

fn service(strict: bool) -> Arc<ClusterBackendService> {
    let config = ClusterBackendOpenConfig::new(
        ClusterRole::Fe,
        LOCAL,
        Duration::from_secs(1),
        1,
        Duration::from_secs(30),
    )
    .unwrap();
    let config = if strict {
        config.with_required_catalog_manifest(CatalogManagementMode::Static)
    } else {
        config
    };
    Arc::new(ClusterBackendService::new(
        &config,
        |_, _| unreachable!(),
        |_| {},
    ))
}

fn backend(
    port: i32,
    island: NativeCompatibilityId,
    commitment: Option<CatalogManifestCommitment>,
) -> BackendProcessDescriptor {
    let process = BackendProcessId::new_v7();
    let descriptor = BackendProcessDescriptor::try_new(
        process,
        RuntimeEndpoint::new("be.test", port).unwrap(),
        RuntimeEndpoint::new(format!("control-{process}.test"), 19061).unwrap(),
        "manifest-topology",
        "test",
        island,
        4096,
    )
    .unwrap();
    match commitment {
        Some(commitment) => descriptor.with_catalog_manifest(commitment).unwrap(),
        None => descriptor,
    }
}

fn observe(service: &ClusterBackendService, descriptor: &BackendProcessDescriptor) {
    service
        .record_announce(descriptor.clone(), BackendReportedState::Running)
        .unwrap();
    service.record_heartbeat_success(
        descriptor.process_id(),
        descriptor.clone(),
        BackendReportedState::Running,
        1,
        AdmissionEpochCapability::try_from_bytes([7; 16]).unwrap(),
        1,
    );
}

fn manifest(name: &str) -> Arc<CatalogManifest> {
    Arc::new(
        CatalogManifest::try_from_handles([CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical(name).unwrap(),
            CatalogVersion::from_bytes([3; 32]),
        )])
        .unwrap(),
    )
}

#[test]
fn legacy_absence_is_explicit_and_a_verified_foreign_island_is_excluded() {
    let strict = service(true);
    let same = backend(9100, LOCAL, None);
    assert!(
        strict
            .record_announce(same.clone(), BackendReportedState::Running)
            .is_err()
    );

    let foreign = backend(9101, NativeCompatibilityId::new([7; 32]), None);
    observe(&strict, &foreign);
    let state = strict.state.lock().unwrap();
    let facts = &state.processes[&foreign.process_id()];
    assert!(facts.exact_identity_verified);
    assert!(matches!(
        facts.compatibility,
        Compatibility::OtherIsland { .. }
    ));
    assert!(ManifestSource::from_facts(facts, Instant::now()).is_none());
    drop(state);
    let snapshot = strict.snapshot().unwrap();
    assert_eq!(
        snapshot.catalog_management_mode(),
        Some(CatalogManagementMode::Static)
    );
    assert!(snapshot.targets().is_empty());

    let legacy = service(false);
    observe(&legacy, &same);
    let snapshot = legacy.snapshot().unwrap();
    assert_eq!(snapshot.catalog_management_mode(), None);
    assert_eq!(snapshot.targets().len(), 1);
    assert!(snapshot.targets()[0].catalog_manifest().is_none());
}

struct ReportDrop(Arc<Notify>);

impl Drop for ReportDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

async fn wait_target(service: &ClusterBackendService, target: BackendProcessId) {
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

#[tokio::test]
async fn a_partial_slow_manifest_does_not_block_another_process_and_is_cancelled_on_replacement() {
    let service = service(true);
    let slow_manifest = manifest(&"x".repeat(200));
    let fast_manifest = manifest("fast");
    let slow_commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, slow_manifest.root());
    let fast_commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, fast_manifest.root());
    let slow = backend(9100, LOCAL, Some(slow_commitment));
    let fast = backend(9101, LOCAL, Some(fast_commitment));
    let replacement = backend(9100, LOCAL, Some(fast_commitment));

    let slow_id = slow.process_id();
    let blocked_on_second_page = Arc::new(Notify::new());
    let read_exited = Arc::new(Notify::new());
    let blocked = blocked_on_second_page.clone();
    let exited = read_exited.clone();
    let owner = Arc::clone(&service);
    let limits = CatalogManifestFetchLimits {
        concurrent_targets: NonZeroUsize::new(2).unwrap(),
        response_bytes: NonZeroUsize::new(96).unwrap(),
    };
    let task = tokio::spawn(
        owner.run_catalog_manifest_collector(limits, move |_, request, _| {
            let slow_manifest = slow_manifest.clone();
            let fast_manifest = fast_manifest.clone();
            let blocked = blocked.clone();
            let exited = exited.clone();
            async move {
                if request.process_id() == slow_id && request.to_proto().offset != 0 {
                    let _guard = ReportDrop(exited);
                    blocked.notify_one();
                    return std::future::pending().await;
                }
                let manifest = if request.process_id() == slow_id {
                    slow_manifest
                } else {
                    fast_manifest
                };
                request
                    .respond(request.process_id(), &manifest, 96)
                    .map_err(|err| err.to_string())
            }
        }),
    );
    *service.catalog_manifest_task.lock().unwrap() = Some(task);
    observe(&service, &slow);
    observe(&service, &fast);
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

    observe(&service, &replacement);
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
        .stop_heartbeat_manager_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    assert!(service.catalog_manifest_task.lock().unwrap().is_none());
}
