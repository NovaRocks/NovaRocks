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
use novarocks_cluster_types::InstallationNodeId;

const VERSION: &str = "novarocks-00000071";

fn descriptor_at(
    id: WorkerProcessId,
    data: u16,
    control: u16,
    version: &str,
    deployment: &str,
) -> WorkerProcessDescriptor {
    descriptor_with_node_id(
        id,
        data,
        control,
        version,
        deployment,
        Some(&format!("worker-{control}")),
    )
}

fn descriptor_with_node_id(
    id: WorkerProcessId,
    data: u16,
    control: u16,
    version: &str,
    deployment: &str,
    node_id: Option<&str>,
) -> WorkerProcessDescriptor {
    WorkerProcessDescriptor::try_new(
        id,
        RuntimeEndpoint::new("127.0.0.1", i32::from(data)).unwrap(),
        RuntimeEndpoint::new("127.0.0.1", i32::from(control)).unwrap(),
        deployment,
        "test-build",
        NodeVersion::try_new(version).unwrap(),
        node_id.map(|id| InstallationNodeId::try_new(id).unwrap()),
    )
    .unwrap()
}

fn descriptor(data: u16, control: u16) -> WorkerProcessDescriptor {
    descriptor_at(
        novarocks_cluster_types::testkit::worker_process_id(),
        data,
        control,
        VERSION,
        "topology-test",
    )
}

fn address(descriptor: &WorkerProcessDescriptor) -> RpcEndpoint {
    descriptor.control_endpoint().rpc_endpoint().clone()
}

fn register(service: &CoordinatorNodeManager, descriptor: &WorkerProcessDescriptor, now: Instant) {
    service
        .register(address(descriptor), descriptor.process_id(), Some(now))
        .unwrap();
}

fn complete(
    service: &CoordinatorNodeManager,
    registered: &WorkerProcessDescriptor,
    outcome: HeartbeatOutcome,
    now: Instant,
) {
    service.complete_probe(
        &service.test_probe(&address(registered), now),
        outcome,
        Some(now),
    );
}

fn only_process(service: &CoordinatorNodeManager) -> WorkerProcessId {
    let snapshot = service.snapshot().unwrap();
    let [target] = snapshot.targets() else {
        panic!("expected exactly one placement target");
    };
    target.descriptor().process_id()
}

#[test]
fn registration_alone_does_not_establish_a_process_or_wake_the_first_pull_twice() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    let q = descriptor(9020, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    let probe = service.test_probe(&address(&p), now);
    register(&service, &q, now + Duration::from_secs(2));
    let rows = service.backend_rows().unwrap();
    let [row] = rows.as_slice() else {
        panic!("only one registration");
    };
    assert_eq!(row.control_endpoint, "127.0.0.1:9011");
    assert_eq!(row.last_announcer_process_id, q.process_id().to_string());
    assert!(row.process_id.is_none() && row.last_heartbeat_ms.is_none());
    assert!(row.node_id.is_none());
    assert!(!row.eligible);
    service.with_state_at(Some(now + Duration::from_secs(2)), |state, _| {
        let observed = metrics_snapshot(state);
        assert_eq!(observed.entries, 1);
        assert_eq!(observed.eligible, 0);
    });
    service
        .visit_worker_nodes(|_| -> Result<(), ()> {
            panic!("unverified registration has no SQL node");
        })
        .unwrap()
        .unwrap();

    service.complete_probe(
        &probe,
        test_heartbeat(&p),
        Some(now + Duration::from_secs(2)),
    );
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.diagnostic_status.contains("AnnouncerMismatch"));
    assert_eq!(row.last_announcer_process_id, q.process_id().to_string());
    assert_eq!(row.endpoint.as_deref(), Some("127.0.0.1:9010"));
    assert_eq!(only_process(&service), p.process_id());
    service.with_state_at(Some(now + Duration::from_secs(2)), |state, _| {
        let observed = metrics_snapshot(state);
        assert_eq!(observed.entries, 1);
        assert_eq!(observed.eligible, 1);
    });
}

#[test]
fn registration_expires_at_thirty_seconds_despite_a_successful_pull() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    let now = Instant::now() + Duration::from_secs(1);
    register(&service, &p, now);
    let just_before = now + REGISTRATION_TTL - Duration::from_nanos(1);
    complete(&service, &p, test_heartbeat(&p), just_before);
    let binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Current
    );
    let old = service.test_probe(&address(&p), just_before);
    service.with_state_at(Some(now + REGISTRATION_TTL), |state, _| {
        assert!(state.registrations.is_empty());
        assert!(state.endpoint_owners.is_empty());
    });
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
    let r = descriptor(9010, 9011);
    register(&service, &r, now + REGISTRATION_TTL);
    service.complete_probe(&old, test_heartbeat(&p), Some(now + REGISTRATION_TTL));
    assert!(service.backend_rows().unwrap()[0].process_id.is_none());
    complete(&service, &r, test_heartbeat(&r), now + REGISTRATION_TTL);
    assert_eq!(only_process(&service), r.process_id());
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
}

#[test]
fn replacement_is_single_direction_and_survives_expiry_for_original_observers() {
    let service = CoordinatorNodeManager::new_transient_for_test(2);
    // Allocate IDs in reverse order so ordering cannot determine replacement.
    let r = descriptor(9030, 9011);
    let q = descriptor(9020, 9011);
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    complete(&service, &p, test_heartbeat(&p), now);
    let p_binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();

    let before_replacement = service.test_probe(&address(&p), now);
    complete(&service, &p, test_heartbeat(&q), now);
    let q_binding = service
        .bind_process_at_endpoint(q.process_id(), q.endpoint())
        .unwrap();
    let prior = service.backend_rows().unwrap().pop().unwrap();
    service.complete_probe(&before_replacement, test_heartbeat(&p), Some(now));
    assert_eq!(only_process(&service), q.process_id());
    assert!(
        service.backend_rows().unwrap()[0]
            .last_retired_responder_process_id
            .is_none()
    );

    complete(
        &service,
        &p,
        HeartbeatOutcome::Failed {
            err: "network".into(),
        },
        now,
    );
    let failed = service.backend_rows().unwrap().pop().unwrap();
    complete(&service, &p, test_heartbeat(&p), now);
    let after = service.backend_rows().unwrap().pop().unwrap();
    assert_eq!(
        after.last_retired_responder_process_id.as_deref(),
        Some(p.process_id().to_string().as_str())
    );
    assert!(after.diagnostic_status.contains("RetiredResponder"));
    assert!(after.eligible);
    assert_eq!(after.process_id, prior.process_id);
    assert_eq!(after.endpoint, prior.endpoint);
    assert_eq!(after.last_heartbeat_ms, failed.last_heartbeat_ms);
    assert_eq!(after.last_heartbeat_result, failed.last_heartbeat_result);
    assert_eq!(after.consecutive_heartbeat_failures, 1);
    assert_eq!(
        q_binding.observe().unwrap(),
        WorkerProcessObservation::Current
    );

    complete(&service, &r, test_heartbeat(&r), now);
    for retired in [&p, &q] {
        complete(&service, &r, test_heartbeat(retired), now);
        assert_eq!(only_process(&service), r.process_id());
    }
    service.with_state_at(Some(now + REGISTRATION_TTL), |state, _| {
        assert!(state.registrations.is_empty())
    });
    register(&service, &p, now + REGISTRATION_TTL);
    complete(&service, &p, test_heartbeat(&p), now + REGISTRATION_TTL);
    assert_eq!(only_process(&service), p.process_id());
    assert!(
        service.backend_rows().unwrap()[0]
            .last_retired_responder_process_id
            .is_none()
    );
    assert_eq!(
        p_binding.observe().unwrap(),
        WorkerProcessObservation::Replaced {
            current_process: q.process_id()
        }
    );
    assert_eq!(
        q_binding.observe().unwrap(),
        WorkerProcessObservation::Replaced {
            current_process: r.process_id()
        }
    );
}

#[test]
fn failures_update_the_first_observation_and_withdraw_only_new_placement_at_threshold() {
    let service = CoordinatorNodeManager::new_transient_for_test(2);
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    let fail = || {
        complete(
            &service,
            &p,
            HeartbeatOutcome::Failed {
                err: "probe timed out".into(),
            },
            now,
        )
    };
    fail();
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.process_id.is_none());
    assert!(row.last_heartbeat_ms.is_some());
    assert_eq!(row.last_heartbeat_result, Some("failed"));
    assert_eq!(row.consecutive_heartbeat_failures, 1);
    complete(&service, &p, test_heartbeat(&p), now);
    let binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();
    let mut changes = service.subscribe_changes();
    fail();
    assert_eq!(only_process(&service), p.process_id());
    assert!(!changes.has_changed().unwrap());
    fail();
    assert!(service.snapshot().unwrap().targets().is_empty());
    assert!(changes.has_changed().unwrap());
    let _ = changes.borrow_and_update();
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
    register(&service, &p, now);
    assert!(!changes.has_changed().unwrap());
    complete(&service, &p, test_heartbeat(&p), now);
    assert_eq!(only_process(&service), p.process_id());
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Current
    );
}

#[test]
fn invalid_endpoint_deployment_and_changed_descriptor_cannot_become_a_successor() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    let foreign_control = descriptor(9020, 9021);
    complete(&service, &p, test_heartbeat(&foreign_control), now);
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.process_id.is_none());
    assert!(row.status_detail.contains("127.0.0.1:9011"));
    assert!(row.status_detail.contains("127.0.0.1:9021"));

    complete(&service, &p, test_heartbeat(&p), now);
    let binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();
    let foreign_deployment = descriptor_at(
        novarocks_cluster_types::testkit::worker_process_id(),
        9020,
        9011,
        VERSION,
        "other",
    );
    complete(&service, &p, test_heartbeat(&foreign_deployment), now);
    assert!(service.snapshot().unwrap().targets().is_empty());
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
    let changed_p = descriptor_at(p.process_id(), 9020, 9011, VERSION, "topology-test");
    complete(&service, &p, test_heartbeat(&changed_p), now);
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.diagnostic_status.contains("InvalidDescriptor"));
    assert_eq!(row.endpoint.as_deref(), Some("127.0.0.1:9010"));
    complete(&service, &p, test_heartbeat(&p), now);
    assert_eq!(only_process(&service), p.process_id());
}

#[test]
fn a_data_endpoint_conflict_cannot_replace_the_existing_owner() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    let q = descriptor(9010, 9012);
    service.observe_backend_for_test(&p);
    service.observe_backend_for_test(&q);
    let binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();
    assert_eq!(only_process(&service), p.process_id());
    let row = &service.backend_rows().unwrap()[1];
    assert!(row.diagnostic_status.contains("DataEndpointConflict"));
    assert!(row.identity_verified && !row.endpoint_owned && !row.eligible);
    let now = Instant::now();
    complete(
        &service,
        &p,
        HeartbeatOutcome::Failed {
            err: "network".into(),
        },
        now,
    );
    assert!(service.snapshot().unwrap().targets().is_empty());
    complete(&service, &q, test_heartbeat(&q), now);
    assert_eq!(only_process(&service), q.process_id());
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
}

#[test]
fn draining_is_latched_and_repeated_heartbeat_does_not_revise_placement() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    service.observe_backend_for_test(&p);
    let snapshot = service.snapshot().unwrap();
    let now = Instant::now();
    let renewed = test_heartbeat(&p);
    complete(&service, &p, renewed, now);
    assert_eq!(service.snapshot().unwrap().revision(), snapshot.revision());
    assert!(service.validate_snapshot(&snapshot).is_ok());
    let mut drained = test_heartbeat(&p);
    if let HeartbeatOutcome::Ok { reported_state, .. } = &mut drained {
        *reported_state = WorkerReportedState::Draining;
    }
    complete(&service, &p, drained, now);
    complete(&service, &p, test_heartbeat(&p), now);
    assert!(service.snapshot().unwrap().targets().is_empty());
    assert_eq!(
        service.backend_rows().unwrap()[0].reported_state.as_deref(),
        Some("Draining")
    );
    service
        .visit_worker_nodes(|node| {
            assert_eq!(node.node_id, "worker-9011");
            assert_eq!(node.node_version, VERSION);
            assert!(node.http_uri.is_none());
            assert_eq!(node.state, WorkerNodeState::Draining);
            assert_eq!(node.state.sql_name(), "shutting_down");
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
}

#[test]
fn same_process_changing_installation_id_is_a_descriptor_conflict() {
    use novarocks_rpc_codec::membership::WorkerProcessDescriptor as WireDescriptor;

    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let original = descriptor(9010, 9011);
    let mut raw = WireDescriptor::from_contract(original.clone())
        .as_proto()
        .clone();
    raw.node_id = Some("changed-installation".into());
    let changed =
        WireDescriptor::decode_for_heartbeat(&raw, original.node_version(), false).unwrap();
    assert_eq!(original.process_id(), changed.process_id());

    let now = Instant::now();
    register(&service, &original, now);
    complete(&service, &original, test_heartbeat(&original), now);
    complete(&service, &original, test_heartbeat(&changed), now);

    let rows = service.backend_rows().unwrap();
    assert_eq!(rows[0].last_heartbeat_result, Some("descriptor_conflict"));
    assert!(!rows[0].eligible);
    service.with_state_at(Some(now), |state, _| {
        let current = state.registrations[&address(&original)]
            .process
            .as_ref()
            .unwrap();
        assert_eq!(current.descriptor.node_id(), original.node_id());
    });
}

#[test]
fn version_mismatch_is_visible_without_changing_the_placement_revision() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor_at(
        novarocks_cluster_types::testkit::worker_process_id(),
        9010,
        9011,
        "another-release",
        "topology-test",
    );
    let mut raw = novarocks_rpc_codec::membership::WorkerProcessDescriptor::from_contract(p)
        .as_proto()
        .clone();
    raw.node_id = None;
    let p = novarocks_rpc_codec::membership::WorkerProcessDescriptor::decode_for_heartbeat(
        &raw,
        &NodeVersion::try_new(VERSION).unwrap(),
        true,
    )
    .expect("recognize a foreign-version worker without a node ID");
    assert!(p.node_id().is_none());
    let revision = service.subscribe_changes();
    service.observe_backend_for_test(&p);
    assert!(!revision.has_changed().unwrap());
    let row = &service.backend_rows().unwrap()[0];
    assert!(row.identity_verified && !row.eligible);
    assert_eq!(row.version_status, "Mismatch");
    assert!(row.status_detail.contains(VERSION) && row.status_detail.contains("another-release"));
}

#[test]
fn placement_ordinals_follow_the_owned_data_endpoints() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let higher = descriptor(9012, 9020);
    let lower = descriptor(9010, 9021);
    service.observe_backend_for_test(&higher);
    service.observe_backend_for_test(&lower);
    let current = service.snapshot().unwrap();
    assert_eq!(current.targets()[0].process_id(), Ok(lower.process_id()));
    let replacement = descriptor(9010, 9021);
    service.observe_backend_for_test(&replacement);
    assert!(
        matches!(service.validate_snapshot(&current), Err(WorkerTopologyValidationError::GenerationChanged { worker_index: 0, captured_generation, current_generation, .. }) if captured_generation == lower.process_id() && current_generation == replacement.process_id())
    );
    assert_eq!(
        service.snapshot().unwrap().targets()[1].process_id(),
        Ok(higher.process_id())
    );
}

#[test]
fn installation_conflicts_track_current_processes_and_known_endpoints() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let coordinator = CoordinatorNodeIdentity::new(
        "coordinator".into(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
    );
    let p = descriptor_with_node_id(
        novarocks_cluster_types::testkit::worker_process_id(),
        9010,
        9011,
        VERSION,
        "topology-test",
        Some("shared-node"),
    );
    let alternate = descriptor_with_node_id(
        p.process_id(),
        9012,
        9013,
        VERSION,
        "topology-test",
        Some("shared-node"),
    );
    let q = descriptor_with_node_id(
        novarocks_cluster_types::testkit::worker_process_id(),
        9020,
        9021,
        VERSION,
        "topology-test",
        Some("shared-node"),
    );
    let replacement = descriptor(9030, 9021);
    let unknown = descriptor_with_node_id(
        novarocks_cluster_types::testkit::worker_process_id(),
        9040,
        9041,
        "foreign",
        "topology-test",
        None,
    );
    let now = Instant::now();
    let empty = service.workers_snapshot(&coordinator).unwrap();
    assert!(empty.workers.is_empty() && empty.conflicts.is_empty());

    for descriptor in [&p, &alternate, &q, &unknown] {
        register(&service, descriptor, now);
    }
    for descriptor in [&p, &alternate, &unknown] {
        complete(&service, descriptor, test_heartbeat(descriptor), now);
    }
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    assert!(snapshot.conflicts.is_empty());
    assert!(snapshot.workers[2].node_id.is_none());
    assert!(snapshot.workers[2].process_id.is_none());
    assert!(snapshot.workers[3].node_id.is_none());
    assert_eq!(
        snapshot.workers[3].process_id,
        Some(unknown.process_id().to_string())
    );
    assert!(!snapshot.workers[3].eligible);

    complete(&service, &q, test_heartbeat(&q), now);
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    assert!(snapshot.workers[2].eligible);
    assert_eq!(snapshot.workers[2].node_id.as_deref(), Some("shared-node"));
    let mut participants = [
        serde_json::json!({
            "role": "worker", "process_id": p.process_id().to_string(),
            "endpoints": {
                "control_rpc": ["127.0.0.1:9011", "127.0.0.1:9013"],
                "data_rpc": ["127.0.0.1:9010", "127.0.0.1:9012"]
            }
        }),
        serde_json::json!({
            "role": "worker", "process_id": q.process_id().to_string(),
            "endpoints": { "control_rpc": ["127.0.0.1:9021"], "data_rpc": ["127.0.0.1:9020"] }
        }),
    ];
    participants.sort_by(|a, b| a["process_id"].as_str().cmp(&b["process_id"].as_str()));
    let conflict = serde_json::json!([{ "node_id": "shared-node", "participants": participants }]);
    assert_eq!(serde_json::to_value(snapshot.conflicts).unwrap(), conflict);

    complete(
        &service,
        &q,
        HeartbeatOutcome::Failed {
            err: "network".into(),
        },
        now,
    );
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    assert!(!snapshot.workers[2].eligible && !snapshot.workers[2].identity_verified);
    assert_eq!(
        snapshot.workers[2].process_id,
        Some(q.process_id().to_string())
    );
    assert_eq!(serde_json::to_value(snapshot.conflicts).unwrap(), conflict);

    complete(&service, &q, test_heartbeat(&replacement), now);
    complete(&service, &q, test_heartbeat(&q), now);
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    assert!(snapshot.conflicts.is_empty());
    assert_eq!(snapshot.workers[2].node_id.as_deref(), Some("worker-9021"));
    assert_eq!(
        snapshot.workers[2].process_id,
        Some(replacement.process_id().to_string())
    );
    assert_eq!(
        snapshot.workers[2].last_retired_responder_process_id,
        Some(q.process_id().to_string())
    );
}

#[test]
fn coordinator_conflict_uses_only_published_http_and_expires_with_registration() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let coordinator = CoordinatorNodeIdentity::new(
        "worker-9011".into(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
    );
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    complete(&service, &p, test_heartbeat(&p), now);
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    let conflict = &serde_json::to_value(snapshot.conflicts).unwrap()[0];
    assert_eq!(conflict["node_id"], "worker-9011");
    let participants = conflict["participants"].as_array().unwrap();
    assert_eq!(participants.len(), 2);
    assert_eq!(participants[0]["role"], "coordinator");
    assert_eq!(
        participants[0]["process_id"],
        coordinator.process_id().to_string()
    );
    assert_eq!(participants[0]["endpoints"], serde_json::json!({}));
    assert_eq!(participants[1]["role"], "worker");
    assert_eq!(participants[1]["process_id"], p.process_id().to_string());

    coordinator
        .publish_http("http://coordinator.test:8080".into())
        .unwrap();
    let snapshot = service.workers_snapshot(&coordinator).unwrap();
    let conflict = &serde_json::to_value(snapshot.conflicts).unwrap()[0];
    assert_eq!(
        conflict["participants"][0]["endpoints"],
        serde_json::json!({
            "http_uri": ["http://coordinator.test:8080"],
        })
    );

    service.with_state_at(Some(now + REGISTRATION_TTL), |_, _| ());
    let expired = service.workers_snapshot(&coordinator).unwrap();
    assert!(expired.workers.is_empty() && expired.conflicts.is_empty());
}

#[test]
fn management_snapshot_switches_from_starting_to_live_topology() {
    let service = Arc::new(CoordinatorNodeManager::new_transient_for_test(1));
    let reader = LateBoundWorkerClusterSnapshotReader::new(NodeVersion::try_new(VERSION).unwrap());
    assert_eq!(
        reader.backend_cluster_snapshot().eligible_backend_count(),
        0
    );
    let coordinator = CoordinatorNodeIdentity::new(
        "coordinator".into(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
    );
    assert!(reader.workers_snapshot(&coordinator).is_err());
    let p = descriptor(9010, 9011);
    service.observe_backend_for_test(&p);
    reader.install(service).unwrap();
    assert_eq!(
        reader.backend_cluster_snapshot().eligible_backend_count(),
        1
    );
    let snapshot = reader.workers_snapshot(&coordinator).unwrap();
    assert!(snapshot.workers[0].eligible);
    assert!(snapshot.conflicts.is_empty());
}

#[tokio::test]
async fn a_pending_address_does_not_serialize_periodic_and_first_pulls() {
    let p = descriptor(9010, 9011);
    let q = descriptor(9012, 9013);
    let r = descriptor(9014, 9015);
    let p_addr = address(&p);
    let responders = BTreeMap::from([(address(&q), q.clone()), (address(&r), r.clone())]);
    let (witness, mut probes) = tokio::sync::mpsc::unbounded_channel();
    let service = CoordinatorNodeManager::new(
        &ClusterWorkerOpenConfig::new(
            ClusterRole::Coordinator,
            NodeVersion::try_new(VERSION).unwrap(),
            Duration::from_millis(20),
            1,
        )
        .unwrap(),
        "topology-test".into(),
        move |endpoint, _| {
            witness.send(endpoint.clone()).unwrap();
            if endpoint == p_addr {
                return Box::pin(std::future::pending());
            }
            let outcome = test_heartbeat(&responders[&endpoint]);
            Box::pin(async move { outcome.into() })
        },
    );
    let service = Arc::new(service);
    service.start(
        &CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
        catalog_manifest::CatalogManifestFetchLimits::test(),
        |_, _, _| std::future::pending(),
    );
    for descriptor in [&p, &q] {
        service
            .register_backend(address(descriptor), descriptor.process_id())
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut seen_q = 0;
        while seen_q < 2 {
            if probes.recv().await.unwrap() == address(&q) {
                seen_q += 1;
            }
        }
        service
            .register_backend(address(&r), r.process_id())
            .await
            .unwrap();
        while probes.recv().await.unwrap() != address(&r) {}
    })
    .await
    .unwrap();
    service
        .shutdown_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn shared_deadline_retains_the_original_membership_root_for_retry() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let (release, held) = tokio::sync::oneshot::channel();
    *service.root.lock().await = Some(tokio::spawn(async {
        held.await.unwrap();
    }));
    let error = service.shutdown_until(Instant::now()).await.unwrap_err();
    assert!(error.contains("shared shutdown deadline"));
    assert!(service.root.lock().await.is_some());
    let original = *service.stop.borrow();
    release.send(()).unwrap();
    tokio::task::yield_now().await;
    service
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert!(service.root.lock().await.is_none());
    assert_eq!(*service.stop.borrow(), original);
}

#[test]
fn memory_membership_survives_drain_but_not_a_coalesced_exit_and_reentry() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let mut changes = service.subscribe_memory_changes();
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    assert!(service.memory_members().is_empty());
    complete(&service, &p, test_heartbeat(&p), now);
    let active = service.memory_members();
    let member = &active[&p.process_id()];
    assert_eq!(&member.endpoint, p.control_endpoint());
    assert_eq!(member.state, WorkerNodeState::Active);
    changes.borrow_and_update();
    register(&service, &p, now);
    complete(&service, &p, test_heartbeat(&p), now);
    assert!(!changes.has_changed().unwrap());

    let drain = || {
        let mut reply = test_heartbeat(&p);
        if let HeartbeatOutcome::Ok { reported_state, .. } = &mut reply {
            *reported_state = WorkerReportedState::Draining;
        }
        complete(&service, &p, reply, now);
    };
    drain();
    assert!(service.memory_members_current(&active));
    let draining = service.memory_members();
    assert_eq!(draining[&p.process_id()].state, WorkerNodeState::Draining);
    assert_eq!(draining[&p.process_id()].membership, member.membership);
    assert!(service.snapshot().unwrap().targets().is_empty());
    changes.borrow_and_update();
    drain();
    assert!(!changes.has_changed().unwrap());
    complete(
        &service,
        &p,
        HeartbeatOutcome::Failed { err: "lost".into() },
        now,
    );
    assert!(service.memory_members().is_empty());
    assert!(!service.memory_members_current(&draining));
    drain();
    assert!(changes.has_changed().unwrap());
    let again = service.memory_members();
    assert_eq!(again[&p.process_id()].state, WorkerNodeState::Draining);
    assert_ne!(again[&p.process_id()].membership, member.membership);
    assert!(!service.memory_members_current(&draining));
    changes.borrow_and_update();

    let expired = now + REGISTRATION_TTL;
    register(&service, &p, expired);
    complete(&service, &p, test_heartbeat(&p), expired);
    assert!(changes.has_changed().unwrap());
    assert!(!service.memory_members_current(&again));
    let reregistered = service.memory_members();
    assert_ne!(reregistered[&p.process_id()].membership, member.membership);
    let replacement = descriptor(9020, 9011);
    complete(&service, &p, test_heartbeat(&replacement), expired);
    assert!(!service.memory_members_current(&reregistered));
    assert!(
        service
            .memory_members()
            .contains_key(&replacement.process_id())
    );
}

#[test]
fn a_verified_but_incompatible_draining_process_cannot_supply_memory_readings() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor_at(
        novarocks_cluster_types::testkit::worker_process_id(),
        9010,
        9011,
        "other-build",
        "topology-test",
    );
    let now = Instant::now();
    register(&service, &p, now);
    let mut reply = test_heartbeat(&p);
    if let HeartbeatOutcome::Ok { reported_state, .. } = &mut reply {
        *reported_state = WorkerReportedState::Draining;
    }
    complete(&service, &p, reply, now);
    assert!(service.memory_members().is_empty());
}

#[test]
fn local_driver_failure_only_releases_the_pending_probe() {
    let service = CoordinatorNodeManager::new_transient_for_test(2);
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    complete(&service, &p, test_heartbeat(&p), now);
    complete(
        &service,
        &p,
        HeartbeatOutcome::Failed {
            err: "network".into(),
        },
        now,
    );
    let before = service.backend_rows().unwrap().pop().unwrap();
    let probe = service.test_probe(&address(&p), now);
    service.complete_probe(
        &probe,
        HeartbeatReply {
            outcome: Err(crate::rpc::transport::LocalProbeFailure(
                "driver panic".into(),
            )),
            channel: None,
        },
        Some(now),
    );
    service.with_state_at(Some(now), |state, _| {
        let row = &state.registrations[&address(&p)];
        assert_eq!(row.completed, Some((probe.instance, probe.sequence)));
        assert_eq!(row.last_error.as_deref(), Some("network"));
    });
    let after = service.backend_rows().unwrap().pop().unwrap();
    assert_eq!(after.consecutive_heartbeat_failures, 1);
    assert_eq!(after.last_heartbeat_ms, before.last_heartbeat_ms);
    assert_eq!(after.last_heartbeat_result, before.last_heartbeat_result);
    assert_eq!(only_process(&service), p.process_id());
    complete(&service, &p, test_heartbeat(&p), now);
    assert_eq!(
        service.backend_rows().unwrap()[0].consecutive_heartbeat_failures,
        0
    );
}

#[test]
fn stale_snapshots_filter_expiry_without_changing_the_table_or_the_binding() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let p = descriptor(9010, 9011);
    let now = Instant::now();
    register(&service, &p, now);
    complete(&service, &p, test_heartbeat(&p), now);
    let original = service.published.borrow().clone();
    let binding = service
        .bind_process_at_endpoint(p.process_id(), p.endpoint())
        .unwrap();
    let changes = service.subscribe_changes();
    for _ in 0..2 {
        service.read_at(now + REGISTRATION_TTL, |state, _| {
            assert!(state.registrations.is_empty() && state.endpoint_owners.is_empty());
            assert!(live_targets(state).is_empty());
        });
        assert!(Arc::ptr_eq(&original, &service.published.borrow()));
        assert_eq!(
            binding.observe().unwrap(),
            WorkerProcessObservation::Current
        );
        assert!(!changes.has_changed().unwrap());
    }
    service.with_state_at(Some(now + REGISTRATION_TTL), |_, _| ());
    assert!(changes.has_changed().unwrap());
    assert_eq!(
        binding.observe().unwrap(),
        WorkerProcessObservation::Unobservable
    );
}

#[tokio::test(start_paused = true)]
async fn heartbeat_restarts_from_the_latest_targets_and_does_not_replay_ticks() {
    let p = descriptor(9010, 9011);
    let q = descriptor(9020, 9021);
    let responders = BTreeMap::from([(address(&p), p.clone()), (address(&q), q.clone())]);
    let (tx, mut observed) = mpsc::unbounded_channel();
    let first = std::sync::atomic::AtomicBool::new(true);
    let service = Arc::new(CoordinatorNodeManager::new(
        &ClusterWorkerOpenConfig::new(
            ClusterRole::Coordinator,
            NodeVersion::try_new(VERSION).unwrap(),
            Duration::from_secs(1),
            1,
        )
        .unwrap(),
        "topology-test".into(),
        move |endpoint, _| {
            tx.send((endpoint.clone(), Clock::now())).unwrap();
            assert!(
                !first.swap(false, std::sync::atomic::Ordering::SeqCst),
                "first read loop fails"
            );
            let outcome = test_heartbeat(&responders[&endpoint]);
            Box::pin(async move { outcome.into() })
        },
    ));
    service.start(
        &CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
        catalog_manifest::CatalogManifestFetchLimits::test(),
        |_, _, _| std::future::pending(),
    );
    service
        .register_backend(address(&p), p.process_id())
        .await
        .unwrap();
    let (endpoint, at) = observed.recv().await.unwrap();
    assert_eq!(endpoint, address(&p));
    service
        .register_backend(address(&q), q.process_id())
        .await
        .unwrap();
    assert!(observed.is_empty());
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut seen = BTreeSet::new();
    for _ in 0..2 {
        let (endpoint, when) = observed.recv().await.unwrap();
        assert!(when >= at + Duration::from_secs(1));
        seen.insert(endpoint);
    }
    assert_eq!(seen, BTreeSet::from([address(&p), address(&q)]));
    tokio::task::yield_now().await;
    assert!(observed.is_empty());
    assert_eq!(service.snapshot().unwrap().targets().len(), 2);
    service
        .shutdown_until((Clock::now() + Duration::from_secs(1)).into_std())
        .await
        .unwrap();
    assert!(
        service
            .register_backend(address(&p), p.process_id())
            .await
            .is_err()
    );
}
