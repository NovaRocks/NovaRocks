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
use novarocks_cluster_types::{InstallationNodeId, WorkerProcessId};
use novarocks_coordination::HeartbeatOutcome;
use novarocks_execution_types::{RuntimeEndpoint, WorkerProcessDescriptor, WorkerReportedState};
use std::time::{Duration, Instant};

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

fn register(service: &CoordinatorNodeManager, descriptor: &WorkerProcessDescriptor, now: Instant) {
    service.register_at_for_test(descriptor, now);
}

fn complete(
    service: &CoordinatorNodeManager,
    registered: &WorkerProcessDescriptor,
    outcome: HeartbeatOutcome,
    now: Instant,
) {
    service.heartbeat_at_for_test(registered, outcome, now);
}

fn test_heartbeat(descriptor: &WorkerProcessDescriptor) -> HeartbeatOutcome {
    HeartbeatOutcome::Ok {
        descriptor: descriptor.clone(),
        reported_state: WorkerReportedState::Running,
        num_cores: 1,
        now_ms: 1,
    }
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

    service.expire_for_test(now + Duration::from_secs(30));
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
    assert!(reader.worker_nodes().is_err());
    let p = descriptor(9010, 9011);
    service.observe_backend_for_test(&p);
    reader.install(service).unwrap();
    assert_eq!(
        reader.backend_cluster_snapshot().eligible_backend_count(),
        1
    );
    assert_eq!(reader.worker_nodes().unwrap().active_workers, 1);
    let snapshot = reader.workers_snapshot(&coordinator).unwrap();
    assert!(snapshot.workers[0].eligible);
    assert!(snapshot.conflicts.is_empty());
}

fn reporting(
    descriptor: &WorkerProcessDescriptor,
    reported_state: WorkerReportedState,
    num_cores: u32,
) -> HeartbeatOutcome {
    HeartbeatOutcome::Ok {
        descriptor: descriptor.clone(),
        reported_state,
        num_cores,
        now_ms: 1,
    }
}

fn totals(service: &CoordinatorNodeManager) -> (usize, u64) {
    let nodes = service.worker_nodes().unwrap();
    (nodes.active_workers, nodes.reported_cores)
}

#[test]
fn worker_nodes_follow_drain_departure_and_same_name_replacement() {
    use WorkerReportedState::{Draining, Running};
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let now = Instant::now();
    assert_eq!(service.worker_nodes().unwrap(), WorkerNodes::default());

    let [p, q, r] = [(9010, 9011), (9020, 9021), (9030, 9031)].map(|(d, c)| descriptor(d, c));
    for worker in [&p, &q, &r] {
        register(&service, worker, now);
    }
    assert_eq!(totals(&service), (0, 0), "no heartbeat, no report");
    assert!(service.worker_nodes().unwrap().listed.is_empty());
    for worker in [&p, &q, &r] {
        complete(&service, worker, reporting(worker, Running, 8), now);
    }
    assert_eq!(totals(&service), (3, 24));
    // Another heartbeat of the same process replaces its report.
    complete(&service, &r, reporting(&r, Running, 8), now);
    assert_eq!(totals(&service), (3, 24));

    complete(&service, &r, reporting(&r, Draining, 8), now);
    assert_eq!(totals(&service), (2, 24), "a draining report still counts");
    let listed = service.worker_nodes().unwrap().listed;
    assert_eq!(listed.len(), 2);
    assert!(
        listed
            .iter()
            .all(|node| node.active && node.node_id != "worker-9031")
    );

    // The successor under the same name brings its own report.
    let successor = descriptor(9032, 9031);
    complete(&service, &r, reporting(&successor, Running, 4), now);
    assert_eq!(totals(&service), (3, 20));
    complete(&service, &r, reporting(&r, Running, 8), now);
    assert_eq!(totals(&service), (3, 20), "the replaced process is gone");

    let failed = HeartbeatOutcome::Failed {
        err: "network".into(),
    };
    complete(&service, &successor, failed, now);
    let nodes = service.worker_nodes().unwrap();
    assert_eq!((nodes.active_workers, nodes.reported_cores), (2, 16));
    let inactive = nodes.listed.iter().filter(|node| !node.active);
    assert_eq!(
        inactive.collect::<Vec<_>>(),
        [&WorkerNode {
            process_id: successor.process_id(),
            node_id: "worker-9031".into(),
            host: "127.0.0.1".into(),
            node_version: VERSION.into(),
            active: false,
        }]
    );

    service.expire_for_test(now + Duration::from_secs(30));
    assert_eq!(service.worker_nodes().unwrap(), WorkerNodes::default());
}

#[test]
fn worker_nodes_keep_name_conflicts_apart_and_count_a_process_once() {
    let service = CoordinatorNodeManager::new_transient_for_test(1);
    let now = Instant::now();
    let shared = |id, host: &str, port: u16| {
        WorkerProcessDescriptor::try_new(
            id,
            RuntimeEndpoint::new(host, i32::from(port)).unwrap(),
            RuntimeEndpoint::new(host, i32::from(port) + 1).unwrap(),
            "topology-test",
            "test-build",
            NodeVersion::try_new(VERSION).unwrap(),
            Some(InstallationNodeId::try_new("shared-node").unwrap()),
        )
        .unwrap()
    };
    let id = novarocks_cluster_types::testkit::worker_process_id;
    let first = shared(id(), "worker-a.internal", 9010);
    let alternate = shared(first.process_id(), "worker-a.internal", 9012);
    let second = shared(id(), "::1", 9010);
    let foreign = descriptor_at(id(), 9040, 9041, "foreign", "topology-test");
    for worker in [&first, &alternate, &second, &foreign] {
        register(&service, worker, now);
        complete(
            &service,
            worker,
            reporting(worker, WorkerReportedState::Running, 8),
            now,
        );
    }
    let nodes = service.worker_nodes().unwrap();
    assert_eq!((nodes.active_workers, nodes.reported_cores), (2, 16));
    let mut hosts = nodes
        .listed
        .iter()
        .map(|node| (node.node_id.as_str(), node.host.as_str()))
        .collect::<Vec<_>>();
    hosts.sort_unstable();
    assert_eq!(
        hosts,
        [("shared-node", "::1"), ("shared-node", "worker-a.internal")]
    );

    // Losing one address of a process leaves it active at the other.
    let failed = HeartbeatOutcome::Failed {
        err: "network".into(),
    };
    complete(&service, &first, failed, now);
    assert_eq!(totals(&service), (2, 16));
}
