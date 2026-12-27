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

use novarocks_dev_controls::session::{
    DECLARATION_VERSION, DomainGrant, MAX_DECLARATION_BYTES, SessionDeclaration, SessionRole,
};
#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::testkit::PrivateRoot;
use std::io;
use std::path::{Path, PathBuf};

fn declaration(grants: usize) -> SessionDeclaration {
    SessionDeclaration {
        schema_version: DECLARATION_VERSION,
        session_id: "capacity-session".into(),
        launch_id: "capacity-launch".into(),
        role: SessionRole::Coordinator,
        lifetime_millis: 1000,
        liveness_socket: PathBuf::from("/tmp/capacity.sock"),
        handshake_secret: "abcdefghijklmnopqrstuvwxyz0123456789".into(),
        domain_grants: (0..grants)
            .map(|index| DomainGrant {
                domain: "test-domain".into(),
                grant_id: format!("exact-{index}"),
                parameters: serde_json::json!({"request":"exact"}),
            })
            .collect(),
    }
}

#[test]
fn declaration_accepts_more_than_128_grants_within_the_byte_bound() {
    let accepted = declaration(163);
    accepted.validate_envelope().unwrap();
    let encoded = serde_json::to_vec(&accepted).unwrap();
    assert!(encoded.len() <= MAX_DECLARATION_BYTES);
    let decoded: SessionDeclaration = serde_json::from_slice(&encoded).unwrap();
    decoded.validate_envelope().unwrap();
    assert_eq!(decoded.domain_grants.len(), 163);

    let error = declaration(0).validate_envelope().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "test-session requires a nonempty grant set"
    );
}

#[test]
fn declaration_capacity_does_not_relax_the_total_byte_bound() {
    let mut oversized = declaration(1);
    oversized.domain_grants[0].parameters["request"] = "".into();
    let overhead = serde_json::to_vec(&oversized).unwrap().len();
    oversized.domain_grants[0].parameters["request"] =
        "x".repeat(MAX_DECLARATION_BYTES + 1 - overhead).into();
    oversized.validate_envelope().unwrap();
    assert_eq!(
        serde_json::to_vec(&oversized).unwrap().len(),
        MAX_DECLARATION_BYTES + 1
    );
    // Serialization must reject before opening this path. No role or test
    // transport is created by this envelope boundary check.
    let error = oversized.write_private(Path::new("/")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "test-session declaration exceeds its byte bound"
    );
}

#[test]
fn a_statement_holds_at_most_one_scan_queue_on_each_worker() {
    let holds = |workers: &[u64], extra: Option<&str>| {
        let mut declaration = declaration(workers.len());
        for (grant, worker) in declaration.domain_grants.iter_mut().zip(workers) {
            grant.domain = "native".into();
            grant.parameters = serde_json::json!({
                "action": "bind-split-consumption-hold",
                "backend_index": worker,
                "statement_run_token": "pressure",
            });
        }
        if let Some(action) = extra {
            declaration.domain_grants.push(DomainGrant {
                domain: "native".into(),
                grant_id: "extra".into(),
                parameters: serde_json::json!({
                    "action": action,
                    "backend_index": 2,
                    "statement_run_token": "pressure",
                }),
            });
        }
        declaration.validate_envelope().map_err(|e| e.to_string())
    };
    assert_eq!(holds(&[0, 1, 2], None), Ok(()));
    assert_eq!(
        holds(&[0, 1, 1], None).unwrap_err(),
        "a statement may hold only one scan queue on each worker"
    );
    let drop_on_worker_2 = Some("bind-task-update-terminal-ack-drop");
    assert_eq!(holds(&[0], drop_on_worker_2), Ok(()));
    assert_eq!(
        holds(&[2], drop_on_worker_2).unwrap_err(),
        "scan hold and terminal ACK drop require separate workers or statements"
    );
}

#[cfg(novarocks_dev_controls)]
#[test]
fn declaration_is_bounded_private_and_debug_redacted() {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let root = PrivateRoot::create();
    let declaration = root.declaration(1000);
    let path = root.path().join("declaration.json");
    declaration.write_private(&path).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(declaration.write_private(&path).is_err());
    assert_eq!(
        SessionDeclaration::read_bounded(&path).unwrap().session_id,
        declaration.session_id
    );
    let debug = format!("{declaration:?} {:?}", declaration.domain_grants[0]);
    assert!(!debug.contains(&declaration.handshake_secret));
    assert!(!debug.contains("exact"));
    let mut duplicate = declaration.clone();
    duplicate
        .domain_grants
        .push(duplicate.domain_grants[0].clone());
    assert!(duplicate.validate_envelope().is_err());
    let mut at_limit = declaration.clone();
    at_limit.domain_grants[0].parameters["request"] = "".into();
    let overhead = serde_json::to_vec(&at_limit).unwrap().len();
    at_limit.domain_grants[0].parameters["request"] =
        "x".repeat(MAX_DECLARATION_BYTES - overhead).into();
    let large = root.path().join("large.json");
    at_limit.write_private(&large).unwrap();
    assert_eq!(
        std::fs::metadata(&large).unwrap().len(),
        MAX_DECLARATION_BYTES as u64
    );
    SessionDeclaration::read_bounded(&large).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&large)
        .unwrap();
    file.write_all(b" ").unwrap();
    assert!(
        SessionDeclaration::read_bounded(&large)
            .unwrap_err()
            .to_string()
            .contains("bounded regular")
    );
    let link = root.path().join("link.json");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert!(SessionDeclaration::read_bounded(&link).is_err());
}

#[cfg(all(novarocks_dev_controls, feature = "typed"))]
mod handshake {
    use super::*;
    use novarocks_dev_controls::liveness::{PreparedRoleSession, RunnerSession};
    use novarocks_dev_controls::scope::ProcessBinding;
    use std::time::{Duration, Instant};

    #[test]
    fn one_launch_binds_existing_identity_and_end_joins_both_helpers() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(2000);
        let path = root.path().join("declaration.json");
        declaration.write_private(&path).unwrap();
        assert!(PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator).is_err());
        let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker).unwrap();
        assert!(PreparedRoleSession::read_and_claim(&path, SessionRole::Worker).is_err());
        let mut runner = RunnerSession::start(declaration).unwrap();
        let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
        let mut role = prepared.bind(process).unwrap();
        assert_eq!(role.scope().process(), process);
        assert!(prepared.clone().bind(process).is_err());
        let until = Instant::now() + Duration::from_secs(1);
        while runner.bound_process().unwrap().is_none() {
            assert!(Instant::now() < until);
            std::thread::yield_now();
        }
        assert_eq!(
            runner.bound_process().unwrap().unwrap(),
            process.process_id()
        );
        let receipt = novarocks_dev_controls::target_binding::RoleProcessReceipt::read_private(
            &runner.process_receipt_path(),
        )
        .unwrap();
        assert_eq!(
            receipt.worker_process().unwrap().to_string(),
            process.process_id()
        );
        assert_eq!(receipt.session_id, "test-session");
        assert_eq!(receipt.launch_id, "launch-one");
        let scope = role.scope().clone();
        runner.end_and_join().unwrap();
        scope.wait_closed();
        assert!(!scope.is_active());
        role.close_and_join().unwrap();
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
        assert!(!root.path().join("live.sock").exists());
    }

    #[test]
    fn total_lifetime_closes_without_a_new_action_or_explicit_end() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(200);
        let path = root.path().join("declaration.json");
        declaration.write_private(&path).unwrap();
        let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker).unwrap();
        let mut runner = RunnerSession::start(declaration).unwrap();
        let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
        let mut role = prepared.bind(process).unwrap();
        let scope = role.scope().clone();
        scope.wait_closed();
        assert!(!scope.is_active());
        assert!(
            scope.grants_for("test-domain")[0]
                .claim_once(process)
                .is_err()
        );
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
    }

    #[test]
    fn original_deadline_charges_late_start_and_both_helpers_actually_join() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(5000);
        let path = root.path().join("declaration.json");
        declaration.write_private(&path).unwrap();
        let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker).unwrap();
        let original_deadline = Instant::now() + Duration::from_millis(1500);
        std::thread::sleep(Duration::from_millis(50));
        let mut runner = RunnerSession::start_until(declaration, original_deadline).unwrap();
        assert_eq!(runner.deadline(), original_deadline);
        let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
        let mut role = prepared.bind(process).unwrap();
        let scope = role.scope().clone();
        assert!(scope.deadline() <= original_deadline);
        scope.wait_closed();
        assert!(!scope.is_active());
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
        role.close_and_join().unwrap();
        runner.end_and_join().unwrap();
        assert!(!root.path().join("live.sock").exists());
    }

    #[test]
    fn expired_original_deadline_never_binds_a_socket_or_starts_a_helper() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(2000);
        let socket = declaration.liveness_socket.clone();
        let result = RunnerSession::start_until(declaration, Instant::now());
        let Err(error) = result else {
            panic!("an expired original deadline must refuse startup");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(!socket.exists());
    }

    #[test]
    fn a_later_original_deadline_does_not_extend_declared_lifetime() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(200);
        let before = Instant::now();
        let mut runner =
            RunnerSession::start_until(declaration, before + Duration::from_secs(2)).unwrap();
        let after = Instant::now();
        assert!(runner.deadline() >= before + Duration::from_millis(200));
        assert!(runner.deadline() <= after + Duration::from_millis(200));
        runner.end_and_join().unwrap();
        assert!(!root.path().join("live.sock").exists());
    }

    #[test]
    fn socket_cleanup_refuses_a_replacement_and_start_never_overwrites() {
        let root = PrivateRoot::create();
        let declaration = root.declaration(1000);
        let mut runner = RunnerSession::start(declaration.clone()).unwrap();
        assert!(RunnerSession::start(declaration.clone()).is_err());
        std::fs::remove_file(&declaration.liveness_socket).unwrap();
        std::fs::write(&declaration.liveness_socket, "replacement").unwrap();
        assert!(runner.end_and_join().is_err());
        assert_eq!(
            std::fs::read_to_string(&declaration.liveness_socket).unwrap(),
            "replacement"
        );
    }
}
