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

use novarocks_dev_controls::*;
use std::path::{Path, PathBuf};

#[test]
fn create_before_worker_socket_has_a_distinct_validated_token_scope() {
    assert_eq!(
        create_before_worker_rendezvous_socket_path("abc-123").unwrap(),
        PathBuf::from("/tmp/nr-cbw-abc-123.sock"),
    );
    for invalid in ["", "../escape", "space token"] {
        assert!(create_before_worker_rendezvous_socket_path(invalid).is_err());
    }
    assert!(
        QueryLifecycleFaultKind::parse("create-task-before-worker-hold")
            .is_some_and(|kind| RUNNER_RFO_KINDS.contains(&kind))
    );
}

#[test]
fn rpc_ingress_hold_socket_accepts_only_short_safe_tokens() {
    assert_eq!(
        rpc_ingress_hold_socket_path("abc-123").unwrap(),
        PathBuf::from("/tmp/nr-ni-abc-123.sock")
    );
    for token in ["", "../elsewhere", "with space", "other.sock", "ü"] {
        assert!(rpc_ingress_hold_socket_path(token).is_err());
    }
    assert!(rpc_ingress_hold_socket_path(&"a".repeat(100)).is_err());
}

#[test]
fn registry_hold_socket_accepts_only_short_safe_tokens() {
    assert_eq!(
        registry_hold_socket_path("abc-123").unwrap(),
        PathBuf::from("/tmp/nr-nir-abc-123.sock")
    );
    for token in ["", "../elsewhere", "with space", "other.sock", "ü"] {
        assert!(registry_hold_socket_path(token).is_err());
    }
    assert!(registry_hold_socket_path(&"a".repeat(100)).is_err());
}

#[test]
fn every_lifecycle_kind_round_trips_its_stable_file_stem() {
    let mut stems = std::collections::BTreeSet::new();
    for kind in QueryLifecycleFaultKind::ALL {
        assert!(stems.insert(kind.file_stem()), "duplicate fault file stem");
        assert_eq!(QueryLifecycleFaultKind::parse(kind.file_stem()), Some(kind));
    }
}

#[test]
fn runner_parser_rejects_non_rfo_kinds() {
    assert_eq!(
        parse_runner_rfo_kind("create-task-before-worker-hold"),
        Some(QueryLifecycleFaultKind::CreateTaskBeforeWorkerHold)
    );
    assert_eq!(
        parse_runner_rfo_kind("runtime-filter-contribution-ack-drop"),
        Some(QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("runtime-filter-contribution-ack-drop-rendezvous"),
        Some(QueryLifecycleFaultKind::RuntimeFilterContributionAckDropRendezvous)
    );
    assert_eq!(
        parse_runner_rfo_kind("task-update-terminal-ack-drop"),
        Some(QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("establish-participation-ack-drop"),
        Some(QueryLifecycleFaultKind::EstablishParticipationAckDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("create-task-ack-drop"),
        Some(QueryLifecycleFaultKind::CreateTaskAckDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("task-status-subscription-drop"),
        Some(QueryLifecycleFaultKind::TaskStatusSubscriptionDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("lease-renewal-ack-drop"),
        Some(QueryLifecycleFaultKind::LeaseRenewalAckDrop)
    );
    assert_eq!(
        parse_runner_rfo_kind("task-execution-failure"),
        Some(QueryLifecycleFaultKind::TaskExecutionFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("restart-after-establish-participation"),
        Some(QueryLifecycleFaultKind::RestartAfterEstablishParticipation)
    );
    assert_eq!(
        parse_runner_rfo_kind("create-task-rejected-after-apply"),
        Some(QueryLifecycleFaultKind::CreateTaskRejectedAfterApply)
    );
    assert_eq!(
        parse_runner_rfo_kind("create-task-receipt-foreign-task"),
        Some(QueryLifecycleFaultKind::CreateTaskReceiptForeignTask)
    );
    assert_eq!(
        parse_runner_rfo_kind("task-status-foreign-process"),
        Some(QueryLifecycleFaultKind::TaskStatusForeignProcess)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-writer-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWriteWriterFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-root-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWriteRootFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-partial-update-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWritePartialUpdateFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-partial-finalize-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWritePartialFinalizeFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-final-merge-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWriteFinalMergeFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-final-finalize-failure"),
        Some(QueryLifecycleFaultKind::ConnectorWriteFinalFinalizeFailure)
    );
    assert_eq!(
        parse_runner_rfo_kind("connector-write-append-hold"),
        Some(QueryLifecycleFaultKind::ConnectorWriteAppendHold)
    );
    // A generic lifecycle hook stays out of reach of a harness.
    assert_eq!(parse_runner_rfo_kind("terminal-ack-drop"), None);
}

#[test]
fn cleanup_directive_and_file_stem_are_explicitly_distinct() {
    let root = Path::new("fault-root");
    let kind = parse_cleanup_fault_directive("drop_delete_response").expect("directive");
    assert_eq!(kind.file_stem(), "drop-delete-response");
    assert_eq!(
        cleanup_trigger_path(root, kind),
        root.join("drop-delete-response.trigger")
    );
    assert!(parse_cleanup_fault_directive("drop-delete-response").is_none());
}

#[test]
fn cleanup_token_is_claimed_once_at_its_explicit_path() {
    let root = unique_temp_root("cleanup");
    std::fs::create_dir_all(&root).expect("create root");
    let kind = CleanupFaultKind::DropDeleteResponse;
    std::fs::write(cleanup_trigger_path(&root, kind), "token=test\n").expect("write token");
    assert!(claim_cleanup_fault(&root, kind).expect("first claim"));
    assert!(!claim_cleanup_fault(&root, kind).expect("second claim"));
    std::fs::remove_dir_all(root).expect("remove root");
}

fn unique_temp_root(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "novarocks-dev-controls-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ))
}

#[cfg(feature = "typed")]
#[test]
fn typed_scope_keeps_the_existing_token_text_and_identity_contract() {
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId};

    let root = unique_temp_root("scope");
    std::fs::create_dir_all(&root).expect("create root");
    let kind = QueryLifecycleFaultKind::TerminalAckDrop;
    std::fs::write(arm_path(&root, 1, kind), "token=abc-123\nbackend_index=1\n")
        .expect("write arm");
    let execution_id = QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(7, 9),
        AttemptId::new(1).expect("attempt"),
    )
    .expect("execution id");
    let process_id = "018f3d8a-2b4c-7d6e-8f90-123456789abc"
        .parse::<WorkerProcessId>()
        .expect("UUIDv7 process id");
    let scope = bind_armed_fault(&root, kind, execution_id, 1, process_id)
        .expect("bind")
        .expect("armed");
    assert_eq!(scope.token, "abc-123");
    assert_eq!(
        std::fs::read_to_string(trigger_path(&root, 1, kind)).expect("trigger"),
        "token=abc-123\nexecution_hi=7\nexecution_lo=9\nattempt=1\nbackend_index=1\nprocess_id=018f3d8a-2b4c-7d6e-8f90-123456789abc\n"
    );
    assert!(
        claim_matching_fault(&root, kind, execution_id, 1, process_id)
            .expect("claim")
            .is_some()
    );
    std::fs::remove_dir_all(root).expect("remove root");
}

#[cfg(all(feature = "typed", novarocks_dev_controls))]
#[test]
fn concurrent_binders_cannot_republish_a_consumed_token() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use std::sync::{Arc, Barrier};

    let root = unique_temp_root("concurrent-bind");
    std::fs::create_dir_all(&root).unwrap();
    let kind = QueryLifecycleFaultKind::ConnectorWriteAppendHold;
    let process = novarocks_cluster_types::testkit::worker_process_id();
    for round in 0..32 {
        let execution =
            QueryExecutionId::new(QueryId::new(7, round), AttemptId::new(1).unwrap()).unwrap();
        std::fs::write(arm_path(&root, 0, kind), "token=once\nbackend_index=0\n").unwrap();
        let barrier = Arc::new(Barrier::new(12));
        let outcomes = std::thread::scope(|threads| {
            let workers = (0..12)
                .map(|_| {
                    let root = &root;
                    let barrier = Arc::clone(&barrier);
                    threads.spawn(move || {
                        barrier.wait();
                        let bound = bind_armed_fault(root, kind, execution, 0, process).unwrap();
                        // Consume promptly while other binders can still be in flight.
                        let claimed =
                            claim_matching_fault(root, kind, execution, 0, process).unwrap();
                        (bound.is_some(), claimed.is_some())
                    })
                })
                .collect::<Vec<_>>();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(outcomes.iter().filter(|(bound, _)| *bound).count(), 1);
        assert_eq!(outcomes.iter().filter(|(_, claimed)| *claimed).count(), 1);
        assert!(!arm_path(&root, 0, kind).exists());
        assert!(!trigger_path(&root, 0, kind).exists());
    }
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(all(feature = "typed", novarocks_dev_controls))]
#[test]
fn failed_binding_restores_the_arm_without_overwriting_a_trigger() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    let root = unique_temp_root("refused-bind");
    std::fs::create_dir_all(&root).unwrap();
    let kind = QueryLifecycleFaultKind::ConnectorWriteAppendHold;
    let execution = QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let arm = arm_path(&root, 0, kind);
    let trigger = trigger_path(&root, 0, kind);
    std::fs::write(&arm, "token=next\nbackend_index=0\n").unwrap();
    std::fs::write(&trigger, "existing trigger").unwrap();
    assert!(bind_armed_fault(&root, kind, execution, 0, process).is_err());
    assert_eq!(
        std::fs::read_to_string(&trigger).unwrap(),
        "existing trigger"
    );
    assert_eq!(
        std::fs::read_to_string(&arm).unwrap(),
        "token=next\nbackend_index=0\n"
    );
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
    std::fs::remove_file(&trigger).unwrap();
    let scope = bind_armed_fault(&root, kind, execution, 0, process)
        .unwrap()
        .unwrap();
    assert_eq!(scope.token, "next");
    assert!(!arm.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "typed")]
#[test]
fn receiver_agnostic_contribution_fault_claims_once_for_the_exact_execution() {
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId};

    let root = unique_temp_root("receiver-agnostic");
    std::fs::create_dir_all(&root).expect("create root");
    let kind = QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop;
    std::fs::write(
        arm_path(&root, 1, kind),
        "token=ack-drop\nbackend_index=1\n",
    )
    .expect("write arm");
    let execution_id = QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(7, 9),
        AttemptId::new(1).expect("attempt"),
    )
    .expect("execution id");
    let other_execution_id = QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(7, 10),
        AttemptId::new(1).expect("attempt"),
    )
    .expect("other execution id");
    let process_id = "018f3d8a-2b4c-7d6e-8f90-123456789abc"
        .parse::<WorkerProcessId>()
        .expect("UUIDv7 process id");
    bind_armed_fault(&root, kind, execution_id, 1, process_id)
        .expect("bind")
        .expect("armed");

    assert!(
        claim_matching_receiver_agnostic_fault(&root, kind, other_execution_id)
            .expect("different query cannot claim")
            .is_none()
    );
    let claimed = claim_matching_receiver_agnostic_fault(&root, kind, execution_id)
        .expect("matching accepted receiver can claim")
        .expect("matching execution claims");
    assert_eq!(claimed.backend_index, 1);
    assert_eq!(claimed.process_id, process_id);
    assert!(
        claim_matching_receiver_agnostic_fault(&root, kind, execution_id)
            .expect("second receiver observes consumed token")
            .is_none()
    );
    std::fs::remove_dir_all(root).expect("remove root");
}
