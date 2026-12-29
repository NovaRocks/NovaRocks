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

//! Inspect private launch grants and their original statement bindings.

use super::*;
fn spec(sql: &str) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: vec![],
        observations: vec![],
    }
}
fn deadline() -> Instant {
    Instant::now() + std::time::Duration::from_secs(10)
}
#[test]
fn statement_holds_are_frozen_for_individual_submissions_before_launch() {
    use novarocks_dev_controls::{HOLD_FE_COMMAND, HOLD_REST_HANDOFF};
    let owner = SqlIntentOwner::default();
    assert!(
        owner
            .freeze_statement_work(
                vec![spec("SELECT 1")],
                &[(0, HOLD_FE_COMMAND), (0, HOLD_REST_HANDOFF)],
                3,
                deadline()
            )
            .is_err()
    );
    let plan = owner
        .freeze_statement_work(
            vec![spec("SELECT 1"), spec("SELECT 1"), spec("SELECT 1")],
            &[(0, HOLD_FE_COMMAND), (2, HOLD_REST_HANDOFF)],
            3,
            deadline(),
        )
        .unwrap();
    let first = owner.take(0).unwrap();
    let other = owner.take(1).unwrap();
    let last = owner.take(2).unwrap();
    assert!(owner.hold_directory(&other).is_err());
    assert_ne!(
        owner.hold_directory(&first).unwrap(),
        owner.hold_directory(&last).unwrap()
    );
    drop(plan);
}

#[test]
fn remote_writer_selection_declares_both_candidates_before_launch_without_touching_other_statements()
 {
    let owner = SqlIntentOwner::default();
    let mut incomplete = spec("INSERT INTO t SELECT * FROM s");
    incomplete.faults = vec![(0, "task-execution-failure")];
    assert!(
        owner
            .freeze_remote_writer_sender(vec![incomplete], 0, 3, deadline())
            .is_err()
    );
    let mut selected = spec("INSERT INTO t SELECT * FROM s");
    selected.faults = (0..3)
        .flat_map(|index| {
            [
                (index, "task-execution-failure"),
                (index, "create-task-before-worker-hold"),
            ]
        })
        .collect();
    let plan = owner
        .freeze_remote_writer_sender(
            vec![selected, spec("INSERT INTO t VALUES (1)")],
            0,
            3,
            deadline(),
        )
        .unwrap();
    let chosen = owner.take(0).unwrap();
    assert_eq!(chosen.faults.len(), 6);
    assert!(owner.take(1).unwrap().faults.is_empty());
    let summary = plan.planned_launch_summaries();
    let launches = summary.as_array().unwrap();
    for index in 0..3 {
        let backend = launches
            .iter()
            .find(|launch| launch["role"] == format!("be-{index}"))
            .unwrap();
        let actions = backend["grants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|grant| grant["action"].as_str().unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            actions,
            BTreeSet::from(["task-execution-failure", "create-task-before-worker-hold"])
        );
    }
    assert_eq!(chosen.deadline, plan.deadline());
}

#[test]
fn same_sql_has_separate_once_submissions_and_fault_does_not_spill_to_baseline() {
    let owner = SqlIntentOwner::default();
    let mut fault = spec("SELECT sleep(10)");
    fault.faults.push((0, "create-task-rejected-after-apply"));
    let plan = owner
        .freeze(vec![fault, spec("SELECT sleep(10)")], &[], 3, deadline())
        .unwrap();
    let selected = owner.take(0).unwrap();
    let baseline = owner.take(1).unwrap();
    assert_ne!(selected.token, baseline.token);
    assert_eq!(selected.faults.len(), 1);
    assert!(baseline.faults.is_empty());
    assert!(owner.take(0).is_err());
    assert!(owner.take(2).is_err());
    assert_eq!(selected.deadline, plan.deadline());
    assert!(
        selected
            .verify_submission("SELECT sleep(10)", plan.deadline())
            .is_ok()
    );
    assert!(
        selected
            .verify_submission("SELECT sleep(11)", plan.deadline())
            .is_err()
    );
    assert!(
        selected
            .verify_submission(
                "SELECT sleep(10)",
                plan.deadline() + std::time::Duration::from_millis(1)
            )
            .is_err()
    );
}
#[test]
fn attempt_refinement_is_finite_and_never_mixes_first_actual_with_explicit() {
    let owner = SqlIntentOwner::default();
    let mut statement = spec("SELECT 1");
    statement.observations = vec![
        (
            0,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            Some(1),
        ),
        (
            0,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            Some(2),
        ),
    ];
    let plan = owner
        .freeze(vec![statement], &[0, 1, 2], 3, deadline())
        .unwrap();
    let summaries = plan.planned_launch_summaries();
    let launches = summaries.as_array().unwrap();
    for index in 0..3 {
        let worker_launches = launches
            .iter()
            .filter(|launch| launch["role"] == format!("be-{index}"))
            .collect::<Vec<_>>();
        assert_eq!(worker_launches.len(), 2);
        assert_ne!(
            worker_launches[0]["session_id"],
            worker_launches[1]["session_id"]
        );
        assert_eq!(worker_launches[1]["ordinary"], true);
        assert!(worker_launches[1]["grants"].as_array().unwrap().is_empty());
    }
    let frozen = owner.frozen.lock().unwrap();
    assert_eq!(frozen.as_ref().unwrap()._replacement_references.len(), 3);
    assert_eq!(
        frozen.as_ref().unwrap().statements[0].deadline,
        plan.deadline()
    );
    drop(frozen);
    let owner = SqlIntentOwner::default();
    let mut mixed = spec("SELECT 1");
    mixed.observations = vec![
        (
            0,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            None,
        ),
        (
            0,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            Some(2),
        ),
    ];
    assert!(owner.freeze(vec![mixed], &[], 3, deadline()).is_err());
    assert!(owner.take(0).is_err());
}
#[test]
fn oversized_role_declaration_is_rejected_before_owner_publication() {
    let owner = SqlIntentOwner::default();
    use novarocks_observation_markers::ObservationAction::{TaskProtocol, WriterMarker};

    let statements = (0..64)
        .map(|_| {
            let mut statement = spec("SELECT 1");
            // Explicit attempts grow the role declaration without adding statements.
            statement.observations = (0..3)
                .flat_map(|backend| {
                    (1..=16).flat_map(move |attempt| {
                        [TaskProtocol, WriterMarker]
                            .map(|action| (backend, action.as_str(), Some(attempt)))
                    })
                })
                .collect();
            statement
        })
        .collect();
    let error = owner.freeze(statements, &[], 3, deadline()).err().unwrap();
    assert_eq!(
        error.to_string(),
        "selected role declaration exceeds its bounded input size"
    );
    assert!(owner.take(0).is_err());
}

#[test]
fn subscription_probe_is_granted_once_per_role_without_repeating_statement_faults() {
    let owner = SqlIntentOwner::default();
    let mut selected = spec("SELECT 1");
    selected.faults.push((1, "node-execution-release-ack-hold"));
    let plan = owner
        .freeze_subscription_with_holds(
            vec![selected, spec("SELECT 2")],
            &[(0, novarocks_dev_controls::HOLD_FE_COMMAND)],
            3,
            deadline(),
        )
        .unwrap();
    let summary = plan.planned_launch_summaries();
    let launches = summary.as_array().unwrap();
    assert_eq!(launches.len(), 4);
    for role in ["fe", "be-0", "be-1", "be-2"] {
        let launch = launches.iter().find(|l| l["role"] == role).unwrap();
        let probes = launch["grants"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|grant| grant["action"] == "subscription-liveness")
            .collect::<Vec<_>>();
        assert_eq!(probes.len(), 1);
        assert_eq!(
            probes[0]["domain"],
            if role == "fe" {
                "control-rpc"
            } else {
                "subscription-probe"
            }
        );
    }
    let first = owner.take(0).unwrap();
    let other = owner.take(1).unwrap();
    assert!(owner.hold_directory(&first).is_ok());
    assert!(owner.hold_directory(&other).is_err());
    assert_eq!(first.faults.len(), 1);
    assert!(other.faults.is_empty());
}

#[test]
fn large_read_scan_hold_is_granted_only_to_the_selected_statement_and_worker() {
    let mut first = spec("SELECT * FROM a");
    first.observations = (0..3)
        .map(|i| {
            (
                i,
                novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                None,
            )
        })
        .collect();
    let mut second = spec("SELECT * FROM b");
    second.observations = first.observations.clone();
    let hold = novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
    assert!(novarocks_dev_controls::parse_runner_rfo_kind(hold).is_none());
    second.faults = vec![(0, hold)];
    let owner = SqlIntentOwner::for_large_reads();
    let plan = owner
        .freeze(vec![first, second], &[], 3, deadline())
        .unwrap();
    let all = plan.planned_launch_summaries();
    let launches = all.as_array().unwrap();
    assert_eq!(launches.len(), 4);
    for launch in launches {
        let grants = launch["grants"].as_array().unwrap();
        assert_eq!(
            grants.iter().filter(|g| g["action"] == hold).count(),
            usize::from(launch["role"] == "be-0")
        );
        if launch["role"].as_str().unwrap().starts_with("be-") {
            assert_eq!(
                grants
                    .iter()
                    .filter(|g| g["action"] == "reader-statement-marker")
                    .count(),
                2
            );
        } else {
            assert_eq!(
                grants
                    .iter()
                    .filter(|g| g["domain"] == "control-rpc")
                    .count(),
                2
            );
        }
    }
    let single = owner.take(0).unwrap();
    let pressure = owner.take(1).unwrap();
    assert_ne!(single.token, pressure.token);
    assert!(single.faults.is_empty());
    assert_eq!(pressure.faults, [(0, hold)]);
}

#[test]
fn memory_windows_and_reservations_are_launch_private() {
    use novarocks_dev_controls::memory::{MemoryPoint, ProbeStep};
    let owner = SqlIntentOwner::default();
    let mut schedule = MemorySchedule {
        restart_at: None,
        pages: vec![],
        probes: vec![(ProbePlan::Pause, 0..1), (ProbePlan::Trigger, 0..1)],
        tasks: BTreeMap::from([(
            (0, 0),
            TaskHold {
                point: MemoryPoint::BeforeBlock,
                reserve_bytes: 1 << 20,
            },
        )]),
    };
    let statements = || vec![spec("SELECT 1"), spec("SELECT 1")];
    assert!(
        owner
            .freeze_memory(statements(), &schedule, None, 3, deadline())
            .is_err()
    );
    schedule.probes[1].1 = 1..2;
    let _plan = owner
        .freeze_memory(statements(), &schedule, None, 3, deadline())
        .unwrap();
    let first = owner.probe_window(0).unwrap();
    let second = owner.probe_window(1).unwrap();
    assert_ne!(first.directory, second.directory);
    let original = owner.take(0).unwrap();
    assert_eq!(first.participants, [original.token]);
    assert_eq!(original.faults, [(0, "task-memory-hold")]);
    assert!(owner.take(1).unwrap().faults.is_empty());
    assert!(first.request(ProbeStep::Trigger).is_err());
    first.request(ProbeStep::Drain).unwrap();
    assert!(!second.completed(ProbeStep::Drain).unwrap());
}
