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

//! Verify frozen SQL expectations, submission rollover and cleanup ordering.

use super::*;
use crate::{
    fault_injection::{FaultStepCleanupErrors, query_lifecycle_fault_step_guard},
    results_record::required,
    types::QueryLifecycleFaultDirective,
};
use novarocks_cluster_harness::test_sessions::NativeFaultEvidence;
use novarocks_dev_controls::target_binding::{TaskObservationFact as Fact, TaskObservationRecord};
use std::time::Duration;

fn step(kind: Fault) -> SqlStep {
    SqlStep {
        query_number: 12,
        sql: "SELECT 45".into(),
        meta: QueryMeta {
            query_lifecycle_fault: Some(QueryLifecycleFaultDirective { kind, be_index: 0 }),
            task_update_replay_barrier: (kind == Fault::TaskUpdateTerminalAckDrop).then_some(true),
            ..Default::default()
        },
    }
}

#[test]
fn only_selected_single_task_actions_require_the_native_oracle() {
    for kind in [
        Fault::NodeExecutionCreationHeaderAckDrop,
        Fault::CreateTaskAckDrop,
        Fault::TaskUpdateTerminalAckDrop,
        Fault::TaskStatusSubscriptionDrop,
    ] {
        let step = step(kind);
        assert!(required(&step).contains(&ORACLE));
        assert!(!required(&step).contains(&"runtime_lifecycle"));
        let expected = Expectation::selected(&step.meta).unwrap();
        assert_eq!(
            expected.requirement == Requirement::MatchedReplay,
            kind == Fault::TaskUpdateTerminalAckDrop
        );
    }
    for kind in [
        Fault::MvContentTargetEnumerationClose,
        Fault::TaskExecutionFailure,
    ] {
        assert!(!required(&step(kind)).contains(&ORACLE));
    }
    let mut mixed = step(Fault::TaskUpdateTerminalAckDrop);
    mixed.meta.task_update_replay_barrier = None;
    assert_eq!(
        Expectation::selected(&mixed.meta).unwrap().requirement,
        Requirement::Hit
    );
    mixed.meta.query_lifecycle_faults = vec![
        mixed.meta.query_lifecycle_fault.unwrap(),
        QueryLifecycleFaultDirective {
            kind: Fault::RuntimeFilterContributionAckDrop,
            be_index: 2,
        },
    ];
    assert!(!required(&mixed).contains(&ORACLE));
}

#[derive(Default)]
struct Owner {
    calls: Arc<Mutex<Vec<String>>>,
    facts: Vec<TaskObservationRecord>,
}

impl TestClusterOwner for Owner {
    fn target_host(&self) -> Option<&str> {
        None
    }
    fn target_port(&self) -> Option<u16> {
        None
    }
    fn be_count(&self) -> usize {
        3
    }
    fn native_fault_evidence(
        &self,
        index: usize,
        action: &'static str,
        token: &str,
    ) -> Result<NativeFaultEvidence> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("read {index} {action} {token}"));
        Ok(NativeFaultEvidence::default())
    }
    fn clear_query_lifecycle_faults(&mut self) -> Result<()> {
        self.calls.lock().unwrap().push("clear".into());
        anyhow::bail!("original action cleanup failed")
    }
    fn selected_task_observation(
        &self,
        index: usize,
        _token: &str,
        kind: Kind,
    ) -> Result<Option<TaskObservationRecord>> {
        Ok(self
            .facts
            .iter()
            .find(|record| record.binding.backend_index == index && record.fact.kind() == kind)
            .cloned())
    }
}

fn binding(index: usize) -> StatementExecutionBinding {
    StatementExecutionBinding {
        schema_version: 1,
        target_session_id: format!("BE-{index}"),
        statement_run_token: "original".into(),
        backend_index: index,
        worker_process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
        query_id_hi: 7,
        query_id_lo: 8,
        attempt_id: 1,
    }
}

fn record(binding: &StatementExecutionBinding, fact: Fact) -> TaskObservationRecord {
    TaskObservationRecord {
        binding: binding.clone(),
        grant_id: "observation".into(),
        launch_id: "launch".into(),
        fact,
    }
}

#[test]
fn a_different_backend_replay_or_missing_participant_cannot_prove_header_recovery() {
    let mut owner = Owner::default();
    let expected =
        Expectation::selected(&step(Fault::NodeExecutionCreationHeaderAckDrop).meta).unwrap();
    let [hit, other, third] = [binding(0), binding(1), binding(2)];
    let check = |owner: &Owner| expected.check_observations(owner, "original", &hit, &mut vec![]);
    let applied = Fact::HeaderApplied {
        coordinator: "fe".into(),
    };
    let replay = Fact::HeaderIdempotent {
        coordinator: "fe".into(),
    };
    for participant in [&hit, &other, &third] {
        owner.facts.push(record(participant, applied.clone()));
    }
    owner.facts.push(record(&other, replay.clone()));
    assert!(check(&owner).is_err());
    owner.facts.push(record(&hit, replay));
    check(&owner).unwrap();
    owner.facts.remove(2);
    assert!(check(&owner).is_err());
}

#[test]
fn recovery_and_the_retained_terminal_must_belong_to_the_original_execution() {
    let mut owner = Owner::default();
    let expected = Expectation::selected(&step(Fault::TaskStatusSubscriptionDrop).meta).unwrap();
    let hit = binding(0);
    let check = |owner: &Owner| expected.check_observations(owner, "original", &hit, &mut vec![]);
    owner.facts.push(record(
        &hit,
        Fact::StreamRecovered {
            coordinator: "fe".into(),
            dropped_generation: 4,
            generation: 5,
        },
    ));
    assert!(check(&owner).is_err());
    owner.facts.push(record(
        &binding(1),
        Fact::TerminalRetained {
            stage: 1,
            task: 2,
            state: "FINISHED".into(),
        },
    ));
    check(&owner).unwrap();
    owner.facts[1].binding.attempt_id = 2;
    assert!(check(&owner).is_err());
    owner.facts.remove(0);
    owner.facts[0].binding.attempt_id = 1;
    assert!(check(&owner).is_err());
}

#[test]
fn retry_does_not_supersede_a_missing_hit_or_its_cleanup_error() {
    let step = step(Fault::TaskUpdateTerminalAckDrop);
    let control = StepControl {
        submissions: crate::statement_controls::plan_submissions("original", &step.sql, None, 1)
            .unwrap(),
        rpc_faults: vec![(0, "task-update-terminal-ack-drop")],
        needs_nomination: true,
    };
    let calls = Arc::default();
    let owner: Arc<Mutex<Box<dyn TestClusterOwner>>> = Arc::new(Mutex::new(Box::new(Owner {
        calls: Arc::clone(&calls),
        ..Default::default()
    })));
    let guard = query_lifecycle_fault_step_guard(
        &step.meta,
        Arc::clone(&owner),
        step.query_number,
        FaultStepCleanupErrors::default(),
    );
    let mut lifecycle = StepLifecycle::new(
        &step,
        Some(&control),
        guard,
        &owner,
        Instant::now() + Duration::from_secs(5),
    );
    lifecycle
        .before_submission(&control.submissions[0])
        .unwrap();
    assert!(calls.lock().unwrap().is_empty());
    lifecycle
        .before_submission(&control.submissions[1])
        .unwrap();
    assert_eq!(
        *calls.lock().unwrap(),
        [
            "read 0 task-update-terminal-ack-drop original-r0-t0-p0",
            "clear"
        ]
    );
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(12, false);
    evidence.begin_attempt();
    evidence.record(&step, "result_set", true, json!({}));
    let (passed, _) = lifecycle.finish(&step, &mut evidence, &mut String::new(), false);
    assert!(!passed);
    assert_eq!(calls.lock().unwrap().len(), 2);
    let actual: Vec<_> = evidence
        .executed
        .iter()
        .filter(|value| value["kind"] == ORACLE)
        .collect();
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0]["outcome"], "fail");
    assert_eq!(actual[0]["policy"]["submissions"][0]["selected"], true);
    assert_eq!(actual[0]["policy"]["submissions"][1]["selected"], false);
    let failure = evidence.failure.unwrap();
    assert!(
        failure["primary_failure"]["error"]
            .as_str()
            .unwrap()
            .contains("missing required")
    );
    assert_eq!(failure["additional_failures"][0]["cleanup"], true);
}
