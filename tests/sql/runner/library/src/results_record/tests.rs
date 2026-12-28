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

//! Track which inputs, failures and checks each run actually records.
mod lifecycle;
mod scope;

use super::*;
#[test]
fn tracked_inputs_follow_the_lifetime_of_their_batch() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("results.jsonl");
    let writer = ResultsWriter::create(dir.path(), output.to_str()).unwrap();
    let shared = dir.path().join("shared.conf");
    let private = dir.path().join("private.conf");
    fs::write(&shared, "shared").unwrap();
    fs::write(&private, "private").unwrap();
    writer.track_file(&shared).unwrap();
    writer.select_batch(1);
    writer.track_file(&private).unwrap();
    assert!(writer.inputs_stable());
    fs::remove_file(&private).unwrap();
    assert!(!writer.inputs_stable());
    writer.select_batch(2);
    assert!(writer.inputs_stable());
    fs::write(&shared, "changed").unwrap();
    assert!(!writer.inputs_stable());
}

#[test]
fn writer_is_exclusive_and_parallel_lines_are_complete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("results.jsonl");
    let writer = ResultsWriter::create(dir.path(), path.to_str()).unwrap();
    assert!(ResultsWriter::create(dir.path(), path.to_str()).is_err());
    std::thread::scope(|scope| {
        for worker in 0..8 {
            let w = &writer;
            scope.spawn(move || {
                for n in 0..40 {
                    w.write(json!({"kind":"case","worker":worker,"n":n}))
                        .unwrap();
                }
            });
        }
    });
    writer
        .write(json!({"kind":"end","completed":true}))
        .unwrap();
    let text = fs::read_to_string(path).unwrap();
    assert!(text.ends_with('\n'));
    let rows = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 321);
    assert_eq!(rows.last().unwrap()["kind"], "end");
}
#[test]
fn pure_error_and_explain_assertions_do_not_require_result_sets() {
    let mut step = SqlStep {
        query_number: 1,
        sql: "SELECT missing".into(),
        meta: Default::default(),
    };
    step.meta.expect_error_code = Some("NR-1".into());
    assert_eq!(required(&step), vec!["expected_error"]);
    step.meta.expect_error_code = None;
    step.meta.expect_error = Some("missing".into());
    assert_eq!(required(&step), vec!["expected_error"]);
    step.meta.expect_error = None;
    step.meta.skip_result_check = true;
    step.meta.explain_contains.push("Scan".into());
    assert_eq!(required(&step), vec!["explain_contains"]);
}
#[test]
fn unresolved_final_retry_supplies_the_failure_feature() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(7, false);
    evidence.begin_attempt();
    evidence.observe_origin(Some(crate::ExecutionFailureOrigin::Transport));
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-RETRY","statement_index":7}));
    evidence.begin_attempt();
    evidence.record_failure(json!({"class":"mismatch","error_code":null,"statement_index":7,"actual_digest":"final-result"}));
    evidence.finish_execution(true);
    evidence.finish_case(true);
    assert_eq!(evidence.failure.as_ref().unwrap()["class"], "mismatch");
    assert_eq!(evidence.failure.as_ref().unwrap()["source"], "assertion");
    assert_eq!(
        evidence.failure.as_ref().unwrap()["actual_digest"],
        "final-result"
    );
}
#[test]
fn successful_retry_followed_by_case_cleanup_failure_has_no_statement_feature() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(3, false);
    evidence.begin_attempt();
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-RETRY","statement_index":3}));
    evidence.begin_attempt();
    evidence.finish_execution(false);
    evidence.finish_case(true);
    let failure = evidence.failure.unwrap();
    assert_eq!(failure["class"], "error");
    assert_eq!(failure["error_code"], Value::Null);
    assert_eq!(failure["statement_index"], Value::Null);
}
#[test]
fn an_error_without_a_code_cannot_publish_an_error_code_feature() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(2, false);
    evidence.begin_attempt();
    evidence.record_failure(json!({"class":"error_code","error_code":null,"statement_index":2}));
    evidence.finish_execution(true);
    assert_eq!(evidence.failure.unwrap()["class"], "error");
}
#[test]
fn independent_failure_keeps_both_facts_and_cannot_match_the_first_known_code() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}));
    evidence.begin_step(2, true);
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-NEW","statement_index":2}));
    evidence.finish_execution(true);
    evidence.finish_case(true);
    let failure = evidence.failure.unwrap();
    assert_eq!(failure["class"], "error");
    assert_eq!(failure["error_code"], Value::Null);
    assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
    assert_eq!(failure["additional_failures"].as_array().unwrap().len(), 1);
    assert_eq!(failure["additional_failures"][0]["error_code"], "NR-NEW");
}
#[test]
fn case_cleanup_records_the_actual_error_after_a_known_primary_and_pending_failure() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}));
    evidence.begin_step(2, true);
    evidence
        .record_failure(json!({"class":"mismatch","statement_index":2,"actual_digest":"changed"}));
    evidence.record_case_cleanup_failure(None, "session close failed".into());
    evidence.finish_execution(true);
    evidence.finish_case(true);
    let failure = evidence.failure.unwrap();
    assert_eq!(failure["class"], "error");
    assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
    let additional = failure["additional_failures"].as_array().unwrap();
    assert_eq!(additional.len(), 2);
    assert_eq!(additional[0]["actual_digest"], "changed");
    assert_eq!(additional[1]["error"], "session close failed");
    assert_eq!(additional[1]["cleanup"], true);
    assert_eq!(additional[1]["statement_index"], Value::Null);
}
#[test]
fn independent_control_failure_preserves_primary_without_a_cleanup_label() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence
        .record_failure(json!({"class":"error_code","error_code":"NR-KNOWN","statement_index":1}));
    evidence.record_independent_failure(Some(1), "control installation failed".into());
    evidence.record_case_cleanup_failure(None, "session close failed".into());
    evidence.finish_execution(true);
    evidence.finish_case(true);
    let failure = evidence.failure.unwrap();
    assert_eq!(failure["class"], "error");
    assert_eq!(failure["primary_failure"]["error_code"], "NR-KNOWN");
    let additional = failure["additional_failures"].as_array().unwrap();
    assert_eq!(additional.len(), 2);
    assert_eq!(additional[0]["class"], "error");
    assert_eq!(additional[0]["error"], "control installation failed");
    assert_eq!(additional[0]["statement_index"], 1);
    assert!(additional[0].get("cleanup").is_none());
    assert_eq!(additional[1]["error"], "session close failed");
    assert_eq!(additional[1]["cleanup"], true);
}
#[test]
fn cleanup_marker_is_per_step_and_cleanup_only_codes_are_diagnostic() {
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence.mark_cleanup_step();
    evidence.record_failure(json!({"class":"error_code","error_code":"NR-CLEANUP"}));
    evidence.finish_execution(true);
    assert_eq!(evidence.failure.as_ref().unwrap()["class"], "error");
    assert_eq!(
        evidence.failure.as_ref().unwrap()["error_code"],
        "NR-CLEANUP"
    );
    evidence.begin_step(2, false);
    evidence.record_failure(json!({"class":"error_code","error_code":"NR-LATER"}));
    assert_eq!(
        evidence.candidate_failure.as_ref().unwrap()["class"],
        "error_code"
    );
}
#[test]
fn expected_error_log_records_only_executed_checks_and_keeps_the_last_result() {
    let step = SqlStep {
        query_number: 1,
        sql: "select rejected".into(),
        meta: crate::types::QueryMeta {
            expect_error: Some("planned rejection".into()),
            be_log_contains: vec!["boundary".into()],
            ..Default::default()
        },
    };
    let mut evidence = CaseEvidence::default();
    evidence.record_expected_error_log(&step, false, false);
    assert!(evidence.executed.is_empty());
    evidence.record_expected_error_log(&step, true, true);
    evidence.record_expected_error_log(&step, true, false);
    assert_eq!(evidence.executed.len(), 1);
    assert_eq!(evidence.executed[0]["kind"], "be_log");
    assert_eq!(evidence.executed[0]["outcome"], "fail");
}
#[test]
fn session_statement_digests_distinguish_contents() {
    assert_ne!(digest(b"SET a=1"), digest(b"SET a=2"));
}
