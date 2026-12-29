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
use crate::{Cli, Mode};
use clap::Parser;

fn steps(source: &str) -> Vec<CaseSourceStep> {
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    crate::parser::extract_case_source_definition(source, &meta, &marker)
        .unwrap()
        .steps
}

fn record(source: &str, engine: Option<Engine>) -> (Vec<Engine>, Vec<usize>) {
    let plan = CasePlan::new(&steps(source), Mode::Record, engine);
    (plan.engines.into_iter().collect(), plan.writable)
}

const MIXED: &str = "\
-- query 1
CREATE TABLE ${case_db}.t (id BIGINT);
-- query 2
SELECT id FROM ${case_db}.t;
-- query 3
-- @non_trino=NovaRocks keeps the scale
SELECT avg(id) FROM ${case_db}.t;
-- query 4
-- @skip_trino=Trino has no such table
SELECT * FROM system.runtime.materialized_view_states;
-- query 5
-- @only_trino=true
SELECT 5;
-- query 6
-- @non_trino=rejected overload
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT approx_percentile(1, 1, 0.5, 0.01);
-- query 7
-- @expect_update_count=1
INSERT INTO ${case_db}.t VALUES 1;
";

#[test]
fn first_recording_assigns_each_row_to_the_owner_named_in_the_script() {
    assert_eq!(
        record(MIXED, None),
        (vec![Engine::NovaRocks, Engine::Trino], vec![2, 3, 4, 5])
    );
    assert_eq!(
        record(MIXED, Some(Engine::Trino)),
        (vec![Engine::Trino], vec![2, 5])
    );
    assert_eq!(
        record(MIXED, Some(Engine::NovaRocks)),
        (vec![Engine::NovaRocks], vec![3, 4])
    );
}

#[test]
fn recording_starts_no_engine_that_owns_nothing_selected() {
    let ordinary = "SELECT 1;\n";
    assert_eq!(record(ordinary, None), (vec![Engine::Trino], vec![1]));
    assert_eq!(
        record(ordinary, Some(Engine::NovaRocks)),
        (Vec::new(), Vec::new())
    );
    let marked = "-- @non_trino=accepted difference\nSELECT 1;\n";
    assert_eq!(record(marked, None), (vec![Engine::NovaRocks], vec![1]));
    assert_eq!(
        record(marked, Some(Engine::Trino)),
        (Vec::new(), Vec::new())
    );
}

#[test]
fn steps_with_an_inline_outcome_own_no_result_block() {
    for source in [
        "-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR\nSELECT 1 / 0;\n",
        "-- @expect_error=division by zero\nSELECT 1 / 0;\n",
        "-- @expect_update_count=1\nINSERT INTO t VALUES 1;\n",
        "-- @skip_result_check=true\nSELECT now();\n",
        "-- @result_contains=x\nSHOW CREATE TABLE t;\n",
        "shell: echo 1\n",
        "CREATE TABLE ${case_db}.t (id BIGINT);\n",
    ] {
        assert_eq!(record(source, None), (Vec::new(), Vec::new()), "{source}");
    }
}

#[test]
fn a_trailing_command_does_not_hide_an_earlier_relation() {
    let source = "SELECT 1; SET SESSION query_max_run_time = '60s'; SHOW SCHEMAS; DROP TABLE ${case_db}.t;\n";
    let plan = CasePlan::new(&steps(source), Mode::Record, None);
    assert_eq!(plan.steps[0].candidate_rows, [0, 2]);
    assert_eq!(plan.writable, [1]);
}

#[test]
fn skipping_trino_also_assigns_the_expectation_to_novarocks() {
    let steps = steps(MIXED);
    let policy = |step: usize| StepPolicy::from_meta(&steps[step - 1].meta);
    let skipped = policy(4);
    assert_eq!(skipped.owner, Engine::NovaRocks);
    assert_eq!(skipped.reason.as_deref(), Some("Trino has no such table"));
    assert!(skipped.runs_on(Engine::NovaRocks) && !skipped.runs_on(Engine::Trino));
    // A marked difference still executes on both engines.
    let marked = policy(3);
    assert_eq!(marked.owner, Engine::NovaRocks);
    assert!(marked.runs_on(Engine::NovaRocks) && marked.runs_on(Engine::Trino));
    let reference = policy(5);
    assert_eq!(reference.owner, Engine::Trino);
    assert!(!reference.runs_on(Engine::NovaRocks) && reference.runs_on(Engine::Trino));
}

#[test]
fn reading_modes_write_nothing_and_verify_starts_one_engine() {
    let steps = steps(MIXED);
    for (mode, engine, expected) in [
        (Mode::Verify, None, vec![Engine::NovaRocks]),
        (Mode::Verify, Some(Engine::Trino), vec![Engine::Trino]),
        (Mode::Diff, None, vec![Engine::NovaRocks, Engine::Trino]),
    ] {
        let plan = CasePlan::new(&steps, mode, engine);
        assert_eq!(plan.engines.into_iter().collect::<Vec<_>>(), expected);
        assert!(plan.writable.is_empty());
    }
    let skipped = self::steps("-- @skip_trino=no equivalent command\nSELECT 1;\n");
    let reference = CasePlan::new(&skipped, Mode::Verify, Some(Engine::Trino));
    assert!(reference.engines.is_empty());
    let compared = CasePlan::new(&skipped, Mode::Diff, None);
    assert_eq!(compared.engines, BTreeSet::from([Engine::NovaRocks]));
}

#[test]
fn options_that_would_misstate_the_outcome_are_refused() {
    let check = |arguments: &[&str]| {
        let base = ["novarocks-sql-test"];
        let cli = Cli::try_parse_from(base.iter().chain(arguments)).unwrap();
        validate_invocation(&cli).map_err(|error| error.to_string())
    };
    for accepted in [
        &["--suite", "limit"][..],
        &["--suite", "limit", "--engine", "novarocks"],
        &[
            "--suite",
            "limit",
            "--engine",
            "trino",
            "--reference-url",
            "http://127.0.0.1:1",
        ],
        &["--suite", "limit", "--mode", "record", "--update-expected"],
        &["--suite", "limit", "--mode", "diff"],
        &["--mode", "diff", "--sql", "SELECT 1"],
        &[
            "--suite",
            "limit",
            "--verify-profile",
            "global-runtime-filter-off",
        ],
    ] {
        check(accepted).unwrap();
    }
    for (refused, reason) in [
        (
            &["--suite", "limit", "--mode", "diff", "--engine", "trino"][..],
            "always runs both engines",
        ),
        (
            &["--suite", "limit", "--mode", "diff", "--update-expected"],
            "--update-expected requires --mode record",
        ),
        (&["--sql", "SELECT 1"], "requires --mode diff"),
        (
            &["--suite", "limit", "--reference-url", "http://127.0.0.1:1"],
            "requires an invocation that runs Trino",
        ),
        (
            &[
                "--suite",
                "limit",
                "--engine",
                "trino",
                "--verify-profile",
                "global-runtime-filter-off",
            ],
            "requires a NovaRocks verify",
        ),
        (
            &[
                "--suite",
                "limit",
                "--engine",
                "trino",
                "--target-session-sql",
                "SET SESSION a = 1",
            ],
            "--target-session-sql belongs to an ordinary NovaRocks run",
        ),
        (
            &["--suite", "limit", "--mode", "diff", "--no-verify"],
            "--no-verify belongs to an ordinary NovaRocks run",
        ),
    ] {
        let error = check(refused).unwrap_err();
        assert!(error.contains(reason), "{error}");
    }
}

#[test]
fn native_mysql_actions_never_add_a_policy_engine_or_row_candidate() {
    let native = r#"-- query 1
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["id"],"rows":[]}
SELECT id FROM `orders`;
"#;
    assert_eq!(record(native, None), (vec![], vec![]));
    let source = format!("{native}-- query 2\n-- @only_trino=true\nSELECT 41;");
    let plan = CasePlan::new(&steps(&source), Mode::Diff, None);
    assert_eq!(plan.engines, BTreeSet::from([Engine::Trino]));
    assert_eq!(plan.steps.len(), 1);
    assert_eq!(plan.steps[0].step, 2);
    assert_eq!(record(&source, None), (vec![Engine::Trino], vec![2]));
    let cli = Cli::try_parse_from(["runner", "--suite", "mysql", "--engine", "trino"]).unwrap();
    let plan = CasePlan::new(&steps(native), Mode::Verify, Some(Engine::Trino));
    assert_eq!(plan.engines, BTreeSet::from([Engine::Trino]));
    assert_eq!(case_engines(&cli, Some(&plan)), plan.engines);
}
