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
use crate::parser::parse_meta;
use crate::types::SqlExecutionFailure;
use Reply::{Command, Refused, Rows, Silent};
use novarocks_test_trino_client::{Column, StatementFailure, StatementResult, TrinoValue};
use std::collections::HashMap;

#[test]
fn only_unbounded_reference_varchar_accepts_a_bare_signature() {
    let bare = novarocks_test_trino_client::TypeSignature::simple("varchar");
    let bounded = crate::golden::parse_type("varchar(5)").unwrap();
    let column = |name: &str, type_signature| Column {
        name: "value".into(),
        type_name: name.into(),
        type_signature,
    };
    let mut columns = [
        column("varchar", bare.clone()),
        column("varchar(5)", bare.clone()),
        column("varchar", bounded.clone()),
        column(
            "varchar",
            novarocks_test_trino_client::TypeSignature::simple("bigint"),
        ),
    ];
    align_reference_columns(&mut columns);
    assert_eq!(
        columns[0].type_signature,
        crate::golden::parse_type("varchar").unwrap()
    );
    assert_eq!(columns[1].type_signature, bare);
    assert_eq!(columns[2].type_signature, bounded);
    assert_eq!(columns[3].type_signature.raw_type, "bigint");
}

#[derive(Clone)]
enum Reply {
    Rows(Vec<i64>),
    Command(&'static str),
    Refused(&'static str),
    Silent,
}

/// Scripted answers, found by a part of the statement's text.
type Replies = Vec<(&'static str, Reply)>;

fn reply_to<'a>(replies: &'a Replies, sql: &str) -> &'a Reply {
    replies
        .iter()
        .find(|(text, _)| sql.contains(text))
        .map(|(_, reply)| reply)
        .unwrap_or_else(|| panic!("no scripted answer for {sql}"))
}

fn outcome(ordinal: usize, sql: &str, reply: &Reply) -> SqlStatementOutcome {
    let empty = StatementResult {
        columns: Vec::new(),
        rows: Vec::new(),
        query_id: "q".into(),
        pages: 1,
        update_type: None,
        update_count: None,
        terminal_stats: None,
    };
    let answered = match reply {
        Rows(values) => Ok(StatementResult {
            columns: vec![Column {
                name: "n".into(),
                type_name: "bigint".into(),
                type_signature: serde_json::from_str(r#"{"rawType":"bigint"}"#).unwrap(),
            }],
            rows: values
                .iter()
                .map(|value| vec![TrinoValue::Integer(*value)])
                .collect(),
            ..empty
        }),
        Command(kind) => Ok(StatementResult {
            update_type: Some((*kind).to_owned()),
            ..empty
        }),
        Refused(name) => Err(StatementFailure::Trino(
            serde_json::from_value(serde_json::json!({
                "message": "text of one engine", "errorCode": 1,
                "errorName": name, "errorType": "USER_ERROR",
            }))
            .unwrap(),
        )),
        Silent => Err(StatementFailure::Deadline),
    };
    let (result, failures) = match answered {
        Ok(result) => (Some(result), Vec::new()),
        Err(failure) => (None, vec![SqlExecutionFailure::Client(failure)]),
    };
    SqlStatementOutcome {
        ordinal,
        sql: sql.to_owned(),
        submission_started: true,
        query_id: Some("q".into()),
        detail: None,
        terminal_at: None,
        completed: true,
        result,
        failures,
    }
}

struct Reference {
    sent: Arc<Mutex<Vec<String>>>,
    replies: Replies,
}

impl StatementRunner for Reference {
    fn enter_step(&mut self, database: Option<&str>) -> Result<()> {
        if let Some(database) = database {
            lock(&self.sent).push(format!("trino: enter {database}"));
        }
        Ok(())
    }

    fn run(&mut self, ordinal: usize, sql: &str, _: bool) -> SqlStatementOutcome {
        lock(&self.sent).push(format!("trino: {sql}"));
        outcome(ordinal, sql, reply_to(&self.replies, sql))
    }
}

/// One case whose engines answer from a script, with the order they were asked.
struct Run {
    sent: Arc<Mutex<Vec<String>>>,
    target: Replies,
    replay: CaseReplay,
    evidence: CaseEvidence,
    log: String,
    expectation: Option<BTreeMap<usize, ResultSet>>,
    records: bool,
}

impl Run {
    fn new(target: &[(&'static str, Reply)], reference: &[(&'static str, Reply)]) -> Self {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let mut replay = CaseReplay::new(true, None);
        replay.runner = Some(Arc::new(Mutex::new(Reference {
            sent: Arc::clone(&sent),
            replies: reference.to_vec(),
        })));
        Self {
            sent,
            target: target.to_vec(),
            replay,
            evidence: CaseEvidence::default(),
            log: String::new(),
            expectation: None,
            records: false,
        }
    }

    /// Records these steps from both engines into `path`.
    fn recording(mut self, path: &std::path::Path, steps: &[SqlStep]) -> Self {
        let engines = [Engine::NovaRocks, Engine::Trino];
        let recording = crate::recording::tests::recording(path, &engines, steps);
        self.replay = self.replay.recording(Some(recording));
        self.records = true;
        self
    }

    fn publish(&mut self, case_failed: bool) -> bool {
        self.replay
            .publish(case_failed, &mut self.evidence, &mut self.log)
    }

    fn recorded(self, steps: &[(usize, i64)]) -> Self {
        let text = steps
            .iter()
            .map(|(step, value)| format!("-- query {step}\n-- types\tbigint\nn\n{value}\n"))
            .collect::<Vec<_>>()
            .join("\n");
        self.recorded_text(&text)
    }

    fn recorded_text(mut self, text: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("case.result");
        std::fs::write(&path, text).unwrap();
        self.expectation = Some(
            crate::results::load_expected_results_with_variables(&path, &HashMap::new()).unwrap(),
        );
        self
    }

    /// The target's session: one statement, then the gate, until it says no.
    fn attempt(&mut self, step: &SqlStep) {
        let gate = self.replay.gate().unwrap();
        let expected_error = step.meta.expect_trino_error.as_ref();
        for (ordinal, sql) in split_trino_step_sql(&step.sql, expected_error)
            .unwrap()
            .into_iter()
            .enumerate()
        {
            lock(&self.sent).push(format!("novarocks: {sql}"));
            let facts = outcome(ordinal, &sql, reply_to(&self.target, &sql));
            if !lock(&gate).after_statement(&facts) {
                break;
            }
        }
    }

    fn step(&mut self, step: &SqlStep) -> StepReport {
        self.replay.begin_step(step, step).unwrap();
        if !StepPolicy::from_meta(&step.meta).runs_on(Engine::NovaRocks) {
            self.replay.run_without_target();
        } else if !crate::shell::is_shell_step(&step.sql) {
            self.attempt(step);
        }
        self.finish(step)
    }

    fn finish(&mut self, step: &SqlStep) -> StepReport {
        let case = SqlCase {
            expected_variables: HashMap::new(),
            namespace_rewrites: BTreeMap::new(),
            auto_db: "db".into(),
            source_file: "case.sql".into(),
            case_id: "case".into(),
            steps: vec![step.clone()],
            case_dbs: Vec::new(),
            sequential: false,
        };
        let inputs = CaseInputs {
            case: &case,
            expectation: match &self.expectation {
                _ if self.records => CaseExpectation::Recording,
                Some(sections) => CaseExpectation::Recorded(sections.clone()),
                None => CaseExpectation::Unavailable("no such file".into()),
            },
            order_sensitive_default: false,
            float_epsilon_default: None,
            reference_names: None,
        };
        self.replay
            .finish_step(&inputs, &mut self.evidence, &mut self.log)
            .unwrap()
    }

    fn sent(&self) -> Vec<String> {
        lock(&self.sent).clone()
    }
}

fn step(number: usize, directives: &[&str], sql: &str) -> SqlStep {
    let lines = directives
        .iter()
        .map(|line| format!("-- {line}"))
        .collect::<Vec<_>>();
    let meta_re = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    SqlStep {
        query_number: number,
        sql: sql.to_owned(),
        meta: parse_meta(&lines, &meta_re).unwrap(),
    }
}

const READ: &str = "SELECT n FROM t";

#[test]
fn each_statement_runs_on_both_engines_before_the_next_one_starts() {
    let same = [
        ("CREATE", Command("CREATE TABLE")),
        ("SELECT", Rows(vec![1])),
    ];
    let mut run = Run::new(&same, &same).recorded(&[(1, 1)]);
    let report = run.step(&step(1, &[], "CREATE TABLE t (n bigint); SELECT n FROM t"));
    assert_eq!(
        run.sent(),
        [
            "novarocks: CREATE TABLE t (n bigint)",
            "trino: CREATE TABLE t (n bigint)",
            "novarocks: SELECT n FROM t",
            "trino: SELECT n FROM t",
        ]
    );
    assert_eq!(report.outcome, StepOutcome::Agrees);
}

#[test]
fn both_sessions_apply_the_same_task_width_before_reading() {
    let same = [
        ("SET SESSION", Command("SET SESSION")),
        ("SELECT", Rows(vec![1])),
        ("RESET SESSION", Command("RESET SESSION")),
    ];
    let mut run = Run::new(&same, &same).recorded(&[(1, 1)]);
    let report = run.step(&step(
        1,
        &[],
        "SET SESSION task_concurrency = 4; SELECT 1; RESET SESSION task_concurrency",
    ));
    assert_eq!(report.outcome, StepOutcome::Agrees);
    assert_eq!(
        run.sent(),
        [
            "novarocks: SET SESSION task_concurrency = 4",
            "trino: SET SESSION task_concurrency = 4",
            "novarocks: SELECT 1",
            "trino: SELECT 1",
            "novarocks: RESET SESSION task_concurrency",
            "trino: RESET SESSION task_concurrency",
        ]
    );
}

#[test]
fn the_reference_selects_and_reads_its_own_database() {
    let same = [("SELECT", Rows(vec![1]))];
    let mut run = Run::new(&same, &same);
    let ours = step(1, &["@db=ours"], "SELECT n FROM ours.t");
    let theirs = step(1, &["@db=theirs"], "SELECT n FROM theirs.t");
    run.replay.begin_step(&ours, &theirs).unwrap();
    run.attempt(&ours);
    let report = run.finish(&ours);
    assert_eq!(
        run.sent(),
        [
            "trino: enter theirs",
            "novarocks: SELECT n FROM ours.t",
            "trino: SELECT n FROM theirs.t",
        ]
    );
    let statement = &report.statements[0];
    assert_eq!(statement.sql, "SELECT n FROM ours.t");
    assert_eq!(
        statement.reference_sql.as_deref(),
        Some("SELECT n FROM theirs.t")
    );
}

#[test]
fn recorded_blocks_stay_with_their_statements_when_one_engine_refuses_some() {
    let answers = [("SELECT 1", Rows(vec![1])), ("SELECT 2", Rows(vec![2]))];
    let refuses_first = [
        ("SELECT 1", Refused("NOT_SUPPORTED")),
        ("SELECT 2", Rows(vec![2])),
    ];
    let text = "-- query 1\n-- types\tbigint\nn\n1\n-- types\tbigint\nn\n2\n";
    for (target, reference) in [(&answers, &refuses_first), (&refuses_first, &answers)] {
        let mut run = Run::new(target, reference).recorded_text(text);
        let report = run.step(&step(1, &[], "SELECT 1; SELECT 2"));
        assert_eq!(report.expectation_gap, None);
        assert_eq!(report.outcome, StepOutcome::Different);
        assert_eq!(run.sent().len(), 4);
        let second = serde_json::to_value(&report.statements[1]).unwrap();
        for relation in [
            "target_to_expectation",
            "reference_to_expectation",
            "target_to_reference",
        ] {
            assert_eq!(second[relation]["relation"], "equal", "{relation}");
        }
    }
}

#[test]
fn a_section_without_blocks_expects_no_relation() {
    let commands = [("CREATE", Command("CREATE TABLE"))];
    let mut run = Run::new(&commands, &commands).recorded_text("-- query 1\n");
    let report = run.step(&step(1, &[], "CREATE TABLE t (n bigint)"));
    assert_eq!(report.outcome, StepOutcome::Agrees);

    let rows = [("SELECT", Rows(vec![1]))];
    let mut run = Run::new(&rows, &rows).recorded_text("-- query 1\n");
    let report = run.step(&step(1, &[], READ));
    assert_eq!(report.outcome, StepOutcome::ExpectationMissing);
}

#[test]
fn a_read_difference_is_reported_and_later_steps_stay_comparable() {
    let mut run = Run::new(
        &[("SELECT 1", Rows(vec![1])), ("SELECT 2", Rows(vec![2]))],
        &[
            ("SELECT 1", Refused("NOT_SUPPORTED")),
            ("SELECT 2", Rows(vec![2])),
        ],
    )
    .recorded(&[(1, 1), (2, 2)]);
    let first = run.step(&step(1, &[], "SELECT 1"));
    assert_eq!(first.outcome, StepOutcome::Different);
    assert_eq!(run.replay.stopped(), None);
    let second = run.step(&step(2, &[], "SELECT 2"));
    assert_eq!(second.outcome, StepOutcome::Agrees);
}

#[test]
fn a_state_difference_stops_the_case_and_leaves_each_engine_its_own_cleanup() {
    let mut run = Run::new(
        &[
            ("CREATE", Command("CREATE TABLE")),
            ("DROP", Command("DROP TABLE")),
        ],
        &[
            ("CREATE", Refused("NOT_SUPPORTED")),
            ("DROP", Refused("TABLE_NOT_FOUND")),
        ],
    );
    let report = run.step(&step(1, &[], "CREATE TABLE t (n bigint); SELECT n FROM t"));
    assert_eq!(report.outcome, StepOutcome::Different);
    assert!(run.replay.stopped().unwrap().starts_with("step 1: "));

    // The refused drop is no second difference, and both engines were asked.
    let cleanup = run.step(&step(2, &["@cleanup=true"], "DROP TABLE t"));
    assert_eq!(cleanup.outcome, StepOutcome::NotComparable);
    assert_eq!(
        run.sent(),
        [
            "novarocks: CREATE TABLE t (n bigint)",
            "trino: CREATE TABLE t (n bigint)",
            "novarocks: DROP TABLE t",
            "trino: DROP TABLE t",
        ]
    );
}

#[test]
fn a_repeated_step_asks_the_reference_once() {
    let mut run =
        Run::new(&[("SELECT", Rows(vec![0]))], &[("SELECT", Rows(vec![1]))]).recorded(&[(1, 1)]);
    let polled = step(1, &["@retry_count=3"], READ);
    run.replay.begin_step(&polled, &polled).unwrap();
    assert!(run.replay.may_repeat());
    run.attempt(&polled);
    run.target = vec![("SELECT", Rows(vec![1]))];
    run.attempt(&polled);
    assert_eq!(run.finish(&polled).outcome, StepOutcome::Agrees);
    assert_eq!(
        run.sent(),
        [
            "novarocks: SELECT n FROM t",
            "trino: SELECT n FROM t",
            "novarocks: SELECT n FROM t",
        ]
    );

    let writes = step(2, &[], "INSERT INTO t VALUES 1");
    run.replay.begin_step(&writes, &writes).unwrap();
    assert!(!run.replay.may_repeat());
}

#[test]
fn a_target_without_an_answer_keeps_the_reference_from_running_ahead() {
    let mut run = Run::new(&[("INSERT", Silent)], &[]);
    let report = run.step(&step(1, &[], "INSERT INTO t VALUES 1"));
    assert_eq!(report.outcome, StepOutcome::Fault);
    assert_eq!(run.sent(), ["novarocks: INSERT INTO t VALUES 1"]);
    assert!(run.replay.stopped().is_some());
}

#[test]
fn state_only_the_target_received_makes_later_steps_not_comparable() {
    let same = [("SELECT", Rows(vec![1])), ("CALL", Command("CALL"))];
    let mut run = Run::new(&same, &same).recorded(&[(2, 1)]);
    run.step(&step(1, &[], "shell: true"));
    let later = run.step(&step(2, &[], READ));
    assert_eq!(later.outcome, StepOutcome::NotComparable);
    assert_eq!(run.sent(), ["novarocks: SELECT n FROM t"]);

    // An author who provides the equivalent keeps the comparison.
    let mut run = Run::new(&same, &same).recorded(&[(3, 1)]);
    run.step(&step(1, &["@skip_trino=shell import"], "shell: true"));
    run.step(&step(2, &["@only_trino=true"], "CALL prepare()"));
    let later = run.step(&step(3, &[], READ));
    assert_eq!(later.outcome, StepOutcome::Agrees);
}

#[test]
fn a_mark_explains_a_difference_and_not_a_regression() {
    let marked = step(1, &["@non_trino=wider type"], READ);
    let judge = |target: i64, reference: i64| {
        Run::new(
            &[("SELECT", Rows(vec![target]))],
            &[("SELECT", Rows(vec![reference]))],
        )
        .recorded(&[(1, 1)])
        .step(&marked)
        .outcome
    };
    assert_eq!(judge(1, 2), StepOutcome::MarkedDifference);
    assert_eq!(judge(1, 1), StepOutcome::MarkAgrees);
    assert_eq!(judge(3, 2), StepOutcome::Different);
    assert_eq!(judge(2, 2), StepOutcome::Different);
}

#[test]
fn a_missing_file_is_a_gap_that_keeps_the_direct_comparison() {
    let same = [("SELECT", Rows(vec![1]))];
    let report = Run::new(&same, &same).step(&step(1, &[], READ));
    assert_eq!(report.outcome, StepOutcome::ExpectationMissing);
    let relation = serde_json::to_value(&report.statements[0].target_to_reference).unwrap();
    assert_eq!(relation["relation"], "equal");

    // A step that asserts nothing about its rows owes no file.
    let unchecked = step(1, &["@skip_result_check=true"], READ);
    let report = Run::new(&same, &[("SELECT", Rows(vec![9]))]).step(&unchecked);
    assert_eq!(report.outcome, StepOutcome::NoAssertion);
}

#[test]
fn novarocks_error_text_is_compared_by_refusal_and_the_reference_error_is_shown() {
    let mut run = Run::new(
        &[("SELECT", Refused("NOT_SUPPORTED"))],
        &[("SELECT", Refused("TYPE_MISMATCH"))],
    );
    let report = run.step(&step(1, &["@expect_error=text of one engine"], READ));
    assert_eq!(report.outcome, StepOutcome::Agrees);
    assert!(run.log.contains("TYPE_MISMATCH,USER_ERROR"), "{}", run.log);
}

#[test]
fn a_step_enters_the_summary_and_the_evidence_once() {
    let same = [("SELECT", Rows(vec![1]))];
    let mut run = Run::new(&same, &same).recorded(&[(1, 1), (2, 7)]);
    run.step(&step(1, &[], READ));
    run.step(&step(2, &[], READ));
    assert_eq!(run.replay.summary(), "agrees=1, different=1");
    let comparisons = run
        .evidence
        .diagnostics
        .iter()
        .filter(|entry| entry["kind"] == "step_comparison")
        .count();
    assert_eq!(comparisons, 2);
    // Both engines miss the recorded value. That is still one failed check.
    let outcomes = run
        .evidence
        .executed
        .iter()
        .map(|row| (row["step"].as_u64(), row["outcome"].as_str()))
        .collect::<Vec<_>>();
    assert_eq!(outcomes, [(Some(1), Some("pass")), (Some(2), Some("fail"))]);
    run.evidence.finish_execution(true);
    let failure = run.evidence.failure.unwrap();
    assert_eq!(failure["statement_index"], 2);
    assert!(failure.get("additional_failures").is_none());
}

#[test]
fn a_recording_passes_over_a_read_that_only_the_other_engine_answers_differently() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("case.result");
    let steps = [
        step(
            1,
            &[
                "@non_trino=refused here",
                "@expect_trino_error=NOT_SUPPORTED,USER_ERROR",
            ],
            "SELECT 1",
        ),
        step(2, &[], "SELECT 2"),
        step(3, &["@non_trino=wider sum"], "SELECT 3"),
    ];
    let mut run = Run::new(
        &[
            ("SELECT 1", Refused("NOT_SUPPORTED")),
            ("SELECT 2", Refused("NOT_SUPPORTED")),
            ("SELECT 3", Rows(vec![3])),
        ],
        &[
            ("SELECT 1", Rows(vec![1])),
            ("SELECT 2", Rows(vec![2])),
            ("SELECT 3", Rows(vec![30])),
        ],
    )
    .recording(&path, &steps);
    for step in &steps {
        assert!(!run.step(step).failed, "{}", run.log);
    }
    assert!(run.publish(false), "{}", run.log);
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "-- query 2\n-- types\tbigint\nn\n2\n\n-- query 3\n-- types\tbigint\nn\n3\n"
    );
    assert_eq!(run.sent().len(), 6, "each engine answers each step once");
}

#[test]
fn a_recording_reports_every_refusal_of_its_source_and_writes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("case.result");
    std::fs::write(&path, "").unwrap();
    let steps = [
        step(1, &[], "SELECT 1"),
        step(2, &[], "SELECT 2"),
        step(3, &[], "SELECT 3"),
    ];
    let answers = [("SELECT", Rows(vec![1]))];
    let refusals = [
        ("SELECT 2", Rows(vec![1])),
        ("SELECT", Refused("SYNTAX_ERROR")),
    ];
    let mut run = Run::new(&answers, &refusals).recording(&path, &steps);
    let failed = steps.each_ref().map(|step| run.step(step).failed);
    assert_eq!(failed, [true, false, true]);
    assert_eq!(run.replay.stopped(), None);
    assert!(!run.publish(true));
    assert!(
        run.log.contains("nothing recorded: step 1: "),
        "{}",
        run.log
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
}

#[test]
fn a_recording_stops_where_either_engine_changes_state_against_the_script() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("case.result");
    std::fs::write(&path, "").unwrap();
    let created = Command("CREATE TABLE");
    let refused = Refused("NOT_SUPPORTED");
    for (target, reference) in [(refused.clone(), created.clone()), (created, refused)] {
        let steps = [
            step(
                1,
                &[
                    "@non_trino=refused here",
                    "@expect_trino_error=NOT_SUPPORTED,USER_ERROR",
                ],
                "CREATE TABLE t (n bigint)",
            ),
            step(2, &[], READ),
        ];
        let mut run =
            Run::new(&[("CREATE", target)], &[("CREATE", reference)]).recording(&path, &steps);
        // The mark explains the difference and does not excuse the state.
        assert!(run.step(&steps[0]).failed);
        assert!(run.replay.stopped().unwrap().starts_with("step 1: "));
        assert!(!run.publish(true));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
    }
}

#[test]
fn reference_mysql_readback_runs_after_an_expected_refusal_and_gates_publication() {
    use crate::types::{MySqlDatabase, MySqlNative};

    let mut setup = step(
        1,
        &[],
        "SET sql_mode=''; CREATE TABLE `t` (n BIGINT UNSIGNED);",
    );
    setup.meta.mysql_native = Some(MySqlNative::Prepare);
    let mut read = step(4, &[], "SELECT n FROM `t`;");
    read.meta.mysql_native = Some(MySqlNative::Read {
        db: MySqlDatabase::Case,
        columns: vec!["n".into()],
        rows: Vec::new(),
    });
    let case = SqlCase {
        expected_variables: HashMap::new(),
        namespace_rewrites: BTreeMap::new(),
        auto_db: "db".into(),
        source_file: "case.sql".into(),
        case_id: "case".into(),
        case_dbs: Vec::new(),
        sequential: false,
        steps: vec![
            setup,
            step(2, &[], READ),
            step(
                3,
                &["@expect_trino_error=NOT_SUPPORTED,USER_ERROR"],
                "INSERT INTO t VALUES 41",
            ),
            read,
            step(5, &["@skip_result_check=true"], "SELECT 42"),
        ],
    };
    let inputs = CaseInputs {
        case: &case,
        expectation: CaseExpectation::Recording,
        order_sensitive_default: false,
        float_epsilon_default: None,
        reference_names: None,
    };
    for mismatch in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("case.result");
        let original = "-- query 2\n-- types\tbigint\nn\n0\n";
        std::fs::write(&path, original).unwrap();
        let mut run = Run::new(
            &[],
            &[
                (READ, Rows(vec![41])),
                ("INSERT", Refused("NOT_SUPPORTED")),
                ("SELECT 42", Rows(vec![42])),
            ],
        );
        run.replay.with_target = false;
        let recording = crate::recording::tests::recording(&path, &[Engine::Trino], &case.steps);
        let failed = run_reference_steps(
            run.replay.recording(Some(recording)),
            &inputs,
            &mut run.evidence,
            &mut run.log,
            || false,
            Some(|engine, step: &SqlStep| {
                assert_eq!(engine, Engine::Trino);
                lock(&run.sent).push(format!("mysql: {}", step.query_number));
                ensure!(!mismatch || step.query_number != 4, "unexpected row");
                Ok(())
            }),
        );
        assert_eq!(failed, mismatch, "{}", run.log);
        let mut expected = vec![
            "mysql: 1",
            "trino: SELECT n FROM t",
            "trino: INSERT INTO t VALUES 41",
            "mysql: 4",
        ];
        if !mismatch {
            expected.push("trino: SELECT 42");
        }
        assert_eq!(*lock(&run.sent), expected);
        let comparisons = run
            .evidence
            .diagnostics
            .iter()
            .filter(|record| record["kind"] == "step_comparison")
            .map(|record| record["step"].as_u64().unwrap())
            .collect::<Vec<_>>();
        if mismatch {
            assert_eq!(comparisons, vec![2, 3]);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        } else {
            assert_eq!(comparisons, vec![2, 3, 5]);
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                "-- query 2\n-- types\tbigint\nn\n41\n"
            );
        }
    }

    // Cancellation between the native setup and the first query blocks all SQL.
    let cancelled = std::cell::Cell::new(false);
    let mut run = Run::new(&[], &[]);
    run.replay.with_target = false;
    assert!(run_reference_steps(
        run.replay,
        &inputs,
        &mut run.evidence,
        &mut run.log,
        || cancelled.get(),
        Some(|_, step: &SqlStep| {
            assert_eq!(step.query_number, 1);
            cancelled.set(true);
            Ok(())
        }),
    ));
    assert!(cancelled.get() && lock(&run.sent).is_empty());

    // A failed single-side verification also stops before any later writes.
    let mut run = Run::new(&[], &[(READ, Rows(vec![41]))]).recorded(&[(2, 0)]);
    run.replay.with_target = false;
    let verify = CaseInputs {
        expectation: CaseExpectation::Recorded(run.expectation.take().unwrap()),
        ..inputs
    };
    assert!(run_reference_steps(
        run.replay,
        &verify,
        &mut run.evidence,
        &mut run.log,
        || false,
        Some(|_, step: &SqlStep| {
            assert_eq!(step.query_number, 1);
            Ok(())
        }),
    ));
    assert_eq!(*lock(&run.sent), ["trino: SELECT n FROM t"]);
}
