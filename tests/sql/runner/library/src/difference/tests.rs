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
use novarocks_test_trino_client::StatementResult;

fn step(sql: &str, directives: &[&str]) -> SqlStep {
    let lines = directives
        .iter()
        .map(|line| format!("-- {line}"))
        .collect::<Vec<_>>();
    let meta_re = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    SqlStep {
        query_number: 1,
        sql: sql.to_owned(),
        meta: parse_meta(&lines, &meta_re).unwrap(),
    }
}

fn completed(ordinal: usize, update: Option<(&str, Option<u64>)>) -> SqlStatementOutcome {
    SqlStatementOutcome {
        ordinal,
        sql: String::new(),
        submission_started: true,
        query_id: Some("q".into()),
        detail: None,
        terminal_at: None,
        completed: true,
        result: Some(StatementResult {
            columns: Vec::new(),
            rows: Vec::new(),
            query_id: "q".into(),
            pages: 1,
            update_type: update.map(|(kind, _)| kind.to_owned()),
            update_count: update.and_then(|(_, count)| count),
            terminal_stats: None,
        }),
        failures: Vec::new(),
    }
}

fn refused(ordinal: usize, name: &str, message: &str) -> SqlStatementOutcome {
    let error = serde_json::from_value(serde_json::json!({
        "message": message, "errorCode": 1, "errorName": name, "errorType": "USER_ERROR",
    }))
    .unwrap();
    failed(
        ordinal,
        SqlExecutionFailure::Client(StatementFailure::Trino(error)),
    )
}

fn failed(ordinal: usize, failure: SqlExecutionFailure) -> SqlStatementOutcome {
    SqlStatementOutcome {
        result: None,
        failures: vec![failure],
        ..completed(ordinal, None)
    }
}

/// Runs both engines through a step until the decision stops them.
fn replay(
    step: &SqlStep,
    effect: Effect,
    target: &[SqlStatementOutcome],
    reference: &[SqlStatementOutcome],
) -> (usize, Next, Vec<(Verdict, Verdict)>) {
    let mut checks = [Engine::NovaRocks, Engine::Trino]
        .map(|engine| ScriptCheck::new(step, engine, target.len()));
    let mut verdicts = Vec::new();
    let mut next = Next::Continue;
    for (target, reference) in target.iter().zip(reference) {
        let pair = (checks[0].check(target), checks[1].check(reference));
        next = next_after(
            effect,
            &[
                Judged {
                    engine: Engine::NovaRocks,
                    facts: target,
                    verdict: &pair.0,
                    refusal_declared: checks[0].declares_refusal(target.ordinal),
                },
                Judged {
                    engine: Engine::Trino,
                    facts: reference,
                    verdict: &pair.1,
                    refusal_declared: checks[1].declares_refusal(reference.ordinal),
                },
            ],
        );
        verdicts.push(pair);
        if next != Next::Continue {
            break;
        }
    }
    (verdicts.len(), next, verdicts)
}

#[test]
fn a_disagreement_stops_the_case_only_when_the_statement_changes_state() {
    let plain = step("SELECT 1; SELECT 2", &[]);
    let target = [refused(0, "NOT_SUPPORTED", "no"), completed(1, None)];
    let reference = [completed(0, None), completed(1, None)];

    let (sent, next, verdicts) = replay(&plain, Effect::ReadOnly, &target, &reference);
    assert_eq!((sent, next), (2, Next::Continue));
    assert!(matches!(verdicts[0].0, Verdict::Contradicts(_)));
    assert_eq!(verdicts[0].1, Verdict::AsWritten);

    let (sent, next, _) = replay(&plain, Effect::ChangesState, &target, &reference);
    assert_eq!(sent, 1);
    assert!(matches!(next, Next::Stop(reason) if reason.contains("novarocks contradicts")));
}

#[test]
fn a_mark_does_not_let_an_unexpected_write_continue() {
    let marked = step(
        "CREATE TABLE t AS SELECT 1 a",
        &[
            "@non_trino=refused here",
            "@expect_trino_error=NOT_SUPPORTED,USER_ERROR",
        ],
    );
    let (_, next, verdicts) = replay(
        &marked,
        Effect::ChangesState,
        &[refused(0, "NOT_SUPPORTED", "no")],
        &[completed(0, None)],
    );
    assert_eq!(verdicts[0].0, Verdict::AsWritten);
    assert!(matches!(next, Next::Stop(reason) if reason.contains("trino contradicts")));
}

#[test]
fn a_declared_refusal_under_another_name_does_not_stop_the_case() {
    let declared = step(
        "DROP TABLE t",
        &["@expect_trino_error=NOT_SUPPORTED,USER_ERROR"],
    );
    let ours = refused(0, "NOT_SUPPORTED", "no");
    let theirs = refused(0, "CATALOG_NOT_FOUND", "none");
    let (_, next, verdicts) = replay(
        &declared,
        Effect::ChangesState,
        std::slice::from_ref(&ours),
        std::slice::from_ref(&theirs),
    );
    assert!(matches!(verdicts[0].1, Verdict::Contradicts(_)));
    assert_eq!(next, Next::EndStep);

    // Without the declaration the script expects the write to happen.
    let plain = step("DROP TABLE t", &[]);
    let (_, next, _) = replay(&plain, Effect::ChangesState, &[ours], &[theirs]);
    assert!(matches!(next, Next::Stop(_)));
}

#[test]
fn both_engines_succeeding_still_contradicts_an_expected_error() {
    let expected = step(
        "SELECT 1",
        &["@expect_trino_error=NOT_SUPPORTED,USER_ERROR"],
    );
    let (_, next, verdicts) = replay(
        &expected,
        Effect::ReadOnly,
        &[completed(0, None)],
        &[completed(0, None)],
    );
    assert_eq!(next, Next::Continue);
    assert!(matches!(
        &verdicts[0],
        (Verdict::Contradicts(_), Verdict::Contradicts(_))
    ));
}

#[test]
fn an_error_is_expected_only_at_its_declared_statement_and_class() {
    let expected = step(
        "SELECT 1; SELECT 2",
        &[
            "@expect_trino_error=DIVISION_BY_ZERO,USER_ERROR,2",
            "@expect_error=ours",
        ],
    );
    let (sent, next, verdicts) = replay(
        &expected,
        Effect::ReadOnly,
        &[
            completed(0, None),
            refused(1, "DIVISION_BY_ZERO", "ours: x"),
        ],
        &[
            completed(0, None),
            refused(1, "DIVISION_BY_ZERO", "their text"),
        ],
    );
    assert_eq!((sent, next), (2, Next::EndStep));
    assert_eq!(verdicts[1], (Verdict::AsWritten, Verdict::AsWritten));

    for wrong in [
        [refused(0, "DIVISION_BY_ZERO", "ours"), completed(1, None)],
        [completed(0, None), refused(1, "NOT_SUPPORTED", "ours")],
        [
            completed(0, None),
            refused(1, "DIVISION_BY_ZERO", "other text"),
        ],
    ] {
        let mut check = ScriptCheck::new(&expected, Engine::NovaRocks, 2);
        let verdicts = wrong
            .iter()
            .map(|facts| check.check(facts))
            .collect::<Vec<_>>();
        assert!(
            verdicts
                .iter()
                .any(|v| matches!(v, Verdict::Contradicts(_))),
            "{verdicts:?}"
        );
    }
}

#[test]
fn novarocks_error_text_asks_the_reference_only_to_refuse() {
    let text = step("SELECT 1", &["@expect_error=only novarocks says this"]);
    let check =
        |engine, facts: &SqlStatementOutcome| ScriptCheck::new(&text, engine, 1).check(facts);
    let other = refused(0, "TYPE_MISMATCH", "trino wording");
    assert_eq!(check(Engine::Trino, &other), Verdict::AsWritten);
    assert!(matches!(
        check(Engine::NovaRocks, &other),
        Verdict::Contradicts(_)
    ));
    assert!(matches!(
        check(Engine::Trino, &completed(0, None)),
        Verdict::Contradicts(_)
    ));
}

#[test]
fn a_declared_count_separates_zero_from_no_count() {
    let zero = step("DELETE FROM t", &["@expect_update_count=0"]);
    let none = step("DELETE FROM t", &["@expect_update_count=NULL"]);
    let check = |step: &SqlStep, count| {
        ScriptCheck::new(step, Engine::Trino, 1).check(&completed(0, Some(("DELETE", count))))
    };
    assert_eq!(check(&zero, Some(0)), Verdict::AsWritten);
    assert_eq!(check(&none, None), Verdict::AsWritten);
    assert!(matches!(check(&zero, None), Verdict::Contradicts(_)));
    assert!(matches!(check(&none, Some(0)), Verdict::Contradicts(_)));
}

#[test]
fn a_missing_answer_stops_even_a_read_and_is_not_an_expected_error() {
    let text = step("SELECT 1", &["@expect_error=timeout"]);
    let (_, next, verdicts) = replay(
        &text,
        Effect::ReadOnly,
        &[failed(
            0,
            SqlExecutionFailure::Client(StatementFailure::Deadline),
        )],
        &[refused(0, "NOT_SUPPORTED", "no")],
    );
    assert!(matches!(verdicts[0].0, Verdict::Unanswered(_)));
    assert!(matches!(next, Next::Stop(reason) if reason.contains("novarocks did not answer")));
}
