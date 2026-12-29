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

//! Observes private candidate state: what one case may write, and when the
//! original file gives way to it.

use super::*;
use crate::difference::{Next, StatementObservation, Verdict};
use crate::session::replay::Effect;
use crate::types::{QueryMeta, SqlStatementOutcome};
use novarocks_test_trino_client::{Column, StatementResult, TrinoValue};
use std::collections::HashMap;

const RUN: &str = "nr_sql_0123456789abcdef0123456789abcdef";

/// A case whose database has its own physical name on each engine.
fn case(steps: Vec<SqlStep>, engine: Engine) -> SqlCase {
    let database = format!("{RUN}_{engine}");
    SqlCase {
        expected_variables: HashMap::from([("case_db".to_owned(), database.clone())]),
        namespace_rewrites: BTreeMap::from([("side".to_owned(), format!("{database}_side"))]),
        auto_db: database,
        source_file: "case.sql".into(),
        case_id: "case".into(),
        steps,
        case_dbs: Vec::new(),
        sequential: false,
    }
}

/// The candidate of a run with these engines, next to the file it may replace.
pub(crate) fn recording(path: &Path, engines: &[Engine], steps: &[SqlStep]) -> Recording {
    let names = |engine| {
        let case = case(steps.to_vec(), engine);
        let database = case.auto_db.clone();
        Names {
            spellings: vec![
                (format!("{database}_side"), "side".into()),
                (database, "${case_db}".into()),
            ],
            case,
            run_id: RUN.into(),
            expected: BTreeMap::new(),
        }
    };
    Recording {
        path: path.to_owned(),
        original: path.exists().then(|| fs::read_to_string(path).unwrap()),
        names: engines
            .iter()
            .map(|engine| (*engine, names(*engine)))
            .collect(),
        writable: steps
            .iter()
            .filter_map(|step| Some((step.query_number, row_owner(&step.sql, &step.meta)?)))
            .filter(|(_, owner)| engines.contains(owner))
            .collect(),
        conversion: None,
        steps: BTreeMap::new(),
        discarded: None,
    }
}

fn step(number: usize, sql: &str) -> SqlStep {
    SqlStep {
        query_number: number,
        sql: sql.into(),
        meta: QueryMeta::default(),
    }
}

fn marked(number: usize, sql: &str) -> SqlStep {
    let mut step = step(number, sql);
    step.meta.non_trino = Some("a known difference".into());
    step
}

fn ran(ordinal: usize, sql: &str, values: &[&str]) -> Side {
    let result = StatementResult {
        columns: vec![Column {
            name: "v".into(),
            type_name: "varchar".into(),
            type_signature: crate::golden::parse_type("varchar").unwrap(),
        }],
        rows: values
            .iter()
            .map(|value| vec![TrinoValue::Text((*value).to_owned())])
            .collect(),
        query_id: "q".into(),
        pages: 1,
        update_type: None,
        update_count: None,
        terminal_stats: None,
    };
    Side::Ran(
        Box::new(SqlStatementOutcome {
            ordinal,
            sql: sql.into(),
            submission_started: true,
            query_id: Some("q".into()),
            detail: None,
            terminal_at: None,
            completed: true,
            result: Some(result),
            failures: Vec::new(),
        }),
        Verdict::AsWritten,
    )
}

/// One relation from each engine for every statement of the step.
fn observed(step: &SqlStep, novarocks: &[&[&str]], trino: &[&[&str]]) -> StepObservation {
    let statements = step.sql.split("; ").enumerate().map(|(ordinal, sql)| {
        let side = |values: &[&[&str]]| match values.get(ordinal) {
            Some(values) => ran(ordinal, sql, values),
            None => Side::NotRun("the engine takes no part".into()),
        };
        StatementObservation {
            ordinal,
            original: sql.into(),
            effect: Effect::ReadOnly,
            reference_sql: None,
            omissions: Vec::new(),
            target: side(novarocks),
            reference: side(trino),
        }
    });
    StepObservation {
        statements: statements.collect(),
        reference_absence: None,
        next: Next::Continue,
    }
}

struct Directory(tempfile::TempDir);

impl Directory {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn holding(text: &str) -> Self {
        let directory = Self::new();
        fs::write(directory.file(), text).unwrap();
        directory
    }

    fn file(&self) -> PathBuf {
        self.0.path().join("case.result")
    }

    fn text(&self) -> String {
        fs::read_to_string(self.file()).unwrap()
    }

    /// Everything in the directory, so a left candidate cannot go unnoticed.
    fn names(&self) -> Vec<String> {
        fs::read_dir(self.0.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }
}

const BOTH: [Engine; 2] = [Engine::NovaRocks, Engine::Trino];

#[test]
fn a_first_recording_takes_each_step_from_the_engine_that_owns_it() {
    let directory = Directory::new();
    let steps = [step(1, "SELECT a"), marked(2, "SELECT b")];
    let mut recording = recording(&directory.file(), &BOTH, &steps);
    for step in &steps {
        let observation = observed(step, &[&["novarocks"]], &[&["trino"]]);
        recording.accept(step, &observation).unwrap();
    }
    assert_eq!(
        recording.publish().unwrap(),
        Publication::Written {
            path: directory.file(),
            steps: vec![1, 2],
            created: true,
        }
    );
    assert_eq!(
        directory.text(),
        "-- query 1\n-- types\tvarchar\nv\ntrino\n\n-- query 2\n-- types\tvarchar\nv\nnovarocks\n"
    );
    assert_eq!(directory.names(), ["case.result"]);
}

#[test]
fn a_selected_source_replaces_all_its_blocks_and_no_byte_of_the_others() {
    let kept = "-- query 2\n-- types\tvarchar\nv\n${case_db}.kept\n";
    let last = "-- query 9\n-- legacy\nv\nkept by hand\n";
    let directory = Directory::holding(&format!(
        "-- query 1\n-- types\tvarchar\nv\nold\n\n{kept}\n{last}"
    ));
    let steps = [step(1, "SELECT a; SELECT b"), marked(2, "SELECT c")];
    let mut recording = recording(&directory.file(), &[Engine::Trino], &steps);
    for step in &steps {
        let observation = observed(step, &[], &[&["first"], &["second", "third"]]);
        recording.accept(step, &observation).unwrap();
    }
    recording.publish().unwrap();
    assert_eq!(
        directory.text(),
        format!(
            "-- query 1\n-- types\tvarchar\nv\nfirst\n-- types\tvarchar\nv\nsecond\nthird\n\n{kept}\n{last}"
        )
    );
}

#[test]
fn physical_names_become_what_the_script_calls_them() {
    let directory = Directory::new();
    let steps = [step(1, "SELECT a"), marked(2, "SELECT b")];
    let mut recording = recording(&directory.file(), &BOTH, &steps);
    let trino = format!("{RUN}_trino.t and {RUN}_trino");
    let novarocks = format!("TABLE: {RUN}_novarocks.t");
    for step in &steps {
        let observation = observed(step, &[&[&novarocks]], &[&[&trino]]);
        recording.accept(step, &observation).unwrap();
    }
    recording.publish().unwrap();
    assert_eq!(
        directory.text(),
        "-- query 1\n-- types\tvarchar\nv\n${case_db}.t and ${case_db}\n\n\
         -- query 2\n-- types\tvarchar\nv\nTABLE: ${case_db}.t\n"
    );
}

#[test]
fn a_name_the_file_cannot_express_is_never_written() {
    // An unknown name of this run, and a rewritten name in a column that the
    // next verification would not rewrite back.
    for value in [format!("{RUN}_other.t"), format!("{RUN}_trino_side")] {
        let directory = Directory::holding("");
        let steps = [step(1, "SELECT a")];
        let mut recording = recording(&directory.file(), &[Engine::Trino], &steps);
        let accepted = recording.accept(&steps[0], &observed(&steps[0], &[], &[&[&value]]));
        assert!(accepted.and_then(|()| recording.publish()).is_err());
        assert_eq!(directory.text(), "");
        assert_eq!(directory.names(), ["case.result"]);
    }
}

#[test]
fn an_incomplete_candidate_leaves_the_original_alone() {
    let original = "-- query 1\n-- types\tvarchar\nv\nold\n";
    let steps = [step(1, "SELECT a"), step(2, "SELECT b")];
    let first = observed(&steps[0], &[], &[&["new"]]);

    let directory = Directory::holding(original);
    let mut missing = recording(&directory.file(), &[Engine::Trino], &steps);
    missing.accept(&steps[0], &first).unwrap();
    let error = missing.publish().unwrap_err().to_string();
    assert_eq!(error, "step 2 has no rows from trino");
    assert_eq!(directory.text(), original);

    let mut discarded = recording(&directory.file(), &[Engine::Trino], &steps);
    discarded.accept(&steps[0], &first).unwrap();
    discarded.discard("step 2: refused");
    discarded.discard("a later reason");
    let error = discarded.publish().unwrap_err().to_string();
    assert_eq!(error, "step 2: refused");
    assert_eq!(directory.text(), original);
    assert_eq!(directory.names(), ["case.result"]);
}

#[test]
fn a_source_that_did_not_run_has_no_rows_to_offer() {
    let steps = [step(1, "SELECT a")];
    let directory = Directory::new();
    let mut recording = recording(&directory.file(), &BOTH, &steps);
    let error = recording
        .accept(&steps[0], &observed(&steps[0], &[&["novarocks"]], &[]))
        .unwrap_err();
    assert!(error.to_string().contains("trino owns the rows"), "{error}");
}

#[test]
fn an_unchanged_answer_does_not_touch_the_file() {
    let original = "-- query 1\n-- types\tvarchar\nv\nsame\n";
    let directory = Directory::holding(original);
    let steps = [step(1, "SELECT a")];
    let mut recording = recording(&directory.file(), &[Engine::Trino], &steps);
    recording
        .accept(&steps[0], &observed(&steps[0], &[], &[&["same"]]))
        .unwrap();
    assert_eq!(
        recording.publish().unwrap(),
        Publication::Unchanged {
            path: directory.file()
        }
    );
    assert_eq!(directory.text(), original);
}

#[test]
fn a_mysql_read_does_not_own_an_engine_golden_section() {
    let directory = Directory::new();
    let mut read = step(1, "SELECT id FROM `receipt`");
    read.meta.mysql_native = Some(crate::types::MySqlNative::Read {
        db: crate::types::MySqlDatabase::Case,
        columns: vec!["id".into()],
        rows: vec![vec!["41".into()]],
    });
    let steps = [read, step(2, "SELECT id FROM receipt")];
    let mut candidate = recording(&directory.file(), &[Engine::Trino], &steps);
    assert_eq!(candidate.writable, BTreeMap::from([(2, Engine::Trino)]));
    candidate
        .accept(&steps[1], &observed(&steps[1], &[], &[&["41"]]))
        .unwrap();
    candidate.publish().unwrap();
    assert_eq!(directory.text(), "-- query 2\n-- types\tvarchar\nv\n41\n");
}
