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

//! What the observer of a compiled statement learns about rules and steps.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use novarocks_sql::compiler::{
    SessionOptimizerSettings, SqlAuthoredPhysicalPlan, SqlCompileControl, SqlRuleRecord,
    optimizer_rule_names,
};

use crate::fixtures::{compile_table_free, session};

type Records = BTreeMap<String, SqlRuleRecord>;

const STEPS: [&str; 3] = [
    "CostBasedSearch",
    "CommonSubexpressionReuse",
    "RuntimeFilterPushDown",
];

fn compile(
    sql: &str,
    control: &SqlCompileControl,
    adjust: impl FnOnce(&mut SessionOptimizerSettings),
) -> SqlAuthoredPhysicalPlan {
    let mut session = session(Default::default(), true);
    session.optimizer_settings.enable_common_subexpr_reuse = Some(true);
    adjust(&mut session.optimizer_settings);
    compile_table_free(installed![Numeric, Value, Aggregate], sql, session, control)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
}

fn records_with(sql: &str, adjust: impl FnOnce(&mut SessionOptimizerSettings)) -> Records {
    let records = Arc::new(Mutex::new(Records::new()));
    let sink = Arc::clone(&records);
    let control =
        SqlCompileControl::unbounded().with_rule_statistics_observer(Arc::new(move |statistics| {
            let mut records = sink.lock().unwrap();
            for (name, record) in statistics.iter() {
                records.entry(name.into()).or_default().merge(record);
            }
        }));
    compile(sql, &control, adjust);
    let records = records.lock().unwrap().clone();
    for (name, record) in &records {
        assert!(record.applied <= record.checks, "{name}");
        assert!(record.matches <= record.executions, "{name}");
        assert!(record.execution_nanos <= record.check_nanos, "{name}");
        assert_eq!(record.failures, 0, "{name}");
    }
    records
}

fn records(sql: &str) -> Records {
    records_with(sql, |_| {})
}

fn calls_and_changes(records: &Records, name: &str) -> (u64, u64) {
    let record = &records[name];
    (record.checks, record.applied)
}

const THREE_TABLES: &str = "
    SELECT a.ak, b.bk, c.ck
    FROM TABLE(sequence(1, 1000)) AS a(ak)
    JOIN TABLE(sequence(1, 900)) AS b(bk) ON a.ak = b.bk
    JOIN TABLE(sequence(1, 10)) AS c(ck) ON b.bk = c.ck";

#[test]
fn join_reordering_counts_each_run_of_joins_once() {
    let two_tables = "
        SELECT a.ak, b.bk
        FROM TABLE(sequence(1, 1000)) AS a(ak)
        JOIN TABLE(sequence(1, 900)) AS b(bk) ON a.ak = b.bk";
    // With the view as one input there is a second run inside it, and that
    // run has only two inputs.
    let computed_view = "
        SELECT v.k, v.r, c.ck, d.dk
        FROM (SELECT b.bk AS k, coalesce(b.bk, 0) AS r
              FROM TABLE(sequence(1, 1000)) AS a(ak)
              JOIN TABLE(sequence(1, 900)) AS b(bk) ON a.ak = b.bk) v
        JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck
        JOIN TABLE(sequence(1, 20)) AS d(dk) ON v.k = d.dk";
    for (sql, expected) in [
        (THREE_TABLES, (1, 1)),
        (two_tables, (1, 0)),
        (computed_view, (2, 1)),
    ] {
        let records = records(sql);
        assert_eq!(calls_and_changes(&records, "ReorderJoins"), expected);
        let record = &records["ReorderJoins"];
        assert_eq!((record.executions, record.matches), expected);
        assert_eq!(record.execution_nanos, record.check_nanos);
    }
    assert!(!records("SELECT 1").contains_key("ReorderJoins"));
}

#[test]
fn whole_plan_steps_run_once_and_are_not_rules() {
    let records = records(THREE_TABLES);
    for step in STEPS {
        assert_eq!(calls_and_changes(&records, step), (1, 1), "{step}");
        let record = &records[step];
        assert_eq!((record.executions, record.matches), (0, 0), "{step}");
        assert_eq!(record.execution_nanos, 0, "{step}");
        assert_eq!(record.execution_times.quantiles(&[0.5]), None, "{step}");
    }
    let rules = optimizer_rule_names();
    for (name, record) in &records {
        assert_eq!(
            rules.contains(name),
            !STEPS.contains(&name.as_str()),
            "{name}"
        );
        assert_eq!(
            record.execution_times.quantiles(&[0.5]).is_some(),
            record.executions > 0,
            "{name}"
        );
    }
}

#[test]
fn a_disabled_rule_or_step_leaves_no_record() {
    let disabled = [
        "JoinCommutativity",
        "CommonSubexpressionReuse",
        "RuntimeFilterPushDown",
    ];
    let everything = records(THREE_TABLES);
    let records = records_with(THREE_TABLES, |settings| {
        settings.disabled_rules = disabled.map(String::from).to_vec();
    });
    for name in disabled {
        assert!(everything.contains_key(name), "{name}");
        assert!(!records.contains_key(name), "{name}");
    }
    assert!(records.contains_key("CostBasedSearch"));
}

#[test]
fn the_observer_does_not_change_the_plan() {
    let observed = SqlCompileControl::unbounded().with_rule_statistics_observer(Arc::new(|_| {}));
    let observed = compile(THREE_TABLES, &observed, |_| {});
    let plain = compile(THREE_TABLES, &SqlCompileControl::unbounded(), |_| {});
    let (observed, plain) = (observed.plan(), plain.plan());
    assert_eq!(observed.fragments(), plain.fragments());
    assert_eq!(observed.edges(), plain.edges());
    assert_eq!(observed.runtime_filters(), plain.runtime_filters());
    assert_eq!(observed.annotations(), plain.annotations());
}
