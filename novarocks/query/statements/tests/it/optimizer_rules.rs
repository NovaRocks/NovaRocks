// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not //! What this process adds up about the rules of its statements.

use super::fixtures::{active_client_statement, governed_control, table_free_sql_with};
use novarocks_query::session_control::QueryControlService;
use novarocks_sql::compiler::{SqlCompileControl, SqlRuleRecord, optimizer_rule_names};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn totals(service: &QueryControlService) -> BTreeMap<String, SqlRuleRecord> {
    let totals = service.optimizer_rule_totals().unwrap().snapshot();
    totals
        .into_iter()
        .map(|(name, record)| (name.into(), record))
        .collect()
}

fn counts(record: &SqlRuleRecord) -> [u64; 7] {
    [
        record.checks,
        record.applied,
        record.check_nanos,
        record.executions,
        record.matches,
        record.execution_nanos,
        record.failures,
    ]
}

#[test]
fn every_rule_has_an_entry_before_the_first_statement() {
    let (_, service, _) = governed_control();
    let totals = totals(&service);
    assert!(totals.keys().eq(&std::collections::BTreeSet::from_iter(
        optimizer_rule_names()
    )));
    for (name, record) in &totals {
        assert_eq!(counts(record), [0; 7], "{name}");
        assert_eq!(record.execution_times.quantiles(&[0.5]), None, "{name}");
    }
}

#[tokio::test]
async fn concurrent_planning_and_reading_lose_nothing() {
    let (_, service, workload) = governed_control();
    let (_registration, _lease, statement) = active_client_statement(&service, &workload).await;
    let report = statement
        .query_cancellation()
        .rule_statistics_observer()
        .unwrap();
    let expected = Arc::new(Mutex::new(BTreeMap::<String, SqlRuleRecord>::new()));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let (report, expected) = (Arc::clone(&report), Arc::clone(&expected));
            scope.spawn(move || {
                let control = SqlCompileControl::unbounded().with_rule_statistics_observer(
                    Arc::new(move |statistics| {
                        report(statistics);
                        let mut expected = expected.lock().unwrap();
                        for (name, record) in statistics.iter() {
                            expected.entry(name.into()).or_default().merge(record);
                        }
                    }),
                );
                for _ in 0..8 {
                    table_free_sql_with(
                        "SELECT a FROM TABLE(sequence(1, 10)) AS t(a) ORDER BY a LIMIT 3",
                        control.clone(),
                    );
                }
            });
        }
        for _ in 0..64 {
            totals(&service);
        }
    });
    let expected = expected.lock().unwrap();
    assert!(expected.contains_key("CostBasedSearch"));
    let totals = totals(&service);
    assert!(!totals.contains_key("CostBasedSearch"));
    assert!(totals.values().any(|record| record.executions > 0));
    for (name, record) in &totals {
        let expected = expected.get(name).cloned().unwrap_or_default();
        assert_eq!(counts(record), counts(&expected), "{name}");
    }
}
