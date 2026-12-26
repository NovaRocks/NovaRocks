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

//! The text of an optimizer timeout and the sum of several records, both built
//! from chosen times that no planning call can produce on demand.

use super::*;

fn statistics(records: &[(&str, u64, u64, u64)]) -> SqlRuleStatistics {
    SqlRuleStatistics(
        records
            .iter()
            .map(|&(name, check_nanos, checks, applied)| {
                let record = SqlRuleRecord {
                    checks,
                    applied,
                    check_nanos,
                    ..Default::default()
                };
                (name.into(), record)
            })
            .collect(),
    )
}

fn message(records: &[(&str, u64, u64, u64)]) -> String {
    SqlOptimizerTimeout::new(Duration::from_secs(30), &statistics(records)).to_string()
}

#[test]
fn a_timeout_lists_the_five_slowest_entries_in_descending_order() {
    assert_eq!(
        message(&[
            ("Fourth", 4_000_000, 4, 0),
            ("First", 9_500_999_999, 9, 3),
            ("Tiny", 9_500_998, 1, 1),
            ("Sixth", 9_600_000, 6, 0),
            ("Third", 5_000_000_000, 5, 2),
            ("Second", 8_000_000_000, 8, 1),
            ("Fifth", 12_000_000, 2, 2),
        ]),
        "The optimizer exhausted the time limit of 30000 ms: Top rules: {\
         \n\t\tFirst: 9500 ms, 9 invocations, 3 applications\
         \n\t\tSecond: 8000 ms, 8 invocations, 1 applications\
         \n\t\tThird: 5000 ms, 5 invocations, 2 applications\
         \n\t\tFifth: 12 ms, 2 invocations, 2 applications\
         \n\t\tSixth: 9 ms, 6 invocations, 0 applications}"
    );
}

#[test]
fn a_timeout_omits_entries_below_a_thousandth_of_the_slowest() {
    let records = [
        ("Slowest", 9_500_000_000, 1, 0),
        ("AtLimit", 9_500_000, 1, 0),
        ("BelowLimit", 9_499_999, 1, 0),
    ];
    let message = message(&records);
    assert!(message.contains("AtLimit"), "{message}");
    assert!(!message.contains("BelowLimit"), "{message}");
}

#[test]
fn a_timeout_without_records_says_so() {
    assert_eq!(
        message(&[]),
        "The optimizer exhausted the time limit of 30000 ms: no rules invoked"
    );
}

#[test]
fn merged_records_add_up_and_share_one_distribution() {
    let record = |times: std::ops::RangeInclusive<u64>| {
        let recorder = RuleRecorder::default();
        for nanos in times {
            let mut check = RuleCheck::default();
            check.add_time(Duration::from_nanos(nanos + 1));
            check.executed(Duration::from_nanos(nanos));
            if nanos % 2 == 0 {
                check.changed();
            }
            recorder.finish("Rule", check, &Ok(()));
        }
        recorder.finish::<()>(
            "Rule",
            RuleCheck::default(),
            &Err(SqlCompileError::Compilation("broken".into())),
        );
        recorder.0.into_inner().get("Rule").unwrap().clone()
    };
    let mut total = SqlRuleRecord::default();
    assert_eq!(total.execution_times.quantiles(&[0.5]), None);
    total.merge(&record(1..=500));
    total.merge(&record(501..=1000));
    assert_eq!((total.checks, total.applied), (1000, 500));
    assert_eq!((total.executions, total.matches), (1000, 500));
    assert_eq!(total.execution_nanos, 500_500);
    assert_eq!(total.check_nanos, 501_500);
    assert_eq!(total.failures, 2);
    let quantiles = total.execution_times.quantiles(&[0.5, 0.99]).unwrap();
    assert!((quantiles[0] - 500.).abs() < 20., "{quantiles:?}");
    assert!((quantiles[1] - 990.).abs() < 5., "{quantiles:?}");
}
