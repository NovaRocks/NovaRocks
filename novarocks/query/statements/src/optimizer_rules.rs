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

//! What the optimizer spent on each rule, per statement and since startup.
//!
//! Planning hands its records to the observer of the statement. Query details
//! read the checks of one statement, the system table reads the executions of
//! this process.

use novarocks_sql::compiler::{SqlRuleRecord, SqlRuleStatistics, optimizer_rule_names};
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

/// One rule or whole-plan step in the details of a statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OptimizerRuleSummary {
    pub rule: Box<str>,
    pub invocations: u64,
    pub applied: u64,
    pub total_nanos: u64,
    pub failures: u64,
}

/// Merged by name, because one statement can plan several times.
#[derive(Default)]
pub(crate) struct StatementRuleSummaries(Mutex<BTreeMap<Box<str>, OptimizerRuleSummary>>);

impl StatementRuleSummaries {
    pub(crate) fn merge(&self, statistics: &SqlRuleStatistics) {
        let mut summaries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (name, record) in statistics.iter() {
            let summary = summaries
                .entry(name.into())
                .or_insert_with(|| OptimizerRuleSummary {
                    rule: name.into(),
                    invocations: 0,
                    applied: 0,
                    total_nanos: 0,
                    failures: 0,
                });
            summary.invocations += record.checks;
            summary.applied += record.applied;
            summary.total_nanos += record.check_nanos;
            summary.failures += record.failures;
        }
    }

    /// Every entry, the slowest first.
    pub(crate) fn snapshot(&self) -> Vec<OptimizerRuleSummary> {
        let mut summaries: Vec<_> = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        // Equal times keep the name order of the map.
        summaries.sort_by_key(|summary| std::cmp::Reverse(summary.total_nanos));
        summaries
    }
}

/// Totals of this process with one entry per rule from the start. Whole-plan
/// steps are not rules and have no entry.
pub struct OptimizerRuleTotals(Mutex<BTreeMap<Box<str>, SqlRuleRecord>>);

impl Default for OptimizerRuleTotals {
    fn default() -> Self {
        Self(Mutex::new(
            optimizer_rule_names()
                .into_iter()
                .map(|name| (name.into_boxed_str(), SqlRuleRecord::default()))
                .collect(),
        ))
    }
}

impl OptimizerRuleTotals {
    pub(crate) fn merge(&self, statistics: &SqlRuleStatistics) {
        let mut totals = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (name, record) in statistics.iter() {
            if let Some(total) = totals.get_mut(name) {
                total.merge(record);
            }
        }
    }

    /// A copy in name order. Averages and quantiles are left to the reader, so
    /// that planning never waits for them.
    pub fn snapshot(&self) -> Vec<(Box<str>, SqlRuleRecord)> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(name, record)| (name.clone(), record.clone()))
            .collect()
    }
}
