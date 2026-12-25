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

//! How often each optimizer rule and whole-plan step ran, and for how long.
//!
//! One planning call owns a [`RuleRecorder`] and hands its records to the
//! observer once, whether planning succeeded or not. Query details read the
//! check counters and the system table reads the execution counters.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, sql_reason};
use novarocks_functions::approx_percentile_core::{self as percentile, PercentileState};

use super::SqlCompileError;

/// Passive observation only. Planning takes no authority from the observer.
pub type SqlRuleStatisticsObserver = dyn Fn(&SqlRuleStatistics) + Send + Sync;

/// Records of one planning call by rule or step name.
#[derive(Clone, Debug, Default)]
pub struct SqlRuleStatistics(HashMap<Box<str>, SqlRuleRecord>);

impl SqlRuleStatistics {
    pub fn get(&self, name: &str) -> Option<&SqlRuleRecord> {
        self.0.get(name)
    }

    /// Every record, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &SqlRuleRecord)> {
        self.0.iter().map(|(name, record)| (&**name, record))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct SqlRuleRecord {
    /// Times the operator had the kind the rule asks for, or runs of a step.
    pub checks: u64,
    /// Checks that changed the plan or added a candidate.
    pub applied: u64,
    /// Time from the start of each check until the rule returned.
    pub check_nanos: u64,
    /// Times all conditions held and the rule ran. Always 0 for a step.
    pub executions: u64,
    /// Executions that changed the plan or added a candidate.
    pub matches: u64,
    /// The part of `check_nanos` spent in executions.
    pub execution_nanos: u64,
    /// Distribution of the single execution times.
    pub execution_times: SqlRuleTimes,
    /// Times the rule or step returned an error. Nothing else counts them.
    pub failures: u64,
}

impl SqlRuleRecord {
    pub fn merge(&mut self, other: &Self) {
        self.checks += other.checks;
        self.applied += other.applied;
        self.check_nanos += other.check_nanos;
        self.executions += other.executions;
        self.matches += other.matches;
        self.execution_nanos += other.execution_nanos;
        self.execution_times.merge(&other.execution_times);
        self.failures += other.failures;
    }
}

/// A digest of execution times in nanoseconds. A sample that the digest cannot
/// take is dropped, because statistics never fail a statement.
#[derive(Clone, Debug, Default)]
pub struct SqlRuleTimes(Option<PercentileState>);

impl SqlRuleTimes {
    /// Default of the digest library that Trino uses.
    const COMPRESSION: usize = 100;

    pub fn add(&mut self, nanos: u64) {
        let digest = self.0.get_or_insert_with(|| {
            PercentileState::new_in(Self::COMPRESSION, PercentileState::default().allocator())
        });
        let _ = percentile::add_value(digest, nanos as f64);
    }

    pub fn merge(&mut self, other: &Self) {
        match (&mut self.0, &other.0) {
            (_, None) => {}
            (Some(digest), Some(other)) => {
                let _ = percentile::merge_state(digest, other);
            }
            (empty, Some(other)) => *empty = Some(other.clone()),
        }
    }

    /// The times at `quantiles`, each between 0 and 1, or `None` without samples.
    pub fn quantiles(&self, quantiles: &[f64]) -> Option<Vec<f64>> {
        let mut digest = self.0.clone()?;
        percentile::set_quantiles(&mut digest, quantiles).ok()?;
        percentile::quantiles_from_state(&digest).ok()?
    }
}

/// The optimizer used up its own time limit while the statement had time left.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlOptimizerTimeout {
    message: Box<str>,
}

impl SqlOptimizerTimeout {
    const TOP_ENTRIES: usize = 5;

    /// The text and the choice of entries follow `IterativeOptimizer` in Trino 484.
    pub(crate) fn new(limit: Duration, statistics: &SqlRuleStatistics) -> Self {
        let mut entries: Vec<_> = statistics.iter().collect();
        entries.sort_unstable_by(|(left_name, left), (right_name, right)| {
            (right.check_nanos.cmp(&left.check_nanos)).then(left_name.cmp(right_name))
        });
        let mut message = format!(
            "The optimizer exhausted the time limit of {} ms",
            limit.as_millis()
        );
        match entries.first() {
            None => message.push_str(": no rules invoked"),
            Some((_, top)) => {
                let threshold = top.check_nanos / 1000;
                message.push_str(": Top rules: {");
                for (name, record) in entries
                    .iter()
                    .take(Self::TOP_ENTRIES)
                    .take_while(|(_, record)| record.check_nanos >= threshold)
                {
                    message.push_str(&format!(
                        "\n\t\t{name}: {} ms, {} invocations, {} applications",
                        record.check_nanos / 1_000_000,
                        record.checks,
                        record.applied
                    ));
                }
                message.push('}');
            }
        }
        Self {
            message: message.into_boxed_str(),
        }
    }
}

impl fmt::Display for SqlOptimizerTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SqlOptimizerTimeout {}

impl FailureProjection for SqlOptimizerTimeout {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Unexpected, sql_reason::OPTIMIZER_TIMEOUT)
    }
}

/// One check of a rule, or one run of a step, before its outcome is known.
#[derive(Default)]
pub(crate) struct RuleCheck {
    nanos: u64,
    applied: bool,
    executions: Vec<RuleExecution>,
}

struct RuleExecution {
    nanos: u64,
    matched: bool,
}

impl RuleCheck {
    /// Add time to the check. The time of an execution is not added by itself.
    pub(crate) fn add_time(&mut self, time: Duration) {
        self.nanos += nanos(time);
    }

    pub(crate) fn executed(&mut self, time: Duration) {
        self.executions.push(RuleExecution {
            nanos: nanos(time),
            matched: false,
        });
    }

    /// The last execution changed the plan.
    pub(crate) fn changed(&mut self) {
        self.applied = true;
        if let Some(execution) = self.executions.last_mut() {
            execution.matched = true;
        }
    }
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// Whether the caller or a time limit stopped the work. That says nothing
/// about the rule that was running.
fn interrupted<T>(result: &Result<T, SqlCompileError>) -> bool {
    matches!(
        result,
        Err(SqlCompileError::Cancelled | SqlCompileError::DeadlineExceeded)
    )
}

/// The records of the planning call that owns it.
#[derive(Default)]
pub(crate) struct RuleRecorder(RefCell<SqlRuleStatistics>);

impl RuleRecorder {
    pub(crate) fn finish<T>(
        &self,
        name: &str,
        check: RuleCheck,
        result: &Result<T, SqlCompileError>,
    ) {
        let mut statistics = self.0.borrow_mut();
        if !statistics.0.contains_key(name) {
            statistics.0.insert(name.into(), SqlRuleRecord::default());
        }
        let record = statistics.0.get_mut(name).expect("inserted above");
        if result.is_err() && !interrupted(result) {
            record.failures += 1;
            return;
        }
        record.checks += 1;
        record.check_nanos += check.nanos;
        if result.is_err() {
            return;
        }
        record.applied += u64::from(check.applied);
        for execution in check.executions {
            record.executions += 1;
            record.matches += u64::from(execution.matched);
            record.execution_nanos += execution.nanos;
            record.execution_times.add(execution.nanos);
        }
    }

    /// Run a whole-plan step. A step that the session disabled leaves no record.
    pub(crate) fn step<T>(
        &self,
        name: &'static str,
        enabled: bool,
        run: impl FnOnce() -> Result<T, SqlCompileError>,
    ) -> Result<T, SqlCompileError> {
        if !enabled {
            return run();
        }
        let mut step = RuleStep::new(self, name);
        let result = step.part(run)?;
        step.finish();
        Ok(result)
    }

    pub(crate) fn optimizer_timeout(&self, limit: Duration) -> SqlOptimizerTimeout {
        SqlOptimizerTimeout::new(limit, &self.0.borrow())
    }

    pub(crate) fn hand_over(&self, observer: Option<&SqlRuleStatisticsObserver>) {
        let statistics = self.0.borrow();
        if let Some(observer) = observer
            && !statistics.is_empty()
        {
            observer(&statistics);
        }
    }
}

/// One run of a whole-plan step whose parts may have other work between them.
pub(crate) struct RuleStep<'r> {
    recorder: &'r RuleRecorder,
    name: &'static str,
    /// Time of the parts so far. `None` before the first part and after the
    /// run was recorded.
    spent: Option<RuleCheck>,
}

impl<'r> RuleStep<'r> {
    pub(crate) fn new(recorder: &'r RuleRecorder, name: &'static str) -> Self {
        Self {
            recorder,
            name,
            spent: None,
        }
    }

    pub(crate) fn recorder(&self) -> &'r RuleRecorder {
        self.recorder
    }

    pub(crate) fn part<T>(
        &mut self,
        run: impl FnOnce() -> Result<T, SqlCompileError>,
    ) -> Result<T, SqlCompileError> {
        let started = Instant::now();
        let result = run();
        let mut check = self.spent.take().unwrap_or_default();
        check.add_time(started.elapsed());
        if result.is_err() {
            self.recorder.finish(self.name, check, &result);
        } else {
            self.spent = Some(check);
        }
        result
    }

    /// The last part returned.
    pub(crate) fn finish(&mut self) {
        if let Some(mut check) = self.spent.take() {
            check.changed();
            self.recorder.finish(self.name, check, &Ok(()));
        }
    }

    /// Planning ended. If it was interrupted between two parts, the time of the
    /// first ones still counts.
    pub(crate) fn planning_ended<T>(&mut self, result: &Result<T, SqlCompileError>) {
        if interrupted(result)
            && let Some(check) = self.spent.take()
        {
            self.recorder.finish(self.name, check, result);
        }
    }
}

#[cfg(test)]
mod tests;
