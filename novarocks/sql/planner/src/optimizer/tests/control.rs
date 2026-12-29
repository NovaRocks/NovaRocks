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

use super::super::*;
use crate::compiler::SqlRuleStatistics;
use crate::optimizer::memo::MExpr;
use crate::optimizer::operator::{LimitOp, ValuesOp};
use novarocks_failure_types::FailureProjection;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Control {
    units: Mutex<Vec<u32>>,
    error: Option<CompileControlError>,
    fail_at: u32,
}
impl Control {
    fn fail(error: CompileControlError, fail_at: u32) -> Self {
        Self {
            units: Mutex::new(Vec::new()),
            error: Some(error),
            fail_at,
        }
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        self.units.lock().unwrap().push(work);
        if work >= self.fail_at
            && let Some(error) = self.error.clone()
        {
            return Err(error);
        }
        Ok(())
    }
}
fn errors() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}
fn values() -> Operator {
    Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    })
}
fn environment<'a>(
    settings: &'a options::SessionOptimizerSettings,
    control: &'a dyn PureCompileControl,
) -> OptimizerEnvironment<'a> {
    let installation = installation![Identity];

    OptimizerEnvironment::new(
        settings,
        options::OptimizerWorkerCount::UNKNOWN,
        std::sync::Arc::new(installation.metadata().clone()),
        installation.clone(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        control,
    )
}
#[test]
fn optimizer_control_entry_preserves_all_three_categories() {
    let settings = without_constant_folding(options::SessionOptimizerSettings::default());
    for error in errors() {
        let control = Control::fail(error.clone(), 0);
        let result = optimize(
            OptExpr::leaf(values()),
            ScalarArena::new(),
            &QueryStatsSnapshot::default(),
            ColumnRefFactory::new(),
            vec![],
            environment(&settings, &control),
        );
        assert!(matches!(result, Err(ref actual) if *actual == SqlCompileError::from(error)));
        assert_eq!(*control.units.lock().unwrap(), vec![0]);
    }
}
#[test]
fn optimizer_control_observes_actual_wide_statistics_validation() {
    let settings = without_constant_folding(options::SessionOptimizerSettings::default());
    for error in errors() {
        let control = Control::fail(error.clone(), 256);
        let plan = OptExpr::new(
            Operator::LogicalUnion(crate::optimizer::operator::UnionOp {
                all: true,
                output_columns: vec![],
                child_output_columns: vec![vec![]; 320],
            }),
            (0..320).map(|_| OptExpr::leaf(values())).collect(),
        );
        let result = optimize(
            plan,
            ScalarArena::new(),
            &QueryStatsSnapshot::default(),
            ColumnRefFactory::new(),
            vec![],
            environment(&settings, &control),
        );
        assert!(matches!(result, Err(ref actual) if *actual == SqlCompileError::from(error)));
        assert_eq!(*control.units.lock().unwrap(), vec![0, 256]);
    }
}
fn groups(count: usize) -> Memo {
    let mut memo = Memo::new();
    for _ in 0..count {
        memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: values(),
            children: vec![],
        });
    }
    memo
}
#[test]
fn optimizer_control_observes_real_explore_and_implement_work() {
    let options = options::OptimizerOptions::default_settings();
    for error in errors() {
        for exploration in [true, false] {
            let control = Control::fail(error.clone(), 256);
            let mut memo = groups(320);
            let result = if exploration {
                explore(&mut memo, &[], &options, &control, &RuleRecorder::default())
            } else {
                implement(&mut memo, &[], &options, &control, &RuleRecorder::default())
            };
            assert_eq!(result, Err(SqlCompileError::from(error.clone())));
            assert_eq!(*control.units.lock().unwrap(), vec![0, 256]);
        }
    }
}
#[test]
fn optimizer_control_flushes_short_work_before_phase_success() {
    let options = options::OptimizerOptions::default_settings();
    for error in errors() {
        for exploration in [true, false] {
            let control = Control::fail(error.clone(), 1);
            let mut memo = groups(1);
            let result = if exploration {
                explore(&mut memo, &[], &options, &control, &RuleRecorder::default())
            } else {
                implement(&mut memo, &[], &options, &control, &RuleRecorder::default())
            };
            assert_eq!(result, Err(SqlCompileError::from(error.clone())));
            assert_eq!(*control.units.lock().unwrap(), vec![0, 4]);
        }
    }
}
#[test]
fn optimizer_control_existing_time_budget_only_shortens_request() {
    let owner = Control {
        units: Mutex::default(),
        error: None,
        fail_at: 0,
    };
    let control = OptimizerControl {
        request: &owner,
        deadline: Instant::now() - Duration::from_secs(1),
    };
    assert_eq!(
        control.checkpoint(CompilePhase::Validate, 37),
        Err(CompileControlError::DeadlineExceeded)
    );
    assert_eq!(*owner.units.lock().unwrap(), vec![37]);
    for error in errors() {
        let owner = Control::fail(error.clone(), 0);
        let control = OptimizerControl {
            request: &owner,
            deadline: Instant::now() + Duration::from_secs(30),
        };
        assert_eq!(control.checkpoint(CompilePhase::Validate, 0), Err(error));
    }
}
#[test]
fn optimizer_control_successful_product_does_not_retain_request_observation() {
    struct Observation;
    impl crate::compiler::SqlCancellationObservation for Observation {
        fn is_cancelled(&self) -> bool {
            false
        }
    }
    let observation = Arc::new(Observation);
    let weak = Arc::downgrade(&observation);
    let control = crate::compiler::SqlCompileControl::new(None, observation.clone());
    let settings = without_constant_folding(options::SessionOptimizerSettings::default());
    let output = optimize(
        OptExpr::leaf(values()),
        ScalarArena::new(),
        &QueryStatsSnapshot::default(),
        ColumnRefFactory::new(),
        vec![],
        environment(&settings, &control),
    )
    .unwrap();
    drop(control);
    drop(observation);
    assert!(weak.upgrade().is_none());
    assert!(output.op.is_physical());
}

/// Plans one row limited twice. The nth checkpoint gets `at_checkpoint`'s
/// answer, and the statement sees no other stop.
fn optimize_with_checkpoint(
    limit: Duration,
    nth: usize,
    at_checkpoint: &(dyn Fn() -> Result<(), CompileControlError> + Sync),
) -> (Result<(), SqlCompileError>, SqlRuleStatistics) {
    struct Nth<'a> {
        calls: AtomicUsize,
        nth: usize,
        answer: &'a (dyn Fn() -> Result<(), CompileControlError> + Sync),
    }
    impl PureCompileControl for Nth<'_> {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            if self.calls.fetch_add(1, Ordering::Relaxed) == self.nth {
                return (self.answer)();
            }
            Ok(())
        }
    }
    let control = Nth {
        calls: AtomicUsize::new(0),
        nth,
        answer: at_checkpoint,
    };
    optimize_limited_values(limit, &control)
}

fn optimize_limited_values(
    limit: Duration,
    control: &dyn PureCompileControl,
) -> (Result<(), SqlCompileError>, SqlRuleStatistics) {
    let settings = without_constant_folding(options::SessionOptimizerSettings::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let mut environment = environment(&settings, control);
    environment.rule_statistics_observer = Some(Arc::new(move |statistics| {
        sink.lock().unwrap().push(statistics.clone());
    }));
    let rows = |rows, input| {
        let op = LimitOp {
            requires_order: false,
            limit: Some(rows),
            offset: None,
            with_ties: false,
        };
        OptExpr::new(Operator::LogicalLimit(op), vec![input])
    };
    let result = optimize_within(
        limit,
        rows(5, rows(7, OptExpr::leaf(values()))),
        ScalarArena::new(),
        OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::default()),
        ColumnRefFactory::new(),
        vec![],
        PhysicalPropertySet::gather(),
        environment,
    );
    let mut handed_over = seen.lock().unwrap();
    assert!(handed_over.len() <= 1, "one planning call hands over once");
    (result.map(|_| ()), handed_over.pop().unwrap_or_default())
}

fn failures(statistics: &SqlRuleStatistics) -> u64 {
    statistics.iter().map(|(_, record)| record.failures).sum()
}

/// The first checkpoint where a stop leaves records that `found` accepts.
fn first_checkpoint(found: impl Fn(&SqlRuleStatistics) -> bool) -> usize {
    (0..10_000)
        .find(|&nth| {
            let (_, statistics) = optimize_with_checkpoint(OPTIMIZE_TIMEOUT, nth, &|| {
                Err(CompileControlError::Cancelled)
            });
            found(&statistics)
        })
        .expect("planning has such a checkpoint")
}

#[test]
fn a_stop_at_any_checkpoint_keeps_the_records_and_the_error() {
    let (result, complete) = optimize_with_checkpoint(OPTIMIZE_TIMEOUT, usize::MAX, &|| Ok(()));
    result.unwrap();
    assert!(!complete.is_empty());
    let mut interrupted = false;
    let mut failed_after_records = false;
    for error in errors() {
        for nth in 0.. {
            let (result, statistics) =
                optimize_with_checkpoint(OPTIMIZE_TIMEOUT, nth, &|| Err(error.clone()));
            if result.is_ok() {
                assert!(nth > 0);
                break;
            }
            assert_eq!(result, Err(error.clone().into()), "{nth}");
            if error == CompileControlError::ResourceExhausted {
                assert!(failures(&statistics) <= 1, "{nth}");
                failed_after_records |= failures(&statistics) == 1
                    && statistics.iter().any(|(_, record)| record.checks > 0);
            } else {
                assert_eq!(failures(&statistics), 0, "{nth}");
            }
            for (name, record) in statistics.iter() {
                assert!(record.execution_nanos <= record.check_nanos, "{name} {nth}");
                assert!(record.applied <= record.checks, "{name} {nth}");
                assert!(record.matches <= record.executions, "{name} {nth}");
            }
            interrupted |= statistics
                .get(COST_BASED_SEARCH)
                .is_some_and(|record| (record.checks, record.applied) == (1, 0));
        }
    }
    assert!(interrupted && failed_after_records);
}

/// The clock passes the limit inside the first estimate, and then while looking
/// for joins to reorder, while the statement has no limit. The plan has no
/// joins, so only an interruption leaves a record of the second one.
#[test]
fn the_optimizer_limit_names_what_it_interrupted() {
    let limit = Duration::from_secs(1);
    for step in [COST_BASED_SEARCH, join_reorder::REORDER_JOINS] {
        let nth = first_checkpoint(|statistics| statistics.get(step).is_some());
        let (result, statistics) = optimize_with_checkpoint(limit, nth, &|| {
            std::thread::sleep(limit);
            Ok(())
        });
        let Err(SqlCompileError::CompilationSource(cause)) = result else {
            panic!("{result:?}")
        };
        assert_eq!(
            cause.failure_fact().reason(),
            novarocks_failure_types::sql_reason::OPTIMIZER_TIMEOUT
        );
        let message = cause.to_string();
        let record = statistics.get(step).unwrap();
        assert!(record.check_nanos >= 1_000_000_000);
        assert_eq!((record.checks, record.applied), (1, 0));
        let expected = format!(
            "The optimizer exhausted the time limit of 1000 ms: Top rules: {{\n\t\t{step}: {} ms, 1 invocations, 0 applications",
            record.check_nanos / 1_000_000,
        );
        assert!(message.starts_with(&expected), "{message}");
        assert_eq!(failures(&statistics), 0);
    }
}

#[test]
fn a_statement_that_ran_out_of_time_first_keeps_its_own_error() {
    let unlimited = crate::compiler::SqlCompileControl::unbounded();
    let (result, _) = optimize_limited_values(Duration::ZERO, &unlimited);
    let Err(SqlCompileError::CompilationSource(cause)) = result else {
        panic!("{result:?}")
    };
    assert_eq!(
        cause.to_string(),
        "The optimizer exhausted the time limit of 0 ms: no rules invoked"
    );

    struct Never;
    impl crate::compiler::SqlCancellationObservation for Never {
        fn is_cancelled(&self) -> bool {
            false
        }
    }
    let expired = crate::compiler::SqlCompileControl::new(Some(Instant::now()), Arc::new(Never));
    for limit in [Duration::ZERO, OPTIMIZE_TIMEOUT] {
        let (result, _) = optimize_limited_values(limit, &expired);
        assert_eq!(result, Err(SqlCompileError::DeadlineExceeded));
    }
}
