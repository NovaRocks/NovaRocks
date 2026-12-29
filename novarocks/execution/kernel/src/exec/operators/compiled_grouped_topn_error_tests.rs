// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Actual grouped producer SUM phases and merge failures.
//! Execution owns this local affected-PR component lane; checked Values and
//! original installed owners need no services. Arithmetic/text expectations
//! are declared independently. Existing host limits and actual Drop protect
//! resource behavior, with no timing, performance gate or product controller.

use super::*;
use crate::exec::pipeline::{
    operator::ExitReason, operator_exit::test_support::exit_now, test_driver::TestDriver,
};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;

pub(super) fn populated(f: &Fixture, tracker: Arc<LayoutProbe>) -> GroupedTopNStep {
    try_populated(f, tracker).unwrap()
}

fn try_populated(f: &Fixture, tracker: Arc<LayoutProbe>) -> ExecutionResult<GroupedTopNStep> {
    let factory = GroupedTopNOperatorFactory::try_new(
        f.program.clone(),
        f.grouped,
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let mut operator = factory.create_operator();
    operator
        .kernel_for_test_mut()
        .control
        .observe_allocations(tracker.clone());

    prepare_typed_fixture_operator(&mut operator);
    let state = RuntimeState::default();
    let mut calls = TestDriver::new(&mut operator, &state);
    // Independent Partial processors preserve each original contribution.
    for offset in 0..f.input.len() {
        for chunk in partial_chunks(f, offset, 1) {
            if let Err(error) = calls.input_without_output(chunk) {
                exit_now(calls.operator_mut(), ExitReason::Failed).unwrap();
                return Err(error);
            }
        }
    }
    assert!(matches!(calls.next(), NextStep::NeedInput));
    drop(calls);
    Ok(operator)
}

fn drain(operator: &mut GroupedTopNStep) -> Vec<Chunk> {
    let state = RuntimeState::default();
    let mut calls = TestDriver::new(operator, &state);
    calls.signal_eos().unwrap();
    calls.collect_until_finished().unwrap()
}

pub(super) fn text_fixture(keys: &[String], limit: usize) -> Fixture {
    let rows = keys
        .iter()
        .map(|key| {
            vec![
                crate::exec::operators::family_fixture::constant_sources::utf8(key.clone().into()),
                crate::exec::operators::family_fixture::constant_sources::i64(1),
            ]
        })
        .collect::<Vec<_>>();
    fixture_with_keys(
        &[FunctionValueType::new(DataType::Utf8, true)],
        &rows,
        &[(0, true, true)],
        limit,
    )
}

fn sum_fixture(rows: &[(i64, i64)]) -> Fixture {
    let rows = rows
        .iter()
        .map(|&(key, value)| {
            vec![
                crate::exec::operators::family_fixture::constant_sources::i64(key),
                crate::exec::operators::family_fixture::constant_sources::i64(value),
            ]
        })
        .collect::<Vec<_>>();
    fixture_with_keys(&[int64(true)], &rows, &[(0, true, true)], 1)
}

#[test]
fn compiled_grouped_topn_sum_intermediate_remains_exact_before_final_and_eviction() {
    for (rows, expected) in [
        (
            vec![(1, i64::MAX), (1, -2), (1, 1)],
            (Some(1), 3, Some(i64::MAX - 1), Some(-2), Some(i64::MAX)),
        ),
        // Evict an in-range boundary state before Final output.
        (
            vec![(2, i64::MAX), (2, -1), (1, 5)],
            (Some(1), 1, Some(5), Some(5), Some(5)),
        ),
    ] {
        let f = sum_fixture(&rows);
        let tracker = LayoutProbe::new("grouped-exact-sum");
        let mut operator = populated(&f, tracker.clone());
        let intermediate = drain(&mut operator);
        assert_eq!(intermediate.len(), 1);
        assert_eq!(collect_final(&f, intermediate), [expected]);
        drop(operator);
        drop(f);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn compiled_grouped_topn_checks_each_merge_before_cancellation_or_eviction() {
    for rows in [
        [(1, i64::MAX), (1, 1), (2, 5)],
        [(1, i64::MAX), (1, 1), (1, -2)],
        [(2, i64::MAX), (2, 1), (1, 5)],
    ] {
        let f = sum_fixture(&rows);
        let tracker = LayoutProbe::new("grouped-overflowing-sum-intermediate");
        let Err(error) = try_populated(&f, tracker.clone()) else {
            panic!("intermediate merge must report overflow");
        };
        use novarocks_failure_types::FailureProjection;
        assert_eq!(
            error.failure_fact(),
            novarocks_functions::DataFailureReason::NumericOutOfRange.failure_fact()
        );
        assert_eq!(error.detail(), "sum result overflows BIGINT");
        let ExecutionFailureCause::Kernel(KernelFailure::Source(original)) = error.cause() else {
            panic!("SUM must retain its domain-owned source: {error:?}");
        };
        assert_eq!(original.failure_fact(), error.failure_fact());
        let source = std::error::Error::source(original).expect("original SUM domain cause");
        assert_eq!(source.to_string(), "sum result overflows BIGINT");
        drop(error);
        drop(f);
        assert_eq!(tracker.current(), 0);
    }
}

#[path = "compiled_grouped_topn/tests/output_boundaries.rs"]
mod output_boundaries_tests;

#[test]
fn compiled_grouped_topn_second_call_merge_data_survives_state_drop_and_keeps_first_cause() {
    // Each independent Partial receives a uniform legal N. MIN_N merges N2
    // successfully; only the SECOND MAX_N call sees N2 versus N3. Original
    // producers author both Binary payloads; no malformed state is injected.
    let rows = [
        vec![
            crate::exec::operators::family_fixture::constant_sources::i64(1),
            crate::exec::operators::family_fixture::constant_sources::largeint(2),
            crate::exec::operators::family_fixture::constant_sources::i64(2),
            crate::exec::operators::family_fixture::constant_sources::i64(2),
        ],
        vec![
            crate::exec::operators::family_fixture::constant_sources::i64(1),
            crate::exec::operators::family_fixture::constant_sources::largeint(3),
            crate::exec::operators::family_fixture::constant_sources::i64(2),
            crate::exec::operators::family_fixture::constant_sources::i64(3),
        ],
    ];
    let f =
        fixture_with_independent_limits(&[int64(true)], &rows, &[(0, true, true)], 1, true, true);
    let tracker = LayoutProbe::new("grouped-second-call-data");
    let factory = GroupedTopNOperatorFactory::try_new(
        f.program.clone(),
        f.grouped,
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let first_contract = factory.plan.calls[0].contract.clone();
    let second_contract = factory.plan.calls[1].contract.clone();
    let mut operator = factory.create_operator();

    operator
        .kernel_for_test_mut()
        .control
        .observe_allocations(tracker.clone());
    prepare_typed_fixture_operator(&mut operator);
    let state = RuntimeState::default();
    let mut calls = TestDriver::new(&mut operator, &state);
    for chunk in partial_chunks(&f, 0, 1) {
        calls.input_without_output(chunk).unwrap();
    }
    let chunks = partial_chunks(&f, 1, 1);
    assert_eq!(chunks.len(), 1);
    let first = calls
        .input_without_output(chunks.into_iter().next().unwrap())
        .unwrap_err();
    let ExecutionFailureCause::InvocationData(data) = first.cause() else {
        panic!("unexpected second-call failure: {first:?}")
    };
    assert!(std::ptr::eq(
        data.aggregate_contract(),
        second_contract.as_ref()
    ));
    assert!(!std::ptr::eq(
        data.aggregate_contract(),
        first_contract.as_ref()
    ));
    assert_eq!(
        data.message(),
        "merge aggregate state: min_n/max_n limit mismatch while merging states: 2 vs 3"
    );
    assert_eq!(
        data.aggregate_call_phase(),
        novarocks_functions::AggregateKernelPhase::Intermediate
    );
    assert_eq!(
        data.aggregate_phase(),
        novarocks_functions::AggregateInvocationPhase::Merge
    );
    assert_eq!(data.batch_rows(), 1);
    assert_eq!(data.input_rows(), [0]);
    assert_eq!(data.state_indices(), [0]);
    assert_eq!(data.emission_row_capacity(), None);
    assert!(
        calls
            .advance_to_boundary()
            .unwrap_err()
            .same_occurrence(&first)
    );
    assert!(calls.operator().kernel_for_test().candidates.is_none());
    assert!(calls.operator().kernel_for_test().emission.is_none());
    assert!(calls.operator().kernel_for_test().instances.is_none());
    assert_eq!(
        calls
            .advance_to_boundary()
            .map(|step| step.output)
            .unwrap_err(),
        first
    );
    assert_eq!(calls.signal_eos().unwrap_err(), first);
    exit_now(calls.operator_mut(), ExitReason::Failed).unwrap();
    drop(calls);
    drop(operator);
    drop(factory);
    drop(f);
    assert!(
        tracker.current() > 0,
        "original Data backing survives actual state Drop"
    );
    assert_eq!(
        data.message(),
        "merge aggregate state: min_n/max_n limit mismatch while merging states: 2 vs 3"
    );
    assert_eq!(state.error(), Some(first.clone()));
    drop(first);
    assert!(
        tracker.current() > 0,
        "early failure observation retains the original finite Data backing"
    );
    let observed = state.error().unwrap();
    let ExecutionFailureCause::InvocationData(data) = observed.cause() else {
        panic!("the early report lost its original Data cause");
    };
    assert_eq!(
        data.message(),
        "merge aggregate state: min_n/max_n limit mismatch while merging states: 2 vs 3"
    );
    drop(observed);
    drop(state);
    assert_eq!(
        tracker.current(),
        0,
        "the last error owner releases its actual finite backing"
    );
}
