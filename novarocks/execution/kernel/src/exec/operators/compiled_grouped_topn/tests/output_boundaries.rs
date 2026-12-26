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

use super::*;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;

#[test]
fn compiled_grouped_topn_steps_publish_one_candidate_at_a_time() {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        shape::StepOperator,
        step::{InputResult, NextStep},
    };
    let f = text_fixture(&["a".into(), "z".into()], 2);
    let tracker = LayoutProbe::new("grouped-step-candidate-output");
    let mut operator = populated(&f, tracker.clone());
    let control = RuntimeErrorState::default();
    let mut work = DriverTurn::with_pages(std::num::NonZeroU64::MIN, output_pages(1, 1 << 20));
    operator
        .finish(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    let ready = operator
        .drive(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(ready.output.is_none());
    assert!(matches!(ready.next, NextStep::Runnable));
    assert_eq!(operator.kernel_for_test().emission, Some(0));
    let first = operator
        .drive(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(first.next, NextStep::Runnable));
    let first = first.output.expect("first candidate");
    assert_eq!(
        array_key(first.record_batch().column(0), 0),
        Some(KeyCell::Text("a".into()))
    );
    assert_eq!(operator.kernel_for_test().emission, Some(1));
    let last = operator
        .drive(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(last.next, NextStep::Finished));
    let last = last.output.expect("last candidate");
    assert_eq!(first.len(), 1);
    assert_eq!(last.len(), 1);
    assert_eq!(
        array_key(last.record_batch().column(0), 0),
        Some(KeyCell::Text("z".into()))
    );
    let before = tracker.allocated();
    assert!(
        operator
            .drive(&mut DriverStep::new(
                &control,
                &mut work,
                &mut novarocks_value_arrays::decode::ValueConversionContext::default()
            ))
            .unwrap()
            .output
            .is_none()
    );
    assert_eq!(tracker.allocated(), before);
    let input = f.input.clone();
    let source = input.columns()[0].clone();
    let InputResult::Rejected {
        input: returned, ..
    } = operator.try_push(
        &mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ),
        RawInput::for_test(input),
    )
    else {
        panic!("a completed candidate cursor must return new input");
    };
    assert!(Arc::ptr_eq(
        &source,
        &returned.original_for_test().columns()[0]
    ));
    drop(operator);
    assert!(tracker.current() > 0);
    drop(first);
    assert!(tracker.current() > 0);
    drop(last);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_grouped_topn_one_page_restores_keys_and_each_candidates_own_slot() {
    let f = fixture(4, true, true);
    let tracker = LayoutProbe::new("grouped-output-page");
    let mut operator = populated(&f, tracker.clone());
    let output = drain_pages(&mut operator, output_pages(3, 1 << 20));
    assert_eq!(output.iter().map(Chunk::len).collect::<Vec<_>>(), [3, 1]);
    let keys = output[0].columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(keys.iter().collect::<Vec<_>>(), [None, Some(1), Some(2)]);
    assert_eq!(collect_final(&f, output), oracle(4, true, true));
    drop(operator);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_grouped_topn_large_representative_starts_its_own_page() {
    let keys = ["a".into(), "b".into(), "c".repeat(8192), "d".into()];
    let f = text_fixture(&keys, 4);
    let tracker = LayoutProbe::new("grouped-output-large-key");
    let mut operator = populated(&f, tracker.clone());
    let output = drain_pages(&mut operator, output_pages(16, 4096));
    assert_eq!(output.iter().map(Chunk::len).collect::<Vec<_>>(), [2, 1, 1]);
    let actual: Vec<_> = output
        .iter()
        .flat_map(|chunk| (0..chunk.len()).map(|row| array_key(&chunk.columns()[0], row)))
        .collect();
    assert_eq!(actual, keys.map(|key| Some(KeyCell::Text(key))));
    drop((output, operator));
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_grouped_topn_pages_charge_original_representatives_before_rank_escaping() {
    // NUL escaping expands the middle rank past the page target. Its original
    // text fits beside both neighbors. The following wide row needs its own page.
    let keys = [
        "a".into(),
        "b\0".repeat(1500),
        "c".into(),
        "d".repeat(8192),
        "e".into(),
    ];
    let fixture = text_fixture(&keys, keys.len());
    let tracker = LayoutProbe::new("grouped-output-original-representatives");
    let mut operator = populated(&fixture, tracker.clone());
    let output = drain_pages(&mut operator, output_pages(16, 4096));
    assert_eq!(output.iter().map(Chunk::len).collect::<Vec<_>>(), [3, 1, 1]);
    let actual: Vec<_> = output
        .iter()
        .flat_map(|chunk| (0..chunk.len()).map(|row| array_key(&chunk.columns()[0], row)))
        .collect();
    assert_eq!(actual, keys.map(|key| Some(KeyCell::Text(key))));
    drop((output, operator));
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_grouped_topn_later_emission_refusal_keeps_published_prefix_and_discards_remaining_work()
{
    // A real successful two-key run supplies generous observed headroom for
    // the same candidate width, first key and installed owners. This observes
    // host accounting only; it is neither a physical peak nor a byte guard.
    let control_fixture = text_fixture(&["a".into(), "z".into()], 2);
    let control_tracker = LayoutProbe::new("grouped-finish-positive-control");
    let mut control = populated(&control_fixture, control_tracker.clone());
    let before = control_tracker.current();
    let output = drain_pages(&mut control, output_pages(1, 1 << 20));
    let headroom = control_tracker.peak();
    assert_eq!(output.len(), 2);
    assert_eq!(
        array_key(output[0].record_batch().column(0), 0),
        Some(KeyCell::Text("a".into()))
    );
    drop(output);
    drop(control);
    assert_eq!(control_tracker.current(), 0);
    assert!(headroom > before);
    let prefix_tracker = LayoutProbe::new("grouped-finish-bounded-positive-control");
    let mut prefix_control = populated(&control_fixture, prefix_tracker.clone());
    prefix_tracker.reject_above(prefix_tracker.current().checked_add(headroom).unwrap());
    let prefix_output = drain_pages(&mut prefix_control, output_pages(1, 1 << 20));
    assert_eq!(prefix_output.len(), 2);
    assert_eq!(
        array_key(prefix_output[0].record_batch().column(0), 0),
        Some(KeyCell::Text("a".into()))
    );
    drop(prefix_output);
    drop(prefix_control);
    drop(control_fixture);
    assert_eq!(prefix_tracker.current(), 0);

    // Both consume operations are legal and complete before installing the
    // immutable host limit. The second key's public Arrow invoice alone is
    // larger than the available headroom (2 * original payload >= 2 * text).
    let long = "z".repeat(usize::try_from(headroom).unwrap() + 1);
    let f = text_fixture(&["a".into(), long], 2);
    let tracker = LayoutProbe::new("grouped-unpublished-finish-prefix");
    let mut operator = populated(&f, tracker.clone());
    let limit = tracker.current().checked_add(headroom).unwrap();
    tracker.reject_above(limit);
    let state = RuntimeState::default();
    let mut calls =
        TestDriver::with_pages(&mut operator, state.error_state(), output_pages(1, 1 << 20));
    calls.signal_eos().unwrap();
    let published = calls
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .expect("first complete candidate");
    assert_eq!(
        array_key(published.record_batch().column(0), 0),
        Some(KeyCell::Text("a".into()))
    );
    let first = calls
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap_err();
    let fact = novarocks_failure_types::FailureProjection::failure_fact(&first);
    assert_eq!(
        fact.class(),
        novarocks_failure_types::FailureClass::Resource
    );
    let resource = fact
        .resource()
        .expect("the actual host retains its numerical refusal");
    assert_eq!(resource.limit, Some(limit as u64));
    assert!(resource.requested.unwrap() > 0);
    assert!(resource.committed.unwrap() > limit as u64);
    assert!(
        calls
            .advance_to_boundary()
            .unwrap_err()
            .same_occurrence(&first)
    );
    assert!(calls.operator().kernel_for_test().candidates.is_none());
    assert!(calls.operator().kernel_for_test().emission.is_none());
    assert!(calls.operator().kernel_for_test().instances.is_none());
    assert!(
        tracker.current() > 0,
        "the published candidate still owns its actual output"
    );
    assert_eq!(
        array_key(published.record_batch().column(0), 0),
        Some(KeyCell::Text("a".into()))
    );
    drop(published);
    assert_eq!(
        tracker.current(),
        0,
        "unpublished work dropped; the last published alias exited"
    );
    assert_eq!(
        calls
            .advance_to_boundary()
            .map(|step| step.output)
            .unwrap_err(),
        first
    );
    assert_eq!(calls.signal_eos().unwrap_err(), first);
    exit_now(calls.operator_mut(), ExitReason::Failed).unwrap();
}
