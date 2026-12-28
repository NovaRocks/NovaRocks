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
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;

#[test]
fn by_window_output_splits_arrivals_at_the_task_row_limit() {
    use crate::exec::pipeline::{input::RawInput, step::InputResult};
    let (program, batch) = source(
        &[
            vec![Some(1), Some(1), Some(4)],
            vec![Some(1), Some(2), Some(9)],
            vec![Some(1), Some(3), Some(7)],
        ],
        false,
    );
    let tracker = LayoutProbe::new("window output continuation");
    tracker.reject_above(64 * 1024 * 1024);
    let state = RuntimeState::default();
    let limit = NonZeroU32::MIN;
    let mut operator = unprepared_window_operator(&program, limit, tracker.clone(), &state);
    operator.prepare().unwrap();
    let mut driver = TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(limit));
    for (offset, rows) in [(0, 1), (1, 2)] {
        driver
            .input_without_output(chunk(&program, batch.slice(offset, rows)))
            .unwrap();
    }
    driver.signal_eos().unwrap();
    // Either BY call can suspend while scanning the closed partition.
    // Sending the final page completes the operator in the same step.
    let mut pages = Vec::new();
    for order in 1..=3 {
        let step = driver.advance_to_boundary().unwrap();
        if order == 3 {
            assert!(matches!(step.next, NextStep::Finished));
        } else {
            assert!(matches!(step.next, NextStep::Runnable));
        }
        let page = step.output.unwrap();
        assert_eq!(page.len(), 1);
        for (column, expected) in [(O, order), (3, 7), (4, 4)] {
            let values = page.columns()[column]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values.iter().next(), Some(Some(expected)));
        }
        pages.push(page);
    }
    let allocated = tracker.allocated();
    let ended = driver.drive().unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
    assert_eq!(tracker.allocated(), allocated);
    let raw = chunk(&program, batch.slice(0, 1));
    let original = raw.columns()[0].clone();
    let InputResult::Rejected { input, .. } = driver.try_push(RawInput::for_test(raw)) else {
        panic!("finished window rejects a new delivery");
    };
    assert!(Arc::ptr_eq(
        input.original_for_test().columns().first().unwrap(),
        &original
    ));
    drop(driver);
    drop(operator);
    let last = pages.pop().unwrap();
    drop(pages);
    assert!(
        tracker.current() > 0,
        "remaining output owns its finite result custody"
    );
    drop(last);
    assert_eq!(tracker.current(), 0);
}
