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
fn by_window_output_keeps_the_original_arrival_boundaries() {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        step::{InputResult, NextStep},
    };
    use std::num::NonZeroU64;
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
    let mut operator = operator(&program, Some(tracker.clone()));
    operator.prepare().unwrap();
    let state = RuntimeState::default();
    let error = state.error_state();
    let mut turn = DriverTurn::new(NonZeroU64::new(1).unwrap());
    let step = operator.as_mut();
    {
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut context = DriverStep::new(&error, &mut turn, &mut value_conversions);
        for (offset, rows) in [(0, 1), (1, 2)] {
            assert!(matches!(
                step.try_push(
                    &mut context,
                    RawInput::for_test(chunk(&program, batch.slice(offset, rows)))
                ),
                InputResult::Accepted(Ok(_))
            ));
            let applied = step.drive(&mut context).unwrap();
            assert!(applied.output.is_none());
            assert!(matches!(applied.next, NextStep::NeedInput));
        }
        step.finish(&mut context).unwrap();
        let finalized = step.drive(&mut context).unwrap();
        assert!(finalized.output.is_none());
        assert!(matches!(finalized.next, NextStep::Runnable));
    }
    let first = {
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut context = DriverStep::new(&error, &mut turn, &mut value_conversions);
        let first = step.drive(&mut context).unwrap();
        assert!(matches!(first.next, NextStep::Runnable));
        let first = first.output.unwrap();
        assert_eq!(first.len(), 1);
        first
    };
    let last = {
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut context = DriverStep::new(&error, &mut turn, &mut value_conversions);
        let last = step.drive(&mut context).unwrap();
        assert!(matches!(last.next, NextStep::Finished));
        let last = last.output.unwrap();
        assert_eq!(last.len(), 2);
        let values = [
            first.record_batch().column(3),
            last.record_batch().column(3),
        ]
        .into_iter()
        .flat_map(|array| array.as_any().downcast_ref::<Int64Array>().unwrap().iter())
        .collect::<Vec<_>>();
        assert_eq!(values, vec![Some(7), Some(7), Some(7)]);
        let allocated = tracker.allocated();
        let ended = step.drive(&mut context).unwrap();
        assert!(ended.output.is_none());
        assert!(matches!(ended.next, NextStep::Finished));
        assert_eq!(tracker.allocated(), allocated);
        let raw = chunk(&program, batch.slice(0, 1));
        let original = raw.columns()[0].clone();
        let InputResult::Rejected { input, .. } =
            step.try_push(&mut context, RawInput::for_test(raw))
        else {
            panic!("finished window rejects a new delivery");
        };
        assert!(Arc::ptr_eq(
            input.original_for_test().columns().first().unwrap(),
            &original
        ));
        last
    };
    drop(operator);
    drop(first);
    assert!(
        tracker.current() > 0,
        "remaining output owns its finite result custody"
    );
    drop(last);
    assert_eq!(tracker.current(), 0);
}
