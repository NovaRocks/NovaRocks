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
    let mut processor = populated(&f, tracker.clone());
    let control = RuntimeErrorState::default();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    processor
        .finish(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    let ready = processor
        .drive(&mut DriverStep::new(
            &control,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(ready.output.is_none());
    assert!(matches!(ready.next, NextStep::Runnable));
    assert_eq!(processor.kernel_for_test().emission, Some(0));
    let first = processor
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
    assert_eq!(processor.kernel_for_test().emission, Some(1));
    let last = processor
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
        processor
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
    } = processor.try_push(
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
    drop(processor);
    assert!(tracker.current() > 0);
    drop(first);
    assert!(tracker.current() > 0);
    drop(last);
    assert_eq!(tracker.current(), 0);
}
