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

//! BY comparisons never cross an actual partition, even when the key
//! repeats or the output position would otherwise look reusable.

use super::*;
use novarocks_functions::testkit::output_contract::{Stage, assert_values};
use novarocks_scalar_types::WindowFrameExclusion::NoOthers;

#[test]
fn segmented_nan_keeps_the_best_key_in_its_partition() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![10, 11, 20, 21]));
    let keys: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0, 1.0, f64::NAN]));
    let kernel = tracked_window(
        "max_by",
        &[
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&keys),
        ],
        &[],
        false,
    );
    let control = Control::default();
    let host = Arc::new(TrackedHost::default());
    let mut selected = Vec::new();
    for partition in 0..2 {
        let view = Segments::new(
            &[values.slice(partition * 2, 2), keys.slice(partition * 2, 2)],
            &[],
            1,
        );
        let contract = kernel.contract().clone();
        let mut cursor = start_checked(
            kernel.clone(),
            WindowInvocationContext::partition(0, partition),
            WindowClass::Partition,
            host.clone(),
            &control,
        )
        .unwrap();
        for i in 0..2 {
            let WindowRowResult::Source { channel, position } = controlled_step(
                cursor.as_mut(),
                &view,
                frame(i, 0, i + 1, NoOthers),
                &control,
            )
            .unwrap() else {
                panic!("expected winning position")
            };
            let (array, index) = view.value(channel, position).unwrap();
            assert_values(
                Stage::Window,
                contract.call().function_id(),
                &array.slice(index, 1),
                contract.result_type(),
            );
            selected.push(
                array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(index),
            );
        }
        drop(cursor);
        assert_eq!(host.live(), 0);
    }
    assert_eq!(selected, [10, 11, 20, 20]);
}

#[test]
fn segmented_by_stops_at_the_first_callback_failure_and_keeps_it() {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["z", "a", "z"]));
    let kernel = tracked_window(
        "max_by",
        &[
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&keys),
        ],
        &[],
        false,
    );
    let view = Segments::new(&[values, keys], &[], 1);
    let run = |control: &Control, host: &Arc<TrackedHost>| -> Result<(), WindowEvaluationFailure> {
        let mut cursor = start_checked(
            kernel.clone(),
            WindowInvocationContext::partition(0, 1),
            WindowClass::Partition,
            host.clone(),
            control,
        )?;
        for i in 0..3 {
            let row = frame(i, 0, 3, NoOthers);
            if let Err(failure) = controlled_step(cursor.as_mut(), &view, row, control) {
                assert_eq!(
                    controlled_step(cursor.as_mut(), &view, row, control).unwrap_err(),
                    failure
                );
                return Err(failure);
            }
        }
        Ok(())
    };
    let success = Control::default();
    let host = Arc::new(TrackedHost::default());
    run(&success, &host).unwrap();
    assert_eq!(host.live(), 0);
    let callbacks = success.trace.lock().unwrap().len();
    for cause in causes() {
        for stop in 0..callbacks {
            let control = Control {
                refusal: Some((stop, cause.clone())),
                ..Control::default()
            };
            assert_eq!(
                run(&control, &host),
                Err(WindowEvaluationFailure::Kernel(cause.clone()))
            );
            assert_eq!(control.trace.lock().unwrap().len(), stop + 1);
            assert_eq!(host.live(), 0);
        }
    }
}
