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

#[test]
fn compiled_generate_series_cancellation_keeps_the_first_batch_boundary() {
    let state = RuntimeState::default();
    let control = control(None, KernelFailure::Cancelled);
    let (mut processor, chunk) = instance([i64::MIN, i64::MAX, 1], Arc::clone(&control));
    processor.batch_rows = std::num::NonZeroU32::new(3).unwrap();
    apply(&mut processor, &state, chunk).unwrap();
    assert_eq!(*control.trace.lock().unwrap(), [0, 3]);
    let output = drive(&mut processor, &state).unwrap();
    assert!(matches!(output.next, NextStep::Runnable));
    let output = output.output.unwrap();
    let values = output.record_batch().column(0);
    let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.values().as_ref(),
        &[i64::MIN, i64::MIN + 1, i64::MIN + 2]
    );
    assert_eq!(processor.cursor.unwrap().current, i128::from(i64::MIN) + 3);
    let checkpoints = control.trace.lock().unwrap().len();
    processor.cancel();
    assert!(processor.cursor.is_none());
    assert_failed_instance(drive(&mut processor, &state).unwrap_err());
    assert_eq!(control.trace.lock().unwrap().len(), checkpoints);
}
