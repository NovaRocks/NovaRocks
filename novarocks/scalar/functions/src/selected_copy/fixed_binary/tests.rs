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

//! Observe the unfinished copy prefix, chunk boundaries and backing layout identifier.
use super::*;
use crate::KernelFailure;
use crate::testkit::selected_copy::{Control, attempt, copied, source};
use novarocks_failure_types::{FailureClass, FailureProjection};
use std::sync::atomic::Ordering;

#[test]
fn long_fixed_value_is_copied_exactly_and_control_can_stop_inside_that_value() {
    let value: Vec<u8> = (0..COPY_BYTES * 2 + 17).map(|i| (i % 251) as u8).collect();
    let sources = vec![source(value.len() as i32, value.clone(), None)];
    let output = copied(&sources, &[(0, 0), (0, 0)]);
    let array = output
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(array.value(0), value);
    assert_eq!(array.value(1), value);

    let baseline = Control::new(None);
    let mut expected = Vec::with_capacity(value.len());
    append_value(
        &mut expected,
        &value,
        &mut EvaluationCheckpoints::new(&baseline),
    )
    .unwrap();
    assert_eq!(expected, value);
    let mut observed_partial_stop = false;
    // The exact private segment size/count is not a public contract. Visit
    // every actual checkpoint and independently inspect unfinished payload.
    for stop in 1..=baseline.calls.load(Ordering::Relaxed) {
        let control = Control::new(Some(stop));
        let mut partial = Vec::with_capacity(value.len());
        let error = append_value(
            &mut partial,
            &value,
            &mut EvaluationCheckpoints::new(&control),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CopyError::Control(KernelFailure::DeadlineExceeded)
        ));
        assert_eq!(control.calls.load(Ordering::Relaxed), stop);
        assert_eq!(partial, value[..partial.len()]);
        observed_partial_stop |= !partial.is_empty() && partial.len() < value.len();
    }
    assert!(
        observed_partial_stop,
        "one value must expose a real internal cancellation boundary"
    );
}

#[test]
fn fixed_copy_preserves_control_failure_at_every_actual_boundary() {
    let sources = vec![source(
        (COPY_BYTES + 3) as i32,
        vec![9; COPY_BYTES + 3],
        None,
    )];
    let choices = [(0, 0)];
    let baseline = Control::new(None);
    attempt(
        &sources,
        &choices,
        &baseline,
        &mut |_| Ok::<_, ()>(()),
        &mut |_| Ok(()),
    )
    .unwrap();
    for stop in 1..=baseline.calls.load(Ordering::Relaxed) {
        let control = Control::new(Some(stop));
        let result = attempt(
            &sources,
            &choices,
            &control,
            &mut |_| Ok::<_, ()>(()),
            &mut |_| Ok(()),
        );
        assert!(matches!(
            result,
            Err(CopyConstructionError::Copy(CopyError::Control(
                KernelFailure::DeadlineExceeded
            )))
        ));
        assert_eq!(control.calls.load(Ordering::Relaxed), stop);
    }
}

#[test]
fn fixed_constructor_extent_uses_real_backing_without_allocating_a_large_value() {
    assert!(preflight_fixed_binary_constructor_extent(0, usize::MAX).is_ok());
    assert!(preflight_fixed_binary_constructor_extent(1, isize::MAX as usize).is_ok());
    assert!(matches!(
        preflight_fixed_binary_constructor_extent(-1, 0),
        Err(CopyError::Invalid(_))
    ));
    // Arrow's signed width is not a signed total-payload offset. These
    // extents exceed i32::MAX but fit the actual 64-bit Vec backing layout.
    #[cfg(target_pointer_width = "64")]
    {
        assert!(preflight_fixed_binary_constructor_extent(i32::MAX, 2).is_ok());
        assert!(preflight_fixed_binary_constructor_extent(16, i32::MAX as usize / 16 + 1).is_ok());
    }
    let too_many_bytes = isize::MAX as usize + 1;
    let error = preflight_fixed_binary_constructor_extent(1, too_many_bytes).unwrap_err();
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    let representation = fact.representation().unwrap();
    assert_eq!(representation.required, Some(too_many_bytes as u64));
    assert_eq!(representation.extent_limit, Some(isize::MAX as u64));
    assert_eq!(
        representation.layout.code,
        crate::allocation_failure::RUST_ARRAY_BACKING_LAYOUT
    );
    // Even arithmetic outside usize must retain the original backing fact.
    let error = preflight_fixed_binary_constructor_extent(2, usize::MAX).unwrap_err();
    assert_eq!(error.failure_fact().class(), FailureClass::Representation);
}
