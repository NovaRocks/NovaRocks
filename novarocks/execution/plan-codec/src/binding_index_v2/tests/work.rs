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
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::Mutex;
#[derive(Default)]
struct Control(Mutex<Vec<u32>>);
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.0.lock().unwrap().push(units);
        Ok(())
    }
}
#[test]
fn numerical_bounds_cover_actual_sparse_heap_sort_and_binary_lookup() {
    for count in [0, 1, 2, 3, 15, 64, 320] {
        let ids: Vec<u32> = (0..count)
            .map(|at| {
                if at + 1 == count {
                    0
                } else {
                    u32::MAX - at as u32
                }
            })
            .collect();
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let index = BindingIndex::prepare(count, |at| ids[at], &mut work).unwrap();
        work.finish().unwrap();
        let units = control
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|x| *x as usize)
            .sum::<usize>();
        assert!(units <= prepare_work_upper_bound(count).unwrap());
        for sought in [0, u32::MAX, 1] {
            let lookup = Control::default();
            let mut work = CompileCheckpoints::try_new(&lookup, CompilePhase::Decode).unwrap();
            let actual = index.find(sought, |at| ids[at], &mut work).unwrap();
            work.finish().unwrap();
            assert_eq!(actual, ids.iter().position(|id| *id == sought));
            let units = lookup
                .0
                .lock()
                .unwrap()
                .iter()
                .map(|x| *x as usize)
                .sum::<usize>();
            assert!(units <= lookup_work_upper_bound(count));
        }
    }
}
#[test]
fn unrepresentable_index_work_is_typed_resource_without_observer_calls() {
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    work.step().unwrap();
    assert!(matches!(
        prepare_work_upper_bound(usize::MAX),
        Err(BindingCodecError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(*control.0.lock().unwrap(), [0]);
}

#[test]
fn captured_search_preserves_original_sparse_positions_and_control_trace() {
    let ids = [u32::MAX, 0, 7, 42];
    let preparation = Control::default();
    let mut work = CompileCheckpoints::try_new(&preparation, CompilePhase::Decode).unwrap();
    let index = BindingIndex::prepare(ids.len(), |at| ids[at], &mut work).unwrap();
    work.finish().unwrap();
    for sought in [0, 7, 42, u32::MAX, 1, u32::MAX - 1] {
        let plain = Control::default();
        let mut work = CompileCheckpoints::try_new(&plain, CompilePhase::Decode).unwrap();
        let expected = index.find(sought, |at| ids[at], &mut work).unwrap();
        work.finish().unwrap();
        let captured = Control::default();
        let mut work = CompileCheckpoints::try_new(&captured, CompilePhase::Decode).unwrap();
        let mut positions = Vec::new();
        let actual = index
            .find_captured::<BindingCodecError>(
                sought,
                |at| ids[at],
                &mut |at, _| {
                    positions.push(at);
                    Ok(())
                },
                &mut work,
            )
            .unwrap();
        work.finish().unwrap();
        assert_eq!(actual, ids.iter().position(|id| *id == sought));
        assert_eq!(actual, expected);
        assert_eq!(positions, actual.into_iter().collect::<Vec<_>>());
        assert_eq!(*captured.0.lock().unwrap(), *plain.0.lock().unwrap());
    }
}

#[test]
fn matched_source_admission_precedes_its_pending_completed_comparison() {
    struct LateControl {
        trace: Mutex<Vec<u32>>,
        cause: CompileControlError,
    }
    impl PureCompileControl for LateControl {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            self.trace.lock().unwrap().push(units);
            if units == 256 {
                Err(self.cause.clone())
            } else {
                Ok(())
            }
        }
    }
    let preparation = Control::default();
    let mut work = CompileCheckpoints::try_new(&preparation, CompilePhase::Decode).unwrap();
    let index = BindingIndex::prepare(1, |_| u32::MAX, &mut work).unwrap();
    work.finish().unwrap();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = LateControl {
            trace: Mutex::new(Vec::new()),
            cause: cause.clone(),
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        // Load the caller's pending meter seam; this is not a claim about
        // cooperative work inside a library lookup or allocation.
        for _ in 0..255 {
            work.step().unwrap();
        }
        let mut captured = 0;
        let outcome = index.find_captured::<BindingCodecError>(
            u32::MAX,
            |_| u32::MAX,
            &mut |at, _| {
                assert_eq!(at, 0);
                captured += 1;
                Err(CompileControlError::ResourceExhausted.into())
            },
            &mut work,
        );
        assert!(matches!(
            outcome,
            Err(BindingCodecError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(captured, 1);
        assert_eq!(*control.trace.lock().unwrap(), [0]);

        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let missing = index.find_captured::<BindingCodecError>(
            0,
            |_| u32::MAX,
            &mut |_, _| panic!("missing source must not be captured"),
            &mut work,
        );
        assert!(matches!(missing, Err(BindingCodecError::Control(actual)) if actual == cause));
        assert_eq!(*control.trace.lock().unwrap(), [0, 0, 256]);
    }
}
