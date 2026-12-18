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

//! Check private unpivot layout failures before publication.

use super::*;
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    observations: Mutex<Vec<(CompilePhase, u32)>>,
    refuse: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut observations = self.observations.lock().unwrap();
        let index = observations.len();
        observations.push((phase, units));
        match self.refuse.clone() {
            Some((at, cause)) if index == at => Err(cause),
            _ => Ok(()),
        }
    }
}

#[test]
fn unpivot_text_reservation_failure_is_primary_resource_and_skips_post_refusal_observation() {
    let control = Control {
        refuse: Some((1, CompileControlError::Cancelled)),
        ..Default::default()
    };
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let mut allocation = Vec::<u8>::new();
    let refused = allocation.try_reserve_exact(usize::MAX);
    assert!(refused.is_err());
    assert!(matches!(
        reservation_exit(refused, &mut work),
        Err(UnpivotLoweringError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(
        *control.observations.lock().unwrap(),
        [(CompilePhase::LowerProgram, 0)]
    );
    assert_eq!(allocation.capacity(), 0);
    assert!(matches!(
        reserve_collection::<i32>(usize::MAX, &mut work),
        Err(UnpivotLoweringError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(
        *control.observations.lock().unwrap(),
        [(CompilePhase::LowerProgram, 0)]
    );
    // A successful opaque reservation still observes its exit and may be
    // refused there; the failed reservation never reaches that callback.
    assert!(matches!(
        reservation_exit(allocation.try_reserve_exact(0), &mut work),
        Err(UnpivotLoweringError::Control(
            CompileControlError::Cancelled
        ))
    ));
}

#[test]
fn unpivot_actual_unicode_text_copy_observes_each_quantum_and_keeps_original_control_prefix() {
    let source = "\u{03bb}".repeat(768);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let copied = copy_text(&source, &mut work).unwrap();
    assert_eq!(copied.as_ref(), source);
    let trace = control.observations.into_inner().unwrap();
    assert_eq!(trace.iter().filter(|(_, units)| *units == 256).count(), 3);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 1..trace.len() {
            let refused = Control {
                refuse: Some((at, cause.clone())),
                ..Default::default()
            };
            let mut work =
                CompileCheckpoints::try_new(&refused, CompilePhase::LowerProgram).unwrap();
            assert!(
                matches!(copy_text(&source, &mut work), Err(UnpivotLoweringError::Control(actual)) if actual == cause)
            );
            assert_eq!(*refused.observations.lock().unwrap(), trace[..=at]);
        }
    }
}
