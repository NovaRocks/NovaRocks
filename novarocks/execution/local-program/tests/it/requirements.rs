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

use novarocks_local_program::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

use std::sync::Mutex;

#[derive(Default)]
struct Control {
    calls: Mutex<Vec<u32>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::LowerProgram);
        let mut calls = self.calls.lock().unwrap();
        calls.push(units);
        if let Some((call, error)) = self.refusal.clone()
            && calls.len() == call
        {
            return Err(error);
        }
        Ok(())
    }
}
fn filters(count: u32) -> Vec<BindingRequirement> {
    (1..=count)
        .map(|id| BindingRequirement::RuntimeFilter {
            binding_id: std::num::NonZeroU32::new(id).unwrap(),
        })
        .collect()
}

#[test]
fn compile_requirements_preserve_legacy_order_and_observe_real_work() {
    let control = Control::default();
    let actual = BindingRequirements::try_new_for_compile(filters(513), &control).unwrap();
    let legacy = BindingRequirements::try_new(filters(513)).unwrap();
    let key = |entry: &BindingRequirement| match entry {
        BindingRequirement::RuntimeFilter { binding_id } => *binding_id,
        _ => panic!("expected a runtime filter binding"),
    };
    assert_eq!(
        actual.entries().iter().map(key).collect::<Vec<_>>(),
        legacy.entries().iter().map(key).collect::<Vec<_>>()
    );
    assert_eq!(*control.calls.lock().unwrap(), vec![0, 256, 256, 1, 0, 0]);
}

#[test]
fn compile_requirements_observe_duplicate_error_tail() {
    let control = Control::default();
    let result = BindingRequirements::try_new_for_compile(
        vec![
            BindingRequirement::RuntimeFilter {
                binding_id: std::num::NonZeroU32::new(7).unwrap(),
            },
            BindingRequirement::RuntimeFilter {
                binding_id: std::num::NonZeroU32::new(7).unwrap(),
            },
        ],
        &control,
    );
    assert!(matches!(
        result,
        Err(BindingRequirementsCompileError::Requirement(
            BindingRequirementsError::Duplicate
        ))
    ));
    assert_eq!(*control.calls.lock().unwrap(), vec![0, 2]);
}

#[test]
fn compile_requirements_preserve_each_primary_control_cause_without_rechecking() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for call in 1..=6 {
            let control = Control {
                calls: Mutex::default(),
                refusal: Some((call, error.clone())),
            };
            let result = BindingRequirements::try_new_for_compile(filters(513), &control);
            assert!(
                matches!(result, Err(BindingRequirementsCompileError::Control(actual)) if actual == error)
            );
            assert_eq!(control.calls.lock().unwrap().len(), call);
        }
    }
}

#[test]
fn compile_requirements_control_tail_overrides_duplicate_with_typed_source() {
    use std::error::Error;
    let control = Control {
        calls: Mutex::default(),
        refusal: Some((2, CompileControlError::DeadlineExceeded)),
    };
    let mut entries = filters(1);
    entries.extend(filters(1));
    let error = BindingRequirements::try_new_for_compile(entries, &control).unwrap_err();
    assert_eq!(
        error,
        BindingRequirementsCompileError::Control(CompileControlError::DeadlineExceeded)
    );
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<CompileControlError>(),
        Some(&CompileControlError::DeadlineExceeded)
    );
    assert_eq!(*control.calls.lock().unwrap(), vec![0, 2]);
}

#[test]
fn empty_compile_requirements_still_observe_publication() {
    let baseline = Control::default();
    assert!(
        BindingRequirements::try_new_for_compile(vec![], &baseline)
            .unwrap()
            .entries()
            .is_empty()
    );
    assert_eq!(*baseline.calls.lock().unwrap(), vec![0, 0, 0, 0]);
    let control = Control {
        calls: Mutex::default(),
        refusal: Some((4, CompileControlError::Cancelled)),
    };
    assert!(matches!(
        BindingRequirements::try_new_for_compile(vec![], &control),
        Err(BindingRequirementsCompileError::Control(
            CompileControlError::Cancelled
        ))
    ));
    assert_eq!(*control.calls.lock().unwrap(), vec![0, 0, 0, 0]);
}

#[test]
fn rejects_ambiguous_binding_slot() {
    let requirements = BindingRequirements::try_new(vec![
        BindingRequirement::RuntimeFilter {
            binding_id: std::num::NonZeroU32::new(7).unwrap(),
        },
        BindingRequirement::RuntimeFilter {
            binding_id: std::num::NonZeroU32::new(7).unwrap(),
        },
    ]);
    assert!(matches!(
        requirements,
        Err(BindingRequirementsError::Duplicate)
    ));
}
