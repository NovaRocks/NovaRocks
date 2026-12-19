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

//! Syntax admission inputs and checkpoint assertions shared by Expression and SQL.
use crate::typing::{LiteralValue, admit_syntax_constant};
use novarocks_constant_types::{ConstantError, ConstantPolicy, ConstantValidation, ConstantValue};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
};
use std::sync::Mutex;

pub fn policy() -> ConstantPolicy {
    // Explicit finite fixture admission, not a production policy or MEM grant.
    ConstantPolicy {
        max_rows: 4,
        max_array_nodes: 16,
        max_logical_elements: 64,
        max_retained_buffer_bytes: 8 << 20,
        max_type_depth: 64,
        max_type_nodes: 64,
        max_dictionary_depth: 8,
        max_metadata_bytes: 65536,
        max_library_validation_work: 64 << 20,
        max_library_validation_bytes: 64 << 20,
    }
}

/// Records the original compile checkpoints and optionally refuses the one-based call.
pub struct AdmissionControl {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}

impl AdmissionControl {
    pub fn into_trace(self) -> Vec<(CompilePhase, u32)> {
        self.trace.into_inner().unwrap()
    }

    pub fn new(stop: Option<(usize, CompileControlError)>) -> Self {
        Self {
            trace: Default::default(),
            stop,
        }
    }
}

impl PureCompileControl for AdmissionControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        if let Some((at, _)) = self.stop {
            assert!(
                trace.len() < at,
                "original refusal must not be followed by another callback"
            );
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((at, error)) if trace.len() == at => Err(error),
            _ => Ok(()),
        }
    }
}

pub fn admit(value: LiteralValue, ty: &FunctionValueType) -> ConstantValue {
    let value = admit_syntax_constant(&value, ty, policy(), &AdmissionControl::new(None)).unwrap();
    assert_eq!(value.ordinal(), 0);
    assert_eq!(value.pool().array().len(), 1);
    assert_eq!(value.value_type(), ty);
    assert_eq!(value.pool().field_ref().name(), "literal");
    assert_eq!(value.pool().field_ref().data_type(), ty.data_type());
    assert_eq!(value.pool().field_ref().is_nullable(), ty.nullable());
    assert!(value.pool().field_ref().metadata().as_arc().is_none());
    value
}

pub fn assert_admission_trace(
    value: &LiteralValue,
    declared: &FunctionValueType,
    caps: impl Into<ConstantValidation> + Copy,
    success: bool,
    wide: bool,
) {
    let baseline = AdmissionControl::new(None);
    let result = admit_syntax_constant(value, declared, caps, &baseline);
    assert_eq!(result.is_ok(), success);
    assert!(!matches!(result, Err(ConstantError::Control(_))));
    let trace = baseline.into_trace();
    assert!(trace.len() >= 2);
    assert!(
        trace
            .iter()
            .all(|(phase, _)| *phase == CompilePhase::FunctionSpecialization)
    );
    // For long spellings sample both ends and the first and last full quantum.
    // Short cases replay every checkpoint, including the final partial quantum.
    let positions: Vec<_> = if wide {
        let first = trace.iter().position(|(_, units)| *units == 256).unwrap() + 1;
        let last = trace.iter().rposition(|(_, units)| *units == 256).unwrap() + 1;
        let mut positions = vec![1, first, last, trace.len()];
        positions.dedup();
        positions
    } else {
        (1..=trace.len()).collect()
    };
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for &at in &positions {
            let control = AdmissionControl::new(Some((at, cause.clone())));
            assert!(matches!(
                admit_syntax_constant(value, declared, caps, &control),
                Err(ConstantError::Control(actual)) if actual == cause
            ));
            assert_eq!(control.into_trace(), trace[..at]);
        }
    }
}
