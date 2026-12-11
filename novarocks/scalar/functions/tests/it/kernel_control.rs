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

use novarocks_functions::{
    CompileKernelControl, EvaluationCheckpoints, KernelDiagnostic, KernelEvaluationControl,
    KernelFailure, MAX_UNOBSERVED_KERNEL_WORK,
};
use novarocks_type_contract::{CompileControlError, CompilePhase, PureCompileControl};
use std::{sync::Mutex, time::Duration};

mod scalar_instance;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn compile_control_adapter_never_allows_a_wait() {
    let control = CompileKernelControl::new(&Control, CompilePhase::FunctionSpecialization);
    assert!(matches!(
        control.wait(Duration::ZERO),
        Err(KernelFailure::InvalidProgram(_))
    ));
}

#[derive(Default)]
struct RecordingControl {
    work: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}

impl RecordingControl {
    fn refusing(ordinal: usize, cause: KernelFailure) -> Self {
        Self {
            refusal: Some((ordinal, cause)),
            ..Self::default()
        }
    }

    fn trace(&self) -> Vec<u32> {
        self.work.lock().unwrap().clone()
    }
}

impl KernelEvaluationControl for RecordingControl {
    fn checkpoint(&self, work_units: u32) -> Result<(), KernelFailure> {
        let mut work = self.work.lock().unwrap();
        let ordinal = work.len();
        work.push(work_units);
        if let Some((stop, cause)) = &self.refusal
            && ordinal == *stop
        {
            return Err(cause.clone());
        }
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("this fixture never waits");
    }
}

#[test]
fn kernel_diagnostics_are_bounded_at_a_utf8_boundary() {
    let diagnostic = KernelDiagnostic::new(&"界".repeat(512));
    assert_eq!(diagnostic.message(), "界".repeat(170));
    assert_eq!(diagnostic.message().len(), 510);
}

#[test]
fn evaluation_checkpoints_report_all_work_in_bounded_units() {
    let control = RecordingControl::default();
    let mut meter = EvaluationCheckpoints::new(&control);
    for _ in 0..1025 {
        meter.step().unwrap();
    }
    meter.finish().unwrap();
    let units = control.trace();
    assert_eq!(units.iter().sum::<u32>(), 1025);
    assert!(
        units
            .iter()
            .all(|&units| units <= MAX_UNOBSERVED_KERNEL_WORK)
    );
}

#[test]
fn evaluation_checkpoints_report_a_full_quantum_and_flush_each_remainder() {
    let control = RecordingControl::default();
    let mut meter = EvaluationCheckpoints::new(&control);
    for _ in 1..MAX_UNOBSERVED_KERNEL_WORK {
        meter.step().unwrap();
    }
    assert!(control.trace().is_empty());
    meter.step().unwrap();
    assert_eq!(control.trace(), [MAX_UNOBSERVED_KERNEL_WORK]);

    meter.step().unwrap();
    meter.step().unwrap();
    meter.flush().unwrap();
    assert_eq!(control.trace(), [MAX_UNOBSERVED_KERNEL_WORK, 2]);

    meter.step().unwrap();
    meter.finish().unwrap();
    assert_eq!(control.trace(), [MAX_UNOBSERVED_KERNEL_WORK, 2, 1]);

    EvaluationCheckpoints::new(&control).finish().unwrap();
    assert_eq!(control.trace(), [MAX_UNOBSERVED_KERNEL_WORK, 2, 1, 0]);
}

#[test]
fn evaluation_checkpoints_latch_the_first_quantum_or_flush_refusal() {
    let cause = KernelFailure::DeadlineExceeded;
    let control = RecordingControl::refusing(0, cause.clone());
    let mut meter = EvaluationCheckpoints::new(&control);
    for _ in 1..MAX_UNOBSERVED_KERNEL_WORK {
        meter.step().unwrap();
    }
    assert_eq!(meter.step(), Err(cause.clone()));
    assert_eq!(meter.step(), Err(cause.clone()));
    assert_eq!(meter.flush(), Err(cause.clone()));
    assert_eq!(meter.finish(), Err(cause));
    assert_eq!(control.trace(), [MAX_UNOBSERVED_KERNEL_WORK]);

    let cause = KernelFailure::Cancelled;
    let control = RecordingControl::refusing(0, cause.clone());
    let mut meter = EvaluationCheckpoints::new(&control);
    meter.step().unwrap();
    assert_eq!(meter.flush(), Err(cause.clone()));
    assert_eq!(meter.step(), Err(cause.clone()));
    assert_eq!(meter.flush(), Err(cause.clone()));
    assert_eq!(meter.finish(), Err(cause));
    assert_eq!(control.trace(), [1]);
}

#[test]
fn evaluation_checkpoints_finish_can_refuse_its_remainder() {
    let cause = KernelFailure::ResourceExhausted;
    let control = RecordingControl::refusing(0, cause.clone());
    let mut meter = EvaluationCheckpoints::new(&control);
    meter.step().unwrap();
    assert_eq!(meter.finish(), Err(cause));
    assert_eq!(control.trace(), [1]);
}
