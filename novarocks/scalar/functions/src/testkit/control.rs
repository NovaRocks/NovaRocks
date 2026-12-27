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

//! Record and interrupt the original production control callbacks.

use std::{fmt, sync::Mutex, time::Duration};

use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, MAX_UNOBSERVED_COMPILE_WORK, PureCompileControl,
};

use crate::{
    FunctionBindingError, FunctionSpecializationFailure, KernelDiagnostic, KernelEvaluationControl,
    KernelFailure, MAX_UNOBSERVED_KERNEL_WORK, RegexpPhase,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlEvent {
    Compile { phase: CompilePhase, units: u32 },
    Checkpoint { units: u32 },
    Wait { duration: Duration },
    RegexpProgress { phase: RegexpPhase, offset: usize },
    RegexpStopped { phase: RegexpPhase, offset: usize },
}

impl ControlEvent {
    fn units(self) -> Option<u32> {
        match self {
            Self::Compile { units, .. } | Self::Checkpoint { units } => Some(units),
            _ => None,
        }
    }

    pub fn is_injectable(self) -> bool {
        !matches!(self, Self::RegexpStopped { .. })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Injection<C> {
    /// One-based position in the fallible callback sequence.
    pub position: usize,
    pub cause: C,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlViolation {
    pub event: ControlEvent,
    /// One-based index in the full trace, including notifications.
    pub event_index: usize,
    pub reason: ControlViolationReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlViolationReason {
    OverWorkLimit { limit: u32 },
    UndeclaredWait,
    AfterRefusal { position: usize },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlTrace<C> {
    pub events: Vec<ControlEvent>,
    pub refusal: Option<Injection<C>>,
    pub violation: Option<ControlViolation>,
}

impl<C> ControlTrace<C> {
    pub fn injectable_positions(&self) -> std::ops::RangeInclusive<usize> {
        1..=self
            .events
            .iter()
            .filter(|event| event.is_injectable())
            .count()
    }

    pub fn prefix_at(&self, position: usize) -> Option<&[ControlEvent]> {
        let (index, _) = self
            .events
            .iter()
            .enumerate()
            .filter(|(_, event)| event.is_injectable())
            .nth(position.checked_sub(1)?)?;
        Some(&self.events[..=index])
    }
}

impl ControlTrace<KernelFailure> {
    /// A regexp operation may report where its original control refusal stopped
    /// the work. The notice cannot add a new fallible callback.
    pub fn matches_prefix(&self, expected: &[ControlEvent]) -> bool {
        match self.events.strip_prefix(expected) {
            Some([]) => true,
            Some([ControlEvent::RegexpStopped { phase, offset }]) => {
                let stopped_for_control = self.refusal.as_ref().is_some_and(|refusal| {
                    refusal.cause.failure_fact().class() == FailureClass::Control
                });
                stopped_for_control
                    && match expected.last() {
                        // A progress refusal stops at the reported boundary.
                        Some(ControlEvent::RegexpProgress {
                            phase: active,
                            offset: at,
                        }) => phase == active && offset == at,
                        // The active regexp boundary is private to a work checkpoint.
                        Some(ControlEvent::Checkpoint { .. }) => true,
                        _ => false,
                    }
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy)]
enum ViolationPolicy {
    Record,
    Panic { wait_diagnostic: &'static str },
}

struct RecordingState<C> {
    trace: ControlTrace<C>,
    position: usize,
}

struct Recorder<C> {
    max_units: u32,
    allow_wait: bool,
    policy: ViolationPolicy,
    injection: Option<Injection<C>>,
    violation_cause: C,
    state: Mutex<RecordingState<C>>,
}

impl<C: Clone> Recorder<C> {
    fn new(
        max_units: u32,
        allow_wait: bool,
        policy: ViolationPolicy,
        injection: Option<Injection<C>>,
        violation_cause: C,
    ) -> Self {
        Self {
            max_units,
            allow_wait,
            policy,
            injection,
            violation_cause,
            state: Mutex::new(RecordingState {
                trace: ControlTrace {
                    events: Vec::new(),
                    refusal: None,
                    violation: None,
                },
                position: 0,
            }),
        }
    }

    fn observe(&self, event: ControlEvent) -> Result<(), C> {
        let mut state = self.state.lock().unwrap();
        if !event.is_injectable() {
            state.trace.events.push(event);
            return Ok(());
        }

        let reason = if event.units().is_some_and(|units| units > self.max_units) {
            Some(ControlViolationReason::OverWorkLimit {
                limit: self.max_units,
            })
        } else if matches!(event, ControlEvent::Wait { .. }) && !self.allow_wait {
            Some(ControlViolationReason::UndeclaredWait)
        } else {
            state
                .trace
                .refusal
                .as_ref()
                .map(|refusal| ControlViolationReason::AfterRefusal {
                    position: refusal.position,
                })
        };
        if let (Some(reason), ViolationPolicy::Panic { wait_diagnostic }) = (&reason, self.policy) {
            drop(state);
            match reason {
                ControlViolationReason::OverWorkLimit { .. } => {
                    panic!("assertion failed: units <= self.max_units")
                }
                ControlViolationReason::UndeclaredWait => panic!("{wait_diagnostic}"),
                ControlViolationReason::AfterRefusal { .. } => {
                    panic!("control callback after primary refusal")
                }
            }
        }

        state.trace.events.push(event);
        state.position += 1;
        if let Some(reason) = reason {
            let event_index = state.trace.events.len();
            state.trace.violation.get_or_insert(ControlViolation {
                event,
                event_index,
                reason,
            });
            let position = state.position;
            let refusal = state.trace.refusal.get_or_insert_with(|| Injection {
                position,
                cause: self.violation_cause.clone(),
            });
            return Err(refusal.cause.clone());
        }

        if let Some(injection) = &self.injection
            && injection.position == state.position
        {
            state.trace.refusal = Some(injection.clone());
            return Err(injection.cause.clone());
        }
        Ok(())
    }

    fn snapshot(&self) -> ControlTrace<C> {
        self.state.lock().unwrap().trace.clone()
    }
}

pub struct CompileRecorder(Recorder<CompileControlError>);

impl CompileRecorder {
    pub fn new(injection: Option<Injection<CompileControlError>>) -> Self {
        Self(Recorder::new(
            MAX_UNOBSERVED_COMPILE_WORK,
            false,
            ViolationPolicy::Record,
            injection,
            CompileControlError::ResourceExhausted,
        ))
    }

    pub fn snapshot(&self) -> ControlTrace<CompileControlError> {
        self.0.snapshot()
    }
}

impl PureCompileControl for CompileRecorder {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.0.observe(ControlEvent::Compile { phase, units })
    }
}

pub struct EvaluationRecorder(Recorder<KernelFailure>);

impl EvaluationRecorder {
    pub fn new(allow_wait: bool, injection: Option<Injection<KernelFailure>>) -> Self {
        Self(Recorder::new(
            MAX_UNOBSERVED_KERNEL_WORK,
            allow_wait,
            ViolationPolicy::Record,
            injection,
            KernelFailure::Internal(KernelDiagnostic::new(
                "invalid test kernel control callback",
            )),
        ))
    }

    pub fn snapshot(&self) -> ControlTrace<KernelFailure> {
        self.0.snapshot()
    }
}

impl KernelEvaluationControl for EvaluationRecorder {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        self.0.observe(ControlEvent::Checkpoint { units })
    }

    fn wait(&self, duration: Duration) -> Result<(), KernelFailure> {
        self.0.observe(ControlEvent::Wait { duration })
    }

    fn regexp_progress(&self, phase: RegexpPhase, offset: usize) -> Result<(), KernelFailure> {
        self.0
            .observe(ControlEvent::RegexpProgress { phase, offset })
    }

    fn regexp_stopped(&self, phase: RegexpPhase, offset: usize) {
        let _ = self
            .0
            .observe(ControlEvent::RegexpStopped { phase, offset });
    }
}

/// A synchronous Expression fixture that refuses at the chosen checkpoint.
pub struct CallbackControl(Recorder<KernelFailure>);

impl CallbackControl {
    pub fn new(cause: KernelFailure, stop_at: usize) -> Self {
        Self::fixture(
            cause,
            stop_at,
            u32::MAX,
            "synchronous expression fixture must not wait",
        )
    }

    pub fn bounded(cause: KernelFailure, stop_at: usize, wait_diagnostic: &'static str) -> Self {
        Self::fixture(cause, stop_at, MAX_UNOBSERVED_KERNEL_WORK, wait_diagnostic)
    }

    fn fixture(
        cause: KernelFailure,
        stop_at: usize,
        max_units: u32,
        wait_diagnostic: &'static str,
    ) -> Self {
        Self(Recorder::new(
            max_units,
            false,
            ViolationPolicy::Panic { wait_diagnostic },
            (stop_at != 0).then(|| Injection {
                position: stop_at,
                cause: cause.clone(),
            }),
            cause,
        ))
    }

    pub fn trace(&self) -> Vec<u32> {
        self.0
            .snapshot()
            .events
            .iter()
            .filter_map(|event| match event {
                ControlEvent::Checkpoint { units } => Some(*units),
                _ => None,
            })
            .collect()
    }
}

impl KernelEvaluationControl for CallbackControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        self.0.observe(ControlEvent::Checkpoint { units })
    }

    fn wait(&self, duration: Duration) -> Result<(), KernelFailure> {
        self.0.observe(ControlEvent::Wait { duration })
    }
}

pub fn callback_causes([invalid, internal, operational]: [&str; 3]) -> [KernelFailure; 7] {
    [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        KernelFailure::InvalidProgram(KernelDiagnostic::new(invalid)),
        KernelFailure::Internal(KernelDiagnostic::new(internal)),
        KernelFailure::Operational(KernelDiagnostic::new(operational)),
        KernelFailure::InstanceFailed,
    ]
}

pub fn compile_causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}

/// Recognize the original error variant of the compile operation under test.
pub trait CompileRefusal: fmt::Debug {
    fn compile_refusal(&self) -> Option<&CompileControlError>;
}

impl CompileRefusal for CompileControlError {
    fn compile_refusal(&self) -> Option<&CompileControlError> {
        Some(self)
    }
}

impl CompileRefusal for FunctionBindingError {
    fn compile_refusal(&self) -> Option<&CompileControlError> {
        match self {
            Self::Control(cause) => Some(cause),
            _ => None,
        }
    }
}

impl CompileRefusal for FunctionSpecializationFailure {
    fn compile_refusal(&self) -> Option<&CompileControlError> {
        match self {
            Self::Control(cause) => Some(cause),
            _ => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum CompileCheckFailure {
    Violation(ControlTrace<CompileControlError>),
    BaselineOutcome(String),
    ReplayOutcome {
        expected: Injection<CompileControlError>,
        actual: Option<String>,
    },
    ReplayPrefix {
        expected: Option<Vec<ControlEvent>>,
        actual: ControlTrace<CompileControlError>,
    },
}

pub fn run_compile_once<T, E>(
    injection: Option<Injection<CompileControlError>>,
    operation: impl FnOnce(&dyn PureCompileControl) -> Result<T, E>,
) -> (Result<T, E>, ControlTrace<CompileControlError>) {
    let control = CompileRecorder::new(injection);
    let result = operation(&control);
    (result, control.snapshot())
}

pub fn check_compile_baseline(
    trace: &ControlTrace<CompileControlError>,
) -> Result<(), CompileCheckFailure> {
    if trace.violation.is_some() {
        return Err(CompileCheckFailure::Violation(trace.clone()));
    }
    Ok(())
}

pub fn check_compile_replay<T, E: CompileRefusal>(
    baseline: &ControlTrace<CompileControlError>,
    injection: &Injection<CompileControlError>,
    result: &Result<T, E>,
    trace: &ControlTrace<CompileControlError>,
) -> Result<(), CompileCheckFailure> {
    check_compile_baseline(trace)?;
    let error = result.as_ref().err();
    if error.and_then(CompileRefusal::compile_refusal) != Some(&injection.cause) {
        return Err(CompileCheckFailure::ReplayOutcome {
            expected: injection.clone(),
            actual: error.map(|error| format!("{error:?}")),
        });
    }
    let expected = baseline.prefix_at(injection.position);
    if trace.refusal.as_ref() != Some(injection) || expected != Some(trace.events.as_slice()) {
        return Err(CompileCheckFailure::ReplayPrefix {
            expected: expected.map(<[ControlEvent]>::to_vec),
            actual: trace.clone(),
        });
    }
    Ok(())
}

#[derive(Debug)]
pub struct CompileCheckReport<T, E> {
    pub outcome: Result<T, E>,
    pub baseline: ControlTrace<CompileControlError>,
    pub replays: Vec<ControlTrace<CompileControlError>>,
}

/// Check one independent compile operation, including a caller-declared business refusal.
pub fn check_compile<T, E: CompileRefusal>(
    mut operation: impl FnMut(&dyn PureCompileControl) -> Result<T, E>,
    expect: impl FnOnce(&Result<T, E>) -> Result<(), String>,
) -> Result<CompileCheckReport<T, E>, CompileCheckFailure> {
    let (outcome, baseline) = run_compile_once(None, &mut operation);
    check_compile_baseline(&baseline)?;
    expect(&outcome).map_err(CompileCheckFailure::BaselineOutcome)?;

    let mut replays = Vec::new();
    for position in baseline.injectable_positions() {
        for cause in compile_causes() {
            let injection = Injection { position, cause };
            let (result, trace) = run_compile_once(Some(injection.clone()), &mut operation);
            check_compile_replay(&baseline, &injection, &result, &trace)?;
            replays.push(trace);
        }
    }
    Ok(CompileCheckReport {
        outcome,
        baseline,
        replays,
    })
}
