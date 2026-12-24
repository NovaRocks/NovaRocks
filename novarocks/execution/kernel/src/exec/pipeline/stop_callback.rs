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
//! Notify the wall timer and the execution job once the driver group stops.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;

use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::{ExecutionFailure, ExecutionReason, ExecutionResult};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
pub(crate) type Callback<F> = Box<dyn FnMut(&F) + Send + 'static>;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompletionKind {
    PipelineFinisher,
    WallTime,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Phase {
    Call,
    CaptureDrop,
}

#[derive(Debug)]
pub(crate) struct CompletionFailure {
    pub(crate) kind: CompletionKind,
    pub(crate) phase: Phase,
}
impl std::fmt::Display for CompletionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} {:?} panicked; its original exit scope is unresolved",
            self.kind, self.phase
        )
    }
}
impl std::error::Error for CompletionFailure {}
impl FailureProjection for CompletionFailure {
    fn failure_fact(&self) -> FailureFact {
        let reason = match (self.kind, self.phase) {
            (CompletionKind::PipelineFinisher, Phase::Call) => {
                ExecutionReason::PipelineFinisherCallPanicked
            }
            (CompletionKind::PipelineFinisher, Phase::CaptureDrop) => {
                ExecutionReason::PipelineFinisherCaptureDropPanicked
            }
            (CompletionKind::WallTime, Phase::Call) => ExecutionReason::WallTimeCallPanicked,
            (CompletionKind::WallTime, Phase::CaptureDrop) => {
                ExecutionReason::WallTimeCaptureDropPanicked
            }
        };
        FailureFact::new(FailureClass::Unexpected, reason.reason())
    }
}

#[derive(Debug)]
struct BindingConflict(CompletionKind, bool);
impl std::fmt::Display for BindingConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} completion kind {}",
            self.0,
            if self.1 {
                "requires its original callback"
            } else {
                "is already bound"
            }
        )
    }
}
impl std::error::Error for BindingConflict {}
impl FailureProjection for BindingConflict {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            ExecutionReason::CompletionRoleBindingConflict.reason(),
        )
    }
}

/// One callback bound before activation or immediately after the last exit.
/// Binding and claiming share a lock. Neither invocation nor Drop holds it.
pub(crate) struct StopCallback<F> {
    kind: CompletionKind,
    state: Mutex<(bool, Option<Callback<F>>)>,
}

impl<F> StopCallback<F> {
    pub(crate) fn new(kind: CompletionKind) -> Self {
        Self {
            kind,
            state: Mutex::new((false, None)),
        }
    }
    pub(crate) fn bind(&self, slot: &mut Option<Callback<F>>) -> ExecutionResult<()> {
        let mut state = self.state.lock().expect("group stop callback");
        if state.0 || slot.is_none() {
            return Err(ExecutionFailure::from_domain(BindingConflict(
                self.kind,
                slot.is_none(),
            )));
        }
        *state = (true, slot.take());
        Ok(())
    }
    pub(crate) fn invoke(&self, fact: &F, control: &RuntimeErrorState) {
        let Some(mut callback) = self.state.lock().expect("group stop callback").1.take() else {
            return;
        };
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| callback(fact))) {
            self.report(control, Phase::Call, payload);
        }
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(callback))) {
            self.report(control, Phase::CaptureDrop, payload);
        }
    }
    fn report(
        &self,
        control: &RuntimeErrorState,
        phase: Phase,
        payload: Box<dyn std::any::Any + Send>,
    ) {
        // Panic payloads may themselves panic in Drop. Keep the frozen
        // group result and let the other observer run independently.
        std::mem::forget(payload);
        let cause = ExecutionFailure::from_domain(CompletionFailure {
            kind: self.kind,
            phase,
        });
        for report in [
            RuntimeErrorState::report_cleanup as fn(&RuntimeErrorState, &ExecutionFailure),
            RuntimeErrorState::report_unresolved_exit,
        ] {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| report(control, &cause))) {
                std::mem::forget(payload);
            }
        }
    }
}
