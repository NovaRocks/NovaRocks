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

//! The exit of one installed operator.
//!
//! The driver, a composite's child binding and every fanout branch own their
//! operator through [`OperatorOwner`]. An operator has two exit entries and
//! each result is final: a returned error or a panic is reported, and the
//! operator still leaves.

use super::{
    driver_failure::{DriverFailure, ExitHook},
    operator::{ExitReason, Operator},
};
use crate::runtime::{
    observable::{Observable, ObserverSubscription},
    runtime_state::RuntimeErrorState,
    task::{ExecutionFailure, ExecutionResult},
};
use std::{
    any::Any,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};

/// Run foreign cleanup code. The payload destructor is foreign too, so a
/// second panic is leaked instead of unwinding through the caller.
pub(crate) fn isolate<T>(action: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(value) => Some(value),
        Err(payload) => {
            dispose_payload(payload);
            None
        }
    }
}

pub(crate) fn dispose_payload(payload: Box<dyn Any + Send>) {
    if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        std::mem::forget(secondary);
    }
}

/// Drop data that an exiting owner no longer needs. A panicking destructor
/// must not keep the remaining owners from leaving.
pub(crate) fn release(control: &RuntimeErrorState, action: impl FnOnce()) {
    if isolate(action).is_none() {
        control.report_cleanup(&DriverFailure::ExitHookPanicked(ExitHook::ReleaseInput).into());
    }
}

struct ExitWake(Arc<Observable>);
impl Wake for ExitWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_observers();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_observers();
    }
}

/// A waker for exit polls. It only notifies `readiness`.
pub(crate) fn exit_waker(readiness: &Arc<Observable>) -> Waker {
    Waker::from(Arc::new(ExitWake(Arc::clone(readiness))))
}

// Design: ADR-0384 (docs/adr/ADR-0384-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)
/// One exiting operator's registration on the shared object it waits for.
#[derive(Default)]
pub(crate) struct ExitWait(Option<(Waker, ObserverSubscription)>);
impl ExitWait {
    /// `done` runs after the registration, so a change in between still wakes
    /// the runner. `changed` must be the same object on every call.
    pub(crate) fn poll(
        &mut self,
        changed: &Observable,
        cx: &mut Context<'_>,
        done: impl FnOnce() -> ExecutionResult<bool>,
    ) -> Poll<ExecutionResult<()>> {
        if self
            .0
            .as_ref()
            .is_none_or(|(waker, _)| !waker.will_wake(cx.waker()))
        {
            let waker = cx.waker().clone();
            let target = waker.clone();
            self.0 = Some((
                waker,
                changed.subscribe(Arc::new(move || target.wake_by_ref())),
            ));
        }
        match done() {
            Ok(false) => Poll::Pending,
            Ok(true) => Poll::Ready(Ok(())),
            Err(cause) => Poll::Ready(Err(cause)),
        }
    }
}

pub(crate) struct OperatorOwner {
    /// Taken and dropped once the exit completes.
    live: Option<Box<dyn Operator>>,
    // Diagnostics and the driver's control cover outlive the operator.
    name: String,
    control: Option<Arc<Observable>>,
    control_installed: bool,
    exiting: Option<ExitReason>,
    reported: bool,
}

impl OperatorOwner {
    pub(crate) fn new(operator: Box<dyn Operator>) -> Self {
        Self {
            name: operator.name().to_owned(),
            live: Some(operator),
            control: None,
            control_installed: false,
            exiting: None,
            reported: false,
        }
    }
    /// Sample the control endpoint after preparation installed it.
    pub(crate) fn install_control(&mut self) {
        if !self.control_installed {
            self.control = self.as_ref().control_observable();
            self.control_installed = true;
        }
    }
    pub(crate) fn name(&self) -> &str {
        &self.name
    }
    pub(crate) fn control_observable(&self) -> Option<Arc<Observable>> {
        self.control.clone()
    }
    pub(crate) fn is_live(&self) -> bool {
        self.live.is_some()
    }
    pub(crate) fn exit_started(&self) -> bool {
        self.exiting.is_some()
    }

    /// Only the first reason takes effect. An operator that is already leaving
    /// observes a later stop through its own runtime binding.
    pub(crate) fn begin_exit(&mut self, reason: ExitReason, control: &RuntimeErrorState) {
        let Some(live) = self.live.as_mut() else {
            return;
        };
        if self.exiting.is_some() {
            return;
        }
        self.exiting = Some(reason);
        match isolate(|| live.begin_exit(reason)) {
            Some(result) => self.report_result(ExitHook::BeginExit, result, control),
            None => {
                self.report_panic(ExitHook::BeginExit, control);
                self.dispose(control);
            }
        }
    }

    pub(crate) fn poll_exit(
        &mut self,
        cx: &mut Context<'_>,
        control: &RuntimeErrorState,
    ) -> Poll<()> {
        let Some(live) = self.live.as_mut() else {
            return Poll::Ready(());
        };
        debug_assert!(self.exiting.is_some(), "exit is polled after it begins");
        match isolate(|| live.poll_exit(cx)) {
            Some(Poll::Pending) => return Poll::Pending,
            Some(Poll::Ready(result)) => self.report_result(ExitHook::PollExit, result, control),
            None => self.report_panic(ExitHook::PollExit, control),
        }
        self.dispose(control);
        Poll::Ready(())
    }

    fn dispose(&mut self, control: &RuntimeErrorState) {
        let live = self.live.take();
        if isolate(|| drop(live)).is_none() {
            self.report_panic(ExitHook::Dispose, control);
        }
    }

    fn report_panic(&mut self, hook: ExitHook, control: &RuntimeErrorState) {
        self.report(hook, DriverFailure::ExitHookPanicked(hook).into(), control);
    }

    fn report_result(
        &mut self,
        hook: ExitHook,
        result: ExecutionResult<()>,
        control: &RuntimeErrorState,
    ) {
        if let Err(cause) = result {
            self.report(hook, cause, control);
        }
    }

    fn report(&mut self, hook: ExitHook, cause: ExecutionFailure, control: &RuntimeErrorState) {
        let first = !std::mem::replace(&mut self.reported, true);
        tracing::warn!(
            task = ?control.task_identity(),
            operator = %self.name,
            %hook,
            first,
            error = %cause,
            "operator exit failed"
        );
        if first {
            control.report_cleanup(&cause);
        }
    }
}

impl AsRef<dyn Operator> for OperatorOwner {
    fn as_ref(&self) -> &(dyn Operator + 'static) {
        self.live.as_deref().expect("live installed operator")
    }
}
impl AsMut<dyn Operator> for OperatorOwner {
    fn as_mut(&mut self) -> &mut (dyn Operator + 'static) {
        self.live.as_deref_mut().expect("live installed operator")
    }
}
impl std::ops::Deref for OperatorOwner {
    type Target = dyn Operator;
    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}
impl std::ops::DerefMut for OperatorOwner {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod test_support {
    use super::{ExitReason, exit_waker};
    use crate::exec::pipeline::{driver::Driver, operator::Operator};
    use crate::runtime::{observable::Observable, task::ExecutionResult};
    use std::{
        sync::Arc,
        task::{Context, Poll, Waker},
    };

    /// Polls an operator's exit with one stable waker and counts its wakes.
    pub(crate) struct ExitProbe {
        readiness: Arc<Observable>,
        waker: Waker,
    }
    impl ExitProbe {
        pub(crate) fn new() -> Self {
            let readiness = Arc::new(Observable::new());
            Self {
                waker: exit_waker(&readiness),
                readiness,
            }
        }
        pub(crate) fn poll(&self, operator: &mut dyn Operator) -> Poll<ExecutionResult<()>> {
            operator.poll_exit(&mut Context::from_waker(&self.waker))
        }
        pub(crate) fn context(&self) -> Context<'_> {
            Context::from_waker(&self.waker)
        }
        pub(crate) fn wakes(&self) -> u64 {
            self.readiness.generation()
        }
    }

    /// Begin and complete the exit of an operator that waits for nothing.
    pub(crate) fn exit_now(operator: &mut dyn Operator, reason: ExitReason) -> ExecutionResult<()> {
        let begun = operator.begin_exit(reason);
        match ExitProbe::new().poll(operator) {
            Poll::Ready(result) => begun.and(result),
            Poll::Pending => panic!("the operator's exit still waits"),
        }
    }

    /// Advance a driver that already has a terminal state, as its runner does.
    pub(crate) fn poll_driver_exit(driver: &mut Driver) -> Poll<()> {
        let waker = driver.exit_waker();
        driver.poll_exit(&mut Context::from_waker(&waker))
    }
}
