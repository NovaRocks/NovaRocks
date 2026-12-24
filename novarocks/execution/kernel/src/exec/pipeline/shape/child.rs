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

//! A composite's one child continuation, separate from its parent's input slot.
//!
//! A refused derived input stays here unchanged; an accepted input is never
//! offered again. Data completion does not retire the child's lifecycle owner.

use super::ControlStep;
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::{RawInput, derived_raw_input},
    operator::{ExitReason, Operator},
    operator_exit::{OperatorOwner, exit_waker, release},
    step::{AdmissionNext, InputResult, NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::{
    observable::{Observable, ObserverSubscription},
    runtime_state::{RuntimeErrorState, RuntimeState},
    task::{ExecutionFailure, ExecutionResult, PipelineOperation},
};
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Debug)]
enum ChildContractFailure {
    InputSlotOccupied,
    UnexpectedInputRequest,
    MissingFailurePort,
    FailurePortChanged,
}
impl std::fmt::Display for ChildContractFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InputSlotOccupied => "composite child input slot is occupied or closed",
            Self::UnexpectedInputRequest => "composite child requested input after EOS",
            Self::MissingFailurePort => "composite child has no original failure binding",
            Self::FailurePortChanged => {
                "composite child failure binding differs from its original owner"
            }
        })
    }
}
impl std::error::Error for ChildContractFailure {}
impl novarocks_failure_types::FailureProjection for ChildContractFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let code = match self {
            Self::InputSlotOccupied => ExecutionReason::ChildInputSlotOccupied,
            Self::UnexpectedInputRequest => ExecutionReason::ChildUnexpectedInputRequest,
            Self::MissingFailurePort => ExecutionReason::ChildMissingFailurePort,
            Self::FailurePortChanged => ExecutionReason::ChildFailurePortChanged,
        };
        FailureFact::new(FailureClass::Invariant, code.reason())
    }
}
fn fault(cause: ChildContractFailure) -> ExecutionFailure {
    ExecutionFailure::from_domain(cause)
}
fn subscribe(source: &Arc<Observable>, target: &Arc<Observable>) -> ObserverSubscription {
    let target = Arc::downgrade(target);
    source.subscribe(Arc::new(move || {
        if let Some(target) = target.upgrade() {
            target.notify_observers();
        }
    }))
}

pub(crate) struct ChildStep {
    pending: Option<RawInput>,
    operator: OperatorOwner,
    next: NextStep,
    admission: Option<AdmissionNext>,
    finishing: bool,
    finish_signalled: bool,
    target: Arc<Observable>,
    control: Option<(Arc<Observable>, ObserverSubscription)>,
    wait: Option<(Arc<Observable>, ObserverSubscription)>,
    failures: Option<Arc<RuntimeErrorState>>,
}
impl ChildStep {
    pub(crate) fn new(operator: Box<dyn Operator>, target: Arc<Observable>) -> Self {
        Self {
            pending: None,
            operator: OperatorOwner::new(operator),
            next: NextStep::Runnable,
            admission: None,
            finishing: false,
            finish_signalled: false,
            target,
            control: None,
            wait: None,
            failures: None,
        }
    }
    pub(crate) fn prepare(&mut self) -> ExecutionResult<()> {
        self.operator.prepare()?;
        self.operator.install_control();
        let step = self.operator.as_ref();
        self.next = step.initial_step();
        self.control = self.operator.control_observable().map(|source| {
            let subscription = subscribe(&source, &self.target);
            (source, subscription)
        });
        self.record_wait();
        Ok(())
    }
    fn record_wait(&mut self) {
        let wait = match (&self.next, &self.admission) {
            (NextStep::Wait(wait), _) => Some(wait),
            (_, Some(AdmissionNext::Wait(wait))) => Some(wait),
            _ => None,
        };
        match wait {
            Some(wait)
                if self
                    .control
                    .as_ref()
                    .is_none_or(|(event, _)| !Arc::ptr_eq(event, &wait.observable)) =>
            {
                if self
                    .wait
                    .as_ref()
                    .is_none_or(|(old, _)| !Arc::ptr_eq(old, &wait.observable))
                {
                    self.wait = Some((
                        wait.observable.clone(),
                        subscribe(&wait.observable, &self.target),
                    ));
                }
            }
            _ => {
                self.wait = None;
            }
        }
    }
    pub(crate) fn can_accept(&self) -> bool {
        !self.finishing && self.pending.is_none() && matches!(self.next, NextStep::NeedInput)
    }
    pub(crate) fn input_pending(&self) -> bool {
        self.pending.is_some()
    }
    pub(crate) fn is_complete(&self) -> bool {
        matches!(self.next, NextStep::Finished) && self.pending.is_none()
    }
    pub(crate) fn wait(&self) -> Option<&WaitFact> {
        match (&self.next, &self.admission) {
            (NextStep::Wait(wait), _) => Some(wait),
            (_, Some(AdmissionNext::Wait(wait))) => Some(wait),
            _ => None,
        }
    }
    pub(crate) fn work_next(&self) -> NextStep {
        if self.finishing && !self.finish_signalled && self.pending.is_none() {
            return NextStep::Runnable;
        }
        if matches!(self.next, NextStep::NeedInput) && self.pending.is_some() {
            return match &self.admission {
                Some(AdmissionNext::Wait(wait)) => NextStep::Wait(wait.clone()),
                _ => NextStep::Runnable,
            };
        }
        self.next.clone()
    }
    pub(crate) fn runnable(&self) -> bool {
        if self.finishing && !self.finish_signalled && self.pending.is_none() {
            return true;
        }
        match &self.next {
            NextStep::Runnable => true,
            NextStep::Wait(wait) => wait.is_ready(),
            NextStep::NeedInput if self.pending.is_some() => {
                !matches!(&self.admission, Some(AdmissionNext::Wait(wait)) if !wait.is_ready())
            }
            _ => false,
        }
    }
    pub(crate) fn offer(&mut self, input: Chunk) -> ExecutionResult<()> {
        if !self.can_accept() {
            return Err(fault(ChildContractFailure::InputSlotOccupied));
        }
        self.pending = Some(derived_raw_input(input));
        Ok(())
    }
    pub(crate) fn finish_input(&mut self) {
        self.finishing = true;
    }
    pub(crate) fn poll_control(
        &mut self,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<ControlStep> {
        if !self.operator.is_live() {
            return Ok(ControlStep::Active);
        }
        let result = ctx.with_new_conversions(|ctx| self.operator.as_mut().poll_control(ctx))?;
        match result {
            ControlStep::Withdrawn => {
                self.pending = None;
                self.next = NextStep::Finished;
                self.admission = None;
            }
            ControlStep::Runnable => {
                self.next = NextStep::Runnable;
            }
            ControlStep::Active | ControlStep::PagePending => {}
        }
        self.record_wait();
        Ok(result)
    }
    pub(crate) fn advance(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<Option<Chunk>> {
        ctx.with_new_conversions(|ctx| self.advance_operation(ctx))
    }

    fn advance_operation(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<Option<Chunk>> {
        if self.finishing && !self.finish_signalled && self.pending.is_none() {
            self.finish_signalled = true;
            if !self.is_complete() {
                ctx.perform(PipelineOperation::Finishing, |ctx| {
                    self.operator.as_mut().finish(ctx)
                })?;
                if matches!(self.next, NextStep::NeedInput) {
                    self.next = NextStep::Runnable;
                }
            }
            return Ok(None);
        }
        if !self.runnable() {
            return Ok(None);
        }
        let result = if matches!(self.next, NextStep::NeedInput) {
            let input = self.pending.take().expect("selected pending child input");
            self.admission = None;
            let result = ctx.perform(PipelineOperation::Admission, |ctx| {
                Ok(match self.operator.as_mut().try_push(ctx, input) {
                    InputResult::Rejected { input, failure } => {
                        let failure = ctx.locate(failure);
                        ctx.report_failure(failure.clone());
                        InputResult::Rejected { input, failure }
                    }
                    InputResult::Accepted(Err(failure)) => {
                        let failure = ctx.locate(failure);
                        ctx.report_failure(failure.clone());
                        InputResult::Accepted(Err(failure))
                    }
                    result => result,
                })
            })?;
            match result {
                InputResult::Accepted(result) => result,
                InputResult::Rejected { input, failure } => {
                    let failure = ctx.locate(failure);
                    ctx.report_failure(failure.clone());
                    self.pending = Some(input);
                    return Err(failure);
                }
                InputResult::Deferred { input, next } => {
                    self.pending = Some(input);
                    if matches!(next, AdmissionNext::ResumeExisting)
                        && !matches!(self.next, NextStep::Wait(_))
                    {
                        self.next = NextStep::Runnable;
                    }
                    self.admission = Some(next);
                    self.record_wait();
                    return Ok(None);
                }
            }
        } else {
            ctx.perform(PipelineOperation::Pull, |ctx| {
                self.operator.as_mut().drive(ctx)
            })
        };
        let StepResult { output, next, .. } = result.map_err(|failure| {
            let failure = ctx.locate(failure);
            ctx.report_failure(failure.clone());
            failure
        })?;
        if self.finish_signalled && matches!(next, NextStep::NeedInput) {
            return Err(fault(ChildContractFailure::UnexpectedInputRequest));
        }
        self.next = next;
        self.record_wait();
        Ok(output)
    }
    pub(crate) fn bind_failure_port(
        &mut self,
        failures: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<()> {
        if let Some(original) = &self.failures {
            if !Arc::ptr_eq(original, &failures) {
                return Err(fault(ChildContractFailure::FailurePortChanged));
            }
        } else {
            self.failures = Some(failures);
        }
        Ok(())
    }
    pub(crate) fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.bind_failure_port(state.error_state())?;
        self.operator.bind_runtime_state(state)
    }
    fn bound_failures(&self) -> ExecutionResult<Arc<RuntimeErrorState>> {
        self.failures
            .clone()
            .ok_or_else(|| fault(ChildContractFailure::MissingFailurePort))
    }
    fn leave(&mut self, reason: ExitReason, failures: &RuntimeErrorState) {
        self.finishing = true;
        self.next = NextStep::Finished;
        self.admission = None;
        self.wait = None;
        let pending = self.pending.take();
        release(failures, || drop(pending));
        self.operator.begin_exit(reason, failures);
    }
    pub(crate) fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        let failures = self.bound_failures()?;
        self.leave(reason, &failures);
        Ok(())
    }
    pub(crate) fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &self.failures {
            Some(failures) => self.operator.poll_exit(cx, failures),
            None => Poll::Ready(()),
        }
    }
    /// End a completed child while its parent keeps running.
    pub(crate) fn retire(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<NextStep> {
        let failures = ctx.failure_port();
        if self
            .failures
            .as_ref()
            .is_some_and(|original| !std::ptr::eq(original.as_ref(), failures))
        {
            return Err(fault(ChildContractFailure::FailurePortChanged));
        }
        self.leave(ExitReason::Finished, failures);
        let observed_generation = self.target.generation();
        let waker = exit_waker(&self.target);
        if self
            .operator
            .poll_exit(&mut Context::from_waker(&waker), failures)
            .is_ready()
        {
            self.control = None;
            return Ok(NextStep::Finished);
        }
        Ok(NextStep::Wait(WaitFact {
            reason: WaitReason::Finish,
            observable: self.target.clone(),
            observed_generation,
            deadline: None,
        }))
    }
}
impl Deref for ChildStep {
    type Target = dyn Operator;
    fn deref(&self) -> &Self::Target {
        self.operator.as_ref()
    }
}
impl DerefMut for ChildStep {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.operator.as_mut()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::pipeline::driver_step::DriverTurn;
    use crate::exec::pipeline::operator::OperatorLifecycle;
    use crate::exec::pipeline::shape::fanout::test_support::{Probe, context, sink, typed_i32};
    use std::{
        pin::Pin,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    #[test]
    fn admission_wait_keeps_the_same_raw_and_eos_waits_for_acceptance() {
        let parent = Arc::new(Observable::new());
        let probe = Probe::new(false);
        let mut child = ChildStep::new(sink(probe.clone()), parent.clone());
        child.prepare().unwrap();
        child.offer(typed_i32(vec![4, 9])).unwrap();
        child.finish_input();
        assert!(context(|ctx| child.advance(ctx)).unwrap().is_none());
        assert_eq!(probe.tries.load(Ordering::Acquire), 1);
        assert_eq!(probe.drives.load(Ordering::Acquire), 0);
        assert_eq!(probe.finishes.load(Ordering::Acquire), 0);
        assert!(!child.runnable());
        assert!(context(|ctx| child.advance(ctx)).unwrap().is_none());
        assert_eq!(
            probe.tries.load(Ordering::Acquire),
            1,
            "no polling while the exact admission wait is unchanged"
        );
        let observed = parent.generation();
        probe.ready.store(true, Ordering::Release);
        probe.event.notify_observers();
        assert_ne!(parent.generation(), observed);
        assert!(child.runnable());
        context(|ctx| child.advance(ctx)).unwrap();
        assert!(
            !child.input_pending(),
            "accepted input now belongs to the child"
        );
        assert_eq!(
            probe.tries.load(Ordering::Acquire),
            2,
            "the shared probe verifies raw identity"
        );
        assert_eq!(probe.drives.load(Ordering::Acquire), 0);
        context(|ctx| child.advance(ctx)).unwrap();
        assert_eq!(probe.finishes.load(Ordering::Acquire), 1);
        for _ in 0..4 {
            context(|ctx| child.advance(ctx)).unwrap();
        }
        assert!(child.is_complete());
        assert_eq!(*probe.rows.lock().unwrap(), [4, 9]);
        assert_eq!(
            probe.tries.load(Ordering::Acquire),
            2,
            "never offer accepted input again"
        );
        assert_eq!(probe.finishes.load(Ordering::Acquire), 1);
        assert_eq!(probe.seals.load(Ordering::Acquire), 1);
        drop(child);
        let token = probe.event.subscribe(Arc::new(|| {}));
        drop(token);
    }
    /// Leaves once its spawned job has really been joined.
    struct ExitingKernel {
        join: Option<tokio::task::JoinHandle<()>>,
        begins: Arc<Mutex<Vec<ExitReason>>>,
        exits: Arc<AtomicUsize>,
        joined: Arc<AtomicBool>,
        exit_panics: bool,
    }
    impl OperatorLifecycle for ExitingKernel {
        fn name(&self) -> &str {
            "EXITING_CHILD"
        }
        fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
            self.begins.lock().unwrap().push(reason);
            Ok(())
        }
        fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
            let join = self.join.as_mut().expect("exit is polled until it ends");
            let Poll::Ready(result) = Pin::new(join).poll(cx) else {
                return Poll::Pending;
            };
            result.expect("owned exit task");
            self.join = None;
            self.joined.store(true, Ordering::Release);
            self.exits.fetch_add(1, Ordering::AcqRel);
            assert!(!self.exit_panics, "injected exit panic");
            Poll::Ready(Ok(()))
        }
    }
    impl crate::exec::pipeline::operator::InputEncodingPolicy for ExitingKernel {}
    impl super::super::TransformKernel for ExitingKernel {
        fn apply(
            &mut self,
            _: &mut DriverStep<'_>,
            _: crate::exec::pipeline::input::PreparedInput,
        ) -> ExecutionResult<StepResult> {
            unreachable!("exit fixture has no data work")
        }
    }
    #[test]
    fn retirement_waits_for_the_real_join_and_an_exit_panic_is_only_cleanup() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        for exit_panics in [false, true] {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let task_gate = gate.clone();
            let begins = Arc::new(Mutex::new(Vec::new()));
            let exits = Arc::new(AtomicUsize::new(0));
            let joined = Arc::new(AtomicBool::new(false));
            let operator = super::super::Transform::hydrating(ExitingKernel {
                join: Some(runtime.spawn(async move {
                    task_gate.acquire().await.unwrap().forget();
                })),
                begins: begins.clone(),
                exits: exits.clone(),
                joined: joined.clone(),
                exit_panics,
            });
            let mut child = ChildStep::new(Box::new(operator), Arc::new(Observable::new()));
            child.prepare().unwrap();
            let control = RuntimeErrorState::default();
            let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
            let mut value_conversions =
                novarocks_value_arrays::decode::ValueConversionContext::default();
            let mut ctx = DriverStep::new(&control, &mut work, &mut value_conversions);
            for _ in 0..2 {
                let NextStep::Wait(wait) = child.retire(&mut ctx).unwrap() else {
                    panic!("owned task is still gated");
                };
                assert!(!wait.is_ready());
                assert!(wait.deadline.is_none());
            }
            let NextStep::Wait(wait) = child.retire(&mut ctx).unwrap() else {
                panic!("owned task is still gated");
            };
            assert_eq!(*begins.lock().unwrap(), [ExitReason::Finished]);
            assert_eq!(exits.load(Ordering::Acquire), 0);
            assert!(!joined.load(Ordering::Acquire));
            gate.add_permits(1);
            wait_until_exit_ready(|| wait.is_ready());
            assert_eq!(
                exits.load(Ordering::Acquire),
                0,
                "the wake only asks for a poll"
            );
            for _ in 0..2 {
                assert!(matches!(
                    child.retire(&mut ctx).unwrap(),
                    NextStep::Finished
                ));
            }
            assert!(
                joined.load(Ordering::Acquire),
                "the join is actually consumed before the exit ends"
            );
            assert_eq!(*begins.lock().unwrap(), [ExitReason::Finished]);
            assert_eq!(exits.load(Ordering::Acquire), 1);
            assert!(
                control.error().is_none(),
                "an exit panic is never an origin"
            );
            assert!(control.local_exit_fault().is_none());
        }
    }
    struct HookEvents {
        inner: ExitingKernel,
        begin_error: Option<ExecutionFailure>,
        exit_error: Option<ExecutionFailure>,
        begin_panic: Option<Box<dyn std::any::Any + Send>>,
    }
    impl OperatorLifecycle for HookEvents {
        fn name(&self) -> &str {
            "ACTUAL_EXIT_EVENTS"
        }
        fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
            self.inner.begin_exit(reason)?;
            if let Some(payload) = self.begin_panic.take() {
                std::panic::resume_unwind(payload);
            }
            self.begin_error.take().map_or(Ok(()), Err)
        }
        fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
            self.inner
                .poll_exit(cx)
                .map(|result| result.and(self.exit_error.take().map_or(Ok(()), Err)))
        }
    }
    impl crate::exec::pipeline::operator::InputEncodingPolicy for HookEvents {}
    impl super::super::TransformKernel for HookEvents {
        fn apply(
            &mut self,
            _: &mut DriverStep<'_>,
            _: crate::exec::pipeline::input::PreparedInput,
        ) -> ExecutionResult<StepResult> {
            unreachable!("exit-only real task fixture")
        }
    }
    struct ValueDropCount {
        values: Vec<u64>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for ValueDropCount {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct ReleaseGate(Arc<tokio::sync::Semaphore>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            self.0.add_permits(1);
        }
    }
    struct ExitFixture {
        gate: ReleaseGate,
        resource: std::sync::Weak<ValueDropCount>,
        resource_drops: Arc<AtomicUsize>,
        begins: Arc<Mutex<Vec<ExitReason>>>,
        exits: Arc<AtomicUsize>,
        joined: Arc<AtomicBool>,
    }
    fn exit_child(
        runtime: &tokio::runtime::Runtime,
        failures: Arc<RuntimeErrorState>,
        begin_error: Option<ExecutionFailure>,
        exit_error: Option<ExecutionFailure>,
        begin_panic: Option<Box<dyn std::any::Any + Send>>,
    ) -> (ChildStep, ExitFixture) {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let task_gate = gate.clone();
        let drops = Arc::new(AtomicUsize::new(0));
        let resource = Arc::new(ValueDropCount {
            values: vec![7, 11, 19],
            drops: drops.clone(),
        });
        let weak = Arc::downgrade(&resource);
        let begins = Arc::new(Mutex::new(Vec::new()));
        let exits = Arc::new(AtomicUsize::new(0));
        let joined = Arc::new(AtomicBool::new(false));
        let kernel = HookEvents {
            inner: ExitingKernel {
                join: Some(runtime.spawn(async move {
                    let original = resource;
                    task_gate.acquire().await.unwrap().forget();
                    assert_eq!(original.values, [7, 11, 19]);
                })),
                begins: begins.clone(),
                exits: exits.clone(),
                joined: joined.clone(),
                exit_panics: false,
            },
            begin_error,
            exit_error,
            begin_panic,
        };
        let mut child = ChildStep::new(
            Box::new(super::super::Transform::hydrating(kernel)),
            Arc::new(Observable::new()),
        );
        child.bind_failure_port(failures).unwrap();
        child.prepare().unwrap();
        (
            child,
            ExitFixture {
                gate: ReleaseGate(gate),
                resource: weak,
                resource_drops: drops,
                begins,
                exits,
                joined,
            },
        )
    }
    fn wait_until_exit_ready(mut ready: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !ready() {
            assert!(
                std::time::Instant::now() < deadline,
                "actual task/waker gate must progress"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn returned_exit_errors_keep_the_peer_conclusion_and_the_real_join() {
        use crate::runtime::task_control::test_support::Owner;
        use novarocks_execution_types::{
            AbortCause, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let task = Owner::new();
        task.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
        let accepted = task.accepted().unwrap();
        let failures = Arc::new(RuntimeErrorState::for_task(Arc::new(
            task.view(TaskFailurePhase::Execution),
        )));
        let error = |message| -> ExecutionFailure {
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(message),
            )
            .into()
        };
        let (mut child, fixture) = exit_child(
            &runtime,
            failures.clone(),
            Some(error("returned begin error")),
            Some(error("returned exit error")),
            None,
        );
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&failures, &mut work, &mut value_conversions);
        let NextStep::Wait(wait) = child.retire(&mut ctx).unwrap() else {
            panic!("a begin error does not skip the gated task");
        };
        assert!(
            Arc::ptr_eq(&accepted, &task.accepted().unwrap()),
            "a returned exit error never refines Peer"
        );
        assert_eq!(fixture.resource.upgrade().unwrap().values, [7, 11, 19]);
        assert_eq!(fixture.resource_drops.load(Ordering::SeqCst), 0);
        assert!(!fixture.joined.load(Ordering::Acquire));
        assert!(!wait.is_ready());
        assert!(wait.deadline.is_none());
        fixture.gate.0.add_permits(1);
        wait_until_exit_ready(|| wait.is_ready());
        for _ in 0..4 {
            assert!(matches!(
                child.retire(&mut ctx).unwrap(),
                NextStep::Finished
            ));
        }
        assert!(fixture.joined.load(Ordering::Acquire));
        assert!(fixture.resource.upgrade().is_none());
        assert_eq!(fixture.resource_drops.load(Ordering::SeqCst), 1);
        assert_eq!(*fixture.begins.lock().unwrap(), [ExitReason::Finished]);
        assert_eq!(fixture.exits.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(&accepted, &task.accepted().unwrap()));
    }

    #[test]
    fn ordinary_and_opaque_begin_panic_never_repeat_and_retire_the_child_at_once() {
        struct Data {
            values: Vec<u64>,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for Data {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct Secondary {
            _data: Arc<Data>,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for Secondary {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct Primary {
            data: std::mem::ManuallyDrop<Arc<Data>>,
            drops: Arc<AtomicUsize>,
            secondary: Arc<AtomicUsize>,
            opaque: bool,
        }
        impl Drop for Primary {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
                let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
                if self.opaque {
                    std::panic::panic_any(Secondary {
                        _data: data,
                        drops: self.secondary.clone(),
                    });
                }
                drop(data);
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        for opaque in [false, true] {
            let failures = Arc::new(RuntimeErrorState::default());
            let data_drops = Arc::new(AtomicUsize::new(0));
            let primary = Arc::new(AtomicUsize::new(0));
            let secondary = Arc::new(AtomicUsize::new(0));
            let data = Arc::new(Data {
                values: vec![31, 37],
                drops: data_drops.clone(),
            });
            let weak = Arc::downgrade(&data);
            let payload = Box::new(Primary {
                data: std::mem::ManuallyDrop::new(data),
                drops: primary.clone(),
                secondary: secondary.clone(),
                opaque,
            });
            let (mut child, fixture) =
                exit_child(&runtime, failures.clone(), None, None, Some(payload));
            let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
            let mut value_conversions =
                novarocks_value_arrays::decode::ValueConversionContext::default();
            let mut ctx = DriverStep::new(&failures, &mut work, &mut value_conversions);
            for _ in 0..4 {
                assert!(
                    matches!(child.retire(&mut ctx).unwrap(), NextStep::Finished),
                    "an unwound begin leaves nothing to wait for"
                );
            }
            child.begin_exit(ExitReason::Canceled).unwrap();
            assert_eq!(*fixture.begins.lock().unwrap(), [ExitReason::Finished]);
            assert_eq!(fixture.exits.load(Ordering::SeqCst), 0);
            assert_eq!(primary.load(Ordering::SeqCst), 1);
            assert!(failures.error().is_none());
            assert!(failures.local_exit_fault().is_none());
            // The abandoned job keeps its own data until it really ends.
            assert_eq!(fixture.resource.upgrade().unwrap().values, [7, 11, 19]);
            fixture.gate.0.add_permits(1);
            wait_until_exit_ready(|| fixture.resource_drops.load(Ordering::SeqCst) == 1);
            assert!(!fixture.joined.load(Ordering::Acquire));
            drop(child);
            assert_eq!(primary.load(Ordering::SeqCst), 1);
            assert_eq!(secondary.load(Ordering::SeqCst), 0);
            if opaque {
                assert_eq!(weak.upgrade().unwrap().values, [31, 37]);
                assert_eq!(data_drops.load(Ordering::SeqCst), 0);
            } else {
                assert!(weak.upgrade().is_none());
                assert_eq!(data_drops.load(Ordering::SeqCst), 1);
            }
        }
    }

    #[test]
    fn rebinding_another_failure_port_is_rejected_and_the_original_still_retires() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let failures = Arc::new(RuntimeErrorState::default());
        let (mut child, fixture) = exit_child(&runtime, failures.clone(), None, None, None);
        child.bind_failure_port(failures.clone()).unwrap();
        assert!(
            child
                .bind_failure_port(Arc::new(RuntimeErrorState::default()))
                .is_err()
        );
        assert!(Arc::ptr_eq(child.failures.as_ref().unwrap(), &failures));
        let foreign = RuntimeErrorState::default();
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&foreign, &mut work, &mut value_conversions);
        assert!(child.retire(&mut ctx).is_err());
        assert!(
            fixture.begins.lock().unwrap().is_empty(),
            "a foreign port cannot start the exit"
        );
        fixture.gate.0.add_permits(1);
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&failures, &mut work, &mut value_conversions);
        wait_until_exit_ready(|| matches!(child.retire(&mut ctx).unwrap(), NextStep::Finished));
        assert!(fixture.joined.load(Ordering::Acquire));
        assert_eq!(fixture.resource_drops.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.exits.load(Ordering::SeqCst), 1);
    }
}
