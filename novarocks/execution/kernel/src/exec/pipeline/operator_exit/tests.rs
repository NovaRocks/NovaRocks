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
//! One operator's two exit entries, and the wait on a shared object.
use super::{ExitReason, ExitWait, OperatorOwner, test_support::ExitProbe};
use crate::exec::pipeline::{
    driver_step::DriverStep,
    operator::OperatorLifecycle,
    shape::{Source, SourceKernel},
    step::StepResult,
};
use crate::runtime::{
    observable::Observable,
    runtime_state::RuntimeErrorState,
    task::{ExecutionFailure, ExecutionResult},
};
use std::{
    cell::Cell,
    collections::VecDeque,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

fn fault() -> ExecutionFailure {
    novarocks_functions::KernelFailure::ResourceExhausted.into()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Call {
    Begin(ExitReason),
    Poll,
    Drop,
}
#[derive(Clone, Copy)]
enum Answer {
    Pending,
    Done,
    Error,
    Panic,
}
type Calls = Arc<Mutex<Vec<Call>>>;
struct Scripted {
    calls: Calls,
    begin: Answer,
    polls: VecDeque<Answer>,
    panics_on_drop: bool,
    control: Arc<Observable>,
}
impl Drop for Scripted {
    fn drop(&mut self) {
        self.calls.lock().unwrap().push(Call::Drop);
        assert!(!self.panics_on_drop, "scripted drop panic");
    }
}
impl OperatorLifecycle for Scripted {
    fn name(&self) -> &str {
        "SCRIPTED_EXIT"
    }
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        self.calls.lock().unwrap().push(Call::Begin(reason));
        match self.begin {
            Answer::Panic => panic!("scripted begin panic"),
            Answer::Error => Err(fault()),
            Answer::Pending | Answer::Done => Ok(()),
        }
    }
    fn poll_exit(&mut self, _: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        self.calls.lock().unwrap().push(Call::Poll);
        match self
            .polls
            .pop_front()
            .expect("no poll after the last answer")
        {
            Answer::Pending => Poll::Pending,
            Answer::Done => Poll::Ready(Ok(())),
            Answer::Error => Poll::Ready(Err(fault())),
            Answer::Panic => panic!("scripted poll panic"),
        }
    }
}
impl SourceKernel for Scripted {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.control.clone())
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        unreachable!("exit-only operator")
    }
}
fn owner(
    begin: Answer,
    polls: impl IntoIterator<Item = Answer>,
    panics_on_drop: bool,
) -> (OperatorOwner, Calls) {
    let calls = Calls::default();
    let operator = Scripted {
        calls: calls.clone(),
        begin,
        polls: polls.into_iter().collect(),
        panics_on_drop,
        control: Arc::new(Observable::new()),
    };
    (OperatorOwner::new(Box::new(Source::new(operator))), calls)
}

#[test]
fn only_the_first_reason_begins_and_the_operator_drops_when_its_exit_ends() {
    let control = RuntimeErrorState::default();
    let (mut owner, calls) = owner(Answer::Done, [Answer::Pending, Answer::Done], false);
    let probe = ExitProbe::new();
    owner.begin_exit(ExitReason::DemandEnded, &control);
    owner.begin_exit(ExitReason::Canceled, &control);
    assert!(owner.poll_exit(&mut probe.context(), &control).is_pending());
    assert!(owner.is_live());
    owner.begin_exit(ExitReason::Failed, &control);
    for _ in 0..2 {
        assert!(owner.poll_exit(&mut probe.context(), &control).is_ready());
        assert!(!owner.is_live());
    }
    owner.begin_exit(ExitReason::Finished, &control);
    assert_eq!(
        *calls.lock().unwrap(),
        [
            Call::Begin(ExitReason::DemandEnded),
            Call::Poll,
            Call::Poll,
            Call::Drop
        ]
    );
    assert_eq!(control.local_cleanup_count(), 0);
}

#[test]
fn an_error_keeps_the_exit_going_and_only_the_first_is_reported() {
    let control = RuntimeErrorState::default();
    let (mut owner, calls) = owner(Answer::Error, [Answer::Pending, Answer::Error], false);
    let probe = ExitProbe::new();
    owner.begin_exit(ExitReason::Finished, &control);
    assert_eq!(control.local_cleanup_count(), 1);
    assert!(owner.poll_exit(&mut probe.context(), &control).is_pending());
    assert!(owner.poll_exit(&mut probe.context(), &control).is_ready());
    assert_eq!(
        *calls.lock().unwrap(),
        [
            Call::Begin(ExitReason::Finished),
            Call::Poll,
            Call::Poll,
            Call::Drop
        ]
    );
    assert_eq!(control.local_cleanup_count(), 1);
    assert!(control.error().is_none());
}

#[test]
fn a_panicking_entry_is_not_called_again_and_the_operator_still_leaves() {
    let begin = Call::Begin(ExitReason::Canceled);
    for (first, polls, drop_panics, expected) in [
        (Answer::Panic, vec![], false, vec![begin, Call::Drop]),
        (
            Answer::Done,
            vec![Answer::Pending, Answer::Panic],
            false,
            vec![begin, Call::Poll, Call::Poll, Call::Drop],
        ),
        (
            Answer::Done,
            vec![Answer::Done],
            true,
            vec![begin, Call::Poll, Call::Drop],
        ),
        (Answer::Panic, vec![], true, vec![begin, Call::Drop]),
    ] {
        let control = RuntimeErrorState::default();
        let (mut owner, calls) = owner(first, polls, drop_panics);
        let probe = ExitProbe::new();
        owner.begin_exit(ExitReason::Canceled, &control);
        while owner.poll_exit(&mut probe.context(), &control).is_pending() {}
        assert!(!owner.is_live());
        assert_eq!(*calls.lock().unwrap(), expected);
        assert_eq!(control.local_cleanup_count(), 1);
        assert!(control.error().is_none());
        assert!(control.local_exit_fault().is_none());
    }
}

#[test]
fn a_change_between_the_registration_and_the_check_still_wakes_the_runner() {
    let changed = Observable::new();
    let probe = ExitProbe::new();
    let mut wait = ExitWait::default();
    // The shared object changes right after this wait read the old state.
    let poll = wait.poll(&changed, &mut probe.context(), || {
        changed.notify_observers();
        Ok(false)
    });
    assert!(poll.is_pending());
    assert_eq!(probe.wakes(), 1);
    assert!(matches!(
        wait.poll(&changed, &mut probe.context(), || Ok(true)),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        wait.poll(&changed, &mut probe.context(), || Err(fault())),
        Poll::Ready(Err(_))
    ));
}

#[test]
fn a_wait_registers_once_per_waker_and_checks_once_per_poll() {
    let changed = Observable::new();
    let (first, second) = (ExitProbe::new(), ExitProbe::new());
    let mut wait = ExitWait::default();
    let checks = Cell::new(0);
    let mut poll = |probe: &ExitProbe| {
        wait.poll(&changed, &mut probe.context(), || {
            checks.set(checks.get() + 1);
            Ok(false)
        })
        .is_pending()
    };
    assert!(poll(&first) && poll(&first));
    changed.notify_observers();
    assert_eq!(first.wakes(), 1, "one registration for repeated polls");
    // The execution job may take an unstarted exit over from a worker.
    assert!(poll(&second));
    changed.notify_observers();
    assert_eq!((first.wakes(), second.wakes()), (1, 1));
    assert_eq!(checks.get(), 3);
    drop(wait);
    changed.notify_observers();
    assert_eq!(second.wakes(), 1, "an ended wait keeps no registration");
}

/// A driver reads the control endpoint of a retired operator until it leaves.
#[test]
fn a_dropped_operator_keeps_its_name_and_installed_control_endpoint() {
    let control = RuntimeErrorState::default();
    let (mut owner, _) = owner(Answer::Done, [Answer::Done], false);
    owner.install_control();
    let before = owner.control_observable().unwrap();
    owner.begin_exit(ExitReason::DemandEnded, &control);
    assert!(
        owner
            .poll_exit(&mut ExitProbe::new().context(), &control)
            .is_ready()
    );
    assert!(!owner.is_live());
    assert_eq!(owner.name(), "SCRIPTED_EXIT");
    assert!(Arc::ptr_eq(&before, &owner.control_observable().unwrap()));
}
