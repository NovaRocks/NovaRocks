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

//! Driver-owned Fanout exit and cancellation.
use super::super::{Driver, DriverState};
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    operator::{
        ExitReason, InputConstructionFactory, InputEncodingPolicy, Operator, OperatorLifecycle,
    },
    operator_exit::test_support::poll_driver_exit,
    shape::{
        Source, SourceKernel, SourceStart,
        fanout::{Fanout, FanoutRouter, RouteStep},
    },
    step::{NextStep, StepResult},
};
use crate::runtime::{
    execution_health::{ExecutionExitOrigin, ExecutionHealth},
    observable::Observable,
    runtime_state::{RuntimeErrorState, RuntimeState},
    task::{ExecutionFailure, ExecutionResult},
    task_control::{TaskExecutionControl, TaskExecutionPort, test_support::Owner as TaskOwner},
};
use novarocks_execution_types::{
    AbortCause, AcceptedTaskConclusion, TaskConclusionPort, TaskConclusionProposal,
    TaskFailurePhase, TaskIdentity,
};
use novarocks_failure_types::FailureFact;
use std::{
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

struct ExitRouter;
impl InputEncodingPolicy for ExitRouter {}
impl FanoutRouter for ExitRouter {
    type Cursor = ();
    fn begin(
        &mut self,
        _: PreparedInput,
        _: &dyn InputConstructionFactory,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<()> {
        unreachable!("exit-only fanout fixture")
    }
    fn advance(
        &mut self,
        _: &mut (),
        _: &dyn InputConstructionFactory,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<RouteStep> {
        unreachable!("exit-only fanout fixture")
    }
    fn accepts_branch(&self, _: usize) -> bool {
        true
    }
}

// Only the actual existing Task author decides conclusions. The execution
// port supplies the one shared Health used by this complete Driver/Fanout.
struct Port {
    task: Arc<TaskOwner>,
    health: Arc<ExecutionHealth>,
    cleanups: AtomicUsize,
}
impl TaskConclusionPort<ExecutionFailure> for Port {
    fn identity(&self) -> TaskIdentity {
        self.task.identity()
    }
    fn accepted(&self) -> Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>> {
        self.task.accepted()
    }
    fn submit(&self, proposal: TaskConclusionProposal<ExecutionFailure>) {
        self.task.submit(proposal)
    }
}
impl TaskExecutionPort for Port {
    fn execution_health(&self) -> Arc<crate::runtime::execution_health::ExecutionHealth> {
        self.health.clone()
    }
    fn report_cleanup(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        self.cleanups.fetch_add(1, Ordering::SeqCst);
        self.task.report_cleanup(cause, phase);
    }
    fn report_unresolved_exit(&self, fact: FailureFact, phase: TaskFailurePhase) {
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.identity(),
                phase,
            },
            fact,
        );
    }
    fn is_stopped(&self) -> bool {
        self.task.is_stopped()
    }
    fn stop_observable(&self) -> Arc<Observable> {
        self.task.stop_observable()
    }
    fn wait_until_stopped(&self, duration: Duration) -> bool {
        self.task.wait_until_stopped(duration)
    }
}
fn state() -> (Arc<Port>, Arc<RuntimeState>) {
    let port = Arc::new(Port {
        task: TaskOwner::new(),
        health: Arc::new(ExecutionHealth::default()),
        cleanups: AtomicUsize::new(0),
    });
    let control =
        TaskExecutionControl::for_test(port.identity(), port.clone(), TaskFailurePhase::Execution)
            .unwrap();
    let failures = Arc::new(RuntimeErrorState::for_task(Arc::new(control)));
    (
        port,
        Arc::new(RuntimeState::new(None, None, None, None, None, failures)),
    )
}
struct Resource {
    values: Vec<u64>,
    drops: Arc<AtomicUsize>,
}
impl Drop for Resource {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
struct Secondary {
    _resource: Arc<Resource>,
    drops: Arc<AtomicUsize>,
}
impl Drop for Secondary {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
struct Primary {
    resource: ManuallyDrop<Arc<Resource>>,
    drops: Arc<AtomicUsize>,
    secondary: Arc<AtomicUsize>,
}
impl Drop for Primary {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        let resource = unsafe { ManuallyDrop::take(&mut self.resource) };
        std::panic::panic_any(Secondary {
            _resource: resource,
            drops: self.secondary.clone(),
        });
    }
}
#[derive(Clone, Copy)]
enum HookFault {
    None,
    BeginError,
    PollError,
    BeginOpaque,
    PollOpaque,
}
impl HookFault {
    fn opaque(self) -> bool {
        matches!(self, Self::BeginOpaque | Self::PollOpaque)
    }
}
struct BranchOwner {
    index: usize,
    begins: Arc<Vec<AtomicUsize>>,
    exits: Arc<Vec<AtomicUsize>>,
    job: Option<tokio::task::JoinHandle<()>>,
    fault: HookFault,
    error: Option<ExecutionFailure>,
    opaque: Option<Box<dyn std::any::Any + Send>>,
    _owner_resource: Option<Arc<Resource>>,
}
impl OperatorLifecycle for BranchOwner {
    fn name(&self) -> &str {
        "FANOUT_ACTUAL_EXIT_OWNER"
    }
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        assert_eq!(reason, ExitReason::Canceled);
        self.begins[self.index].fetch_add(1, Ordering::SeqCst);
        if matches!(self.fault, HookFault::BeginOpaque) {
            std::panic::resume_unwind(self.opaque.take().unwrap());
        }
        if matches!(self.fault, HookFault::BeginError) {
            return Err(self.error.take().unwrap());
        }
        Ok(())
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        if let Some(job) = self.job.as_mut() {
            std::task::ready!(Pin::new(job).poll(cx)).expect("branch task returned");
            self.job = None;
        }
        self.exits[self.index].fetch_add(1, Ordering::SeqCst);
        if matches!(self.fault, HookFault::PollOpaque) {
            std::panic::resume_unwind(self.opaque.take().unwrap());
        }
        Poll::Ready(if matches!(self.fault, HookFault::PollError) {
            Err(self.error.take().unwrap())
        } else {
            Ok(())
        })
    }
}
impl SourceKernel for BranchOwner {
    fn start(&self) -> SourceStart {
        SourceStart::Finished
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}
struct Release(Arc<tokio::sync::Semaphore>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}
struct Fixture {
    driver: Driver,
    port: Arc<Port>,
    gate: Release,
    begins: Arc<Vec<AtomicUsize>>,
    exits: Arc<Vec<AtomicUsize>>,
    task_resource: Weak<Resource>,
    task_drops: Arc<AtomicUsize>,
    owner_resource: Weak<Resource>,
    owner_drops: Arc<AtomicUsize>,
    opaque_resource: Weak<Resource>,
    opaque_drops: Arc<AtomicUsize>,
    primary: Arc<AtomicUsize>,
    secondary: Arc<AtomicUsize>,
}
fn fixture(runtime: &tokio::runtime::Runtime, mode: HookFault) -> Fixture {
    let (port, state) = state();
    let gate = Release(Arc::new(tokio::sync::Semaphore::new(0)));
    let task_gate = gate.0.clone();
    let begins = Arc::new(vec![AtomicUsize::new(0), AtomicUsize::new(0)]);
    let exits = Arc::new(vec![AtomicUsize::new(0), AtomicUsize::new(0)]);
    let owner_drops = Arc::new(AtomicUsize::new(0));
    let owner_resource = Arc::new(Resource {
        values: vec![2, 3, 5],
        drops: owner_drops.clone(),
    });
    let owner_weak = Arc::downgrade(&owner_resource);
    let task_drops = Arc::new(AtomicUsize::new(0));
    let task_resource = Arc::new(Resource {
        values: vec![7, 11, 19],
        drops: task_drops.clone(),
    });
    let task_weak = Arc::downgrade(&task_resource);
    let opaque_drops = Arc::new(AtomicUsize::new(0));
    let primary = Arc::new(AtomicUsize::new(0));
    let secondary = Arc::new(AtomicUsize::new(0));
    let (opaque, opaque_weak) = if mode.opaque() {
        let data = Arc::new(Resource {
            values: vec![31, 37, 41],
            drops: opaque_drops.clone(),
        });
        let weak = Arc::downgrade(&data);
        (
            Some(Box::new(Primary {
                resource: ManuallyDrop::new(data),
                drops: primary.clone(),
                secondary: secondary.clone(),
            }) as Box<dyn std::any::Any + Send>),
            weak,
        )
    } else {
        (None, Weak::new())
    };
    let cleanup: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    let first = BranchOwner {
        index: 0,
        begins: begins.clone(),
        exits: exits.clone(),
        job: None,
        fault: mode,
        error: Some(cleanup),
        opaque,
        _owner_resource: Some(owner_resource),
    };
    let second = BranchOwner {
        index: 1,
        begins: begins.clone(),
        exits: exits.clone(),
        job: Some(runtime.spawn(async move {
            let original = task_resource;
            task_gate.acquire().await.unwrap().forget();
            assert_eq!(original.values, [7, 11, 19]);
        })),
        fault: HookFault::None,
        error: None,
        opaque: None,
        _owner_resource: None,
    };
    let branches: Vec<Box<dyn Operator>> =
        vec![Box::new(Source::new(first)), Box::new(Source::new(second))];
    let mut fanout = Fanout::new("actual exit Fanout".into(), branches, ExitRouter, None);
    crate::exec::pipeline::shape::fanout::test_support::prepare_on(&mut fanout, &state);
    let driver = Driver::new(1, vec![Box::new(fanout)], None, vec![], state, None);
    Fixture {
        driver,
        port,
        gate,
        begins,
        exits,
        task_resource: task_weak,
        task_drops,
        owner_resource: owner_weak,
        owner_drops,
        opaque_resource: opaque_weak,
        opaque_drops,
        primary,
        secondary,
    }
}
/// Park on the driver's exit wake, as a runner does.
fn wait_for_exit(driver: &mut Driver) {
    while poll_driver_exit(driver).is_pending() {
        let (wake, observed) = driver.exit_wait();
        let (woken, parked) = std::sync::mpsc::channel();
        let _subscription = wake.subscribe(Arc::new(move || {
            let _ = woken.send(());
        }));
        if wake.generation() == observed {
            parked
                .recv_timeout(Duration::from_secs(5))
                .expect("the returned sibling job wakes the exit");
        }
    }
}

#[test]
fn a_failed_branch_exit_keeps_the_peer_conclusion_and_waits_for_the_sibling_job() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    for mode in [
        HookFault::None,
        HookFault::BeginError,
        HookFault::PollError,
        HookFault::BeginOpaque,
        HookFault::PollOpaque,
    ] {
        let mut f = fixture(&runtime, mode);
        f.port
            .submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
        let peer = f.port.accepted().unwrap();
        assert_eq!(
            f.driver.finish_with_state(DriverState::Canceled),
            DriverState::Canceled
        );
        assert!(poll_driver_exit(&mut f.driver).is_pending());
        for begin in f.begins.iter() {
            assert_eq!(begin.load(Ordering::SeqCst), 1);
        }
        // A branch that panicked in its first hook is not asked again.
        let first_exits = usize::from(!matches!(mode, HookFault::BeginOpaque));
        assert_eq!(f.exits[0].load(Ordering::SeqCst), first_exits);
        assert_eq!(f.exits[1].load(Ordering::SeqCst), 0);
        assert!(
            f.owner_resource.upgrade().is_none(),
            "the ready branch leaves before its sibling"
        );
        assert_eq!(f.owner_drops.load(Ordering::SeqCst), 1);
        assert_eq!(f.task_resource.upgrade().unwrap().values, [7, 11, 19]);
        assert_eq!(f.task_drops.load(Ordering::SeqCst), 0);

        f.gate.0.add_permits(1);
        wait_for_exit(&mut f.driver);
        assert!(f.task_resource.upgrade().is_none());
        assert_eq!(f.task_drops.load(Ordering::SeqCst), 1);
        assert_eq!(f.exits[0].load(Ordering::SeqCst), first_exits);
        assert_eq!(f.exits[1].load(Ordering::SeqCst), 1);
        for begin in f.begins.iter() {
            assert_eq!(begin.load(Ordering::SeqCst), 1);
        }
        assert_eq!(f.driver.terminal(), Some(&DriverState::Canceled));
        assert!(Arc::ptr_eq(&peer, &f.port.accepted().unwrap()));
        assert!(f.port.health.is_healthy());
        assert_eq!(
            f.port.cleanups.load(Ordering::SeqCst),
            usize::from(!matches!(mode, HookFault::None)),
            "one branch reports one cleanup error"
        );
        if mode.opaque() {
            // The payload's own destructor panicked: that second payload is
            // leaked rather than run through the driver.
            assert_eq!(f.primary.load(Ordering::SeqCst), 1);
            assert_eq!(f.secondary.load(Ordering::SeqCst), 0);
            assert_eq!(f.opaque_resource.upgrade().unwrap().values, [31, 37, 41]);
            assert_eq!(f.opaque_drops.load(Ordering::SeqCst), 0);
        }
    }
}
