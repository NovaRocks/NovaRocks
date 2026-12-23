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

use std::sync::Arc;

use crate::exec::pipeline::executor::PreparedPipelineExecution;
use crate::runtime::execution_runtime::ExecutionRuntime;

use crate::runtime::profile::Profiler;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::error::{
    LocalTaskExecutionError, LocalTaskExecutionErrorKind, LocalTaskLaunchError,
    LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
};
use crate::runtime::task::fact::{LocalTaskOutcome, LocalTaskTerminalFact, TaskCancelDetail};
use crate::runtime::task::io::ExchangeFrameTransmitter;
#[cfg(test)]
use crate::runtime::task::io::NoopTaskEventSink;
use crate::runtime::task::io::TaskEventSink;
use crate::runtime::task::io::{ExchangeReceiverPort, UnavailableExchangeReceiverPort};
use crate::runtime::task::resources::{LocalTaskResources, ResourceCleanupFaults};
use crate::runtime::task::runtime_state::{
    RuntimeStateInputs, apply_query_option_overrides, build_runtime_state,
};
use crate::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_types::QueryId;

pub struct LocalTaskPrepareContext {
    profiler: Option<Profiler>,

    runtime_filter: Option<RuntimeFilterSessionRef>,
    exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
    #[cfg(novarocks_dev_controls)]
    exchange_test_observer: Option<Arc<dyn crate::runtime::exchange::TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    task_protocol_test_observer: Option<Arc<dyn crate::runtime::exchange::TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    join_build_control:
        Option<Arc<dyn crate::runtime::join_test_control::JoinBuildPublicationControl>>,
    #[cfg(novarocks_dev_controls)]
    pub(super) content_apply_insert_control:
        Option<crate::runtime::runtime_state::ContentApplyInsertControl>,
    root_result_session: Option<Arc<dyn crate::runtime::task::io::RootResultSession>>,
    event_sink: Arc<dyn TaskEventSink>,
    result_identity: Option<novarocks_execution_types::TaskIdentity>,
    task_control: Option<Arc<crate::runtime::task_control::TaskExecutionControl>>,
    execution_job: bool,
    completion_work: Option<novarocks_execution_types::AdmittedWorkParts<super::ExecutionFailure>>,
    root_sink_dop: Option<i32>,
    execution_runtime: Option<Arc<ExecutionRuntime>>,
    query_memory: Option<crate::runtime::query_memory::QueryMemoryBinding>,
    query_task: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
    exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
    receiver_construction_lifetime: ReceiverConstructionLifetime,
    /// The per-edge send permission this task's push sinks are bound by.
    ///
    /// Absent means the caller runs no closed-edge barrier, which is how
    /// every non-task caller and every test that does not exercise it builds
    /// a context. A task-protocol submission always supplies one, because the
    /// barrier is the only thing that stops a producer from sending to a
    /// destination that has not acknowledged its creation.
    edge_gates: Option<Arc<crate::runtime::task::io::exchange_edge::ExchangeEdgeGates>>,
    #[cfg(test)]
    prepare_failure: Option<PrepareFailurePoint>,
    #[cfg(test)]
    cleanup_faults: ResourceCleanupFaults,
    #[cfg(test)]
    start_failure: Option<StartFailurePoint>,
}

#[derive(Clone, Copy)]
enum ReceiverConstructionLifetime {
    KernelBound,
    RegistrationOwned,
}

type ReceiverConstruction = (
    Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    Option<crate::exec::pipeline::operator::input_construction::ReceiverInputConstructionStopOwner>,
);

#[cfg(test)]
mod tests;

#[cfg(test)]
impl Default for LocalTaskPrepareContext {
    fn default() -> Self {
        Self {
            profiler: None,

            runtime_filter: None,
            exchange_transmitter: crate::runtime::task::io::exchange::discard_exchange_transmitter(
            ),
            #[cfg(novarocks_dev_controls)]
            exchange_test_observer: None,
            #[cfg(novarocks_dev_controls)]
            task_protocol_test_observer: None,
            #[cfg(novarocks_dev_controls)]
            join_build_control: None,
            #[cfg(novarocks_dev_controls)]
            content_apply_insert_control: None,
            edge_gates: None,
            event_sink: Arc::new(NoopTaskEventSink),
            root_result_session: None,
            result_identity: None,
            task_control: None,
            execution_job: false,
            completion_work: None,
            root_sink_dop: None,
            execution_runtime: Some(crate::runtime::execution_runtime::test_execution_runtime()),
            query_memory: None,
            query_task: None,
            exchange_receiver_port:
                crate::runtime::task::io::exchange::in_process_test_exchange_receiver_port(),
            receiver_construction_lifetime: ReceiverConstructionLifetime::KernelBound,
            #[cfg(test)]
            prepare_failure: None,
            #[cfg(test)]
            cleanup_faults: ResourceCleanupFaults::default(),
            #[cfg(test)]
            start_failure: None,
        }
    }
}

#[allow(
    dead_code,
    reason = "Failure-injection builders are retained for fragment lifecycle regression coverage."
)]
impl LocalTaskPrepareContext {
    pub fn new(
        profiler: Option<Profiler>,

        runtime_filter: Option<RuntimeFilterSessionRef>,
        exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
        event_sink: Arc<dyn TaskEventSink>,
        identity: novarocks_execution_types::TaskIdentity,
        control: Arc<crate::runtime::task_control::TaskExecutionControl>,
        completion: novarocks_execution_types::AdmittedWorkParts<super::ExecutionFailure>,
    ) -> Self {
        Self::for_execution_job(
            profiler,
            runtime_filter,
            exchange_transmitter,
            event_sink,
            identity,
            control,
        )
        .with_completion_work(completion)
    }

    pub fn for_execution_job(
        profiler: Option<Profiler>,
        runtime_filter: Option<RuntimeFilterSessionRef>,
        exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
        event_sink: Arc<dyn TaskEventSink>,
        identity: novarocks_execution_types::TaskIdentity,
        control: Arc<crate::runtime::task_control::TaskExecutionControl>,
    ) -> Self {
        Self {
            profiler,
            runtime_filter,
            exchange_transmitter,
            #[cfg(novarocks_dev_controls)]
            exchange_test_observer: None,
            #[cfg(novarocks_dev_controls)]
            task_protocol_test_observer: None,
            #[cfg(novarocks_dev_controls)]
            join_build_control: None,
            #[cfg(novarocks_dev_controls)]
            content_apply_insert_control: None,
            event_sink,
            edge_gates: None,
            root_result_session: None,
            result_identity: Some(identity),
            task_control: Some(control),
            execution_job: true,
            completion_work: None,
            root_sink_dop: None,
            execution_runtime: None,
            query_memory: None,
            query_task: None,
            exchange_receiver_port: Arc::new(UnavailableExchangeReceiverPort),
            receiver_construction_lifetime: ReceiverConstructionLifetime::KernelBound,
            #[cfg(test)]
            prepare_failure: None,
            #[cfg(test)]
            cleanup_faults: ResourceCleanupFaults::default(),
            #[cfg(test)]
            start_failure: None,
        }
    }

    /// Transfer the original NodeExecution reference into this Task's actual
    /// resource retirement path, before CompletionExited can be published.
    pub fn with_query_task_guard(
        mut self,
        guard: crate::runtime::node_execution_resources::NodeExecutionTaskGuard,
    ) -> Self {
        assert!(
            self.query_task.is_none(),
            "one original query Task resource guard"
        );
        self.query_task = Some(guard);
        self
    }

    pub fn with_query_memory(
        mut self,
        binding: Option<crate::runtime::query_memory::QueryMemoryBinding>,
    ) -> Self {
        self.query_memory = binding;
        self
    }

    /// The preparation owner moves these roles before this fragment acquires
    /// an original finisher or publisher. Task handles and joiners cannot
    /// create another registration authority.
    pub fn with_completion_work(
        mut self,
        admitted_work: novarocks_execution_types::AdmittedWorkParts<super::ExecutionFailure>,
    ) -> Self {
        assert!(
            self.completion_work.is_none(),
            "one original completion role set"
        );
        self.execution_job = false;
        self.completion_work = Some(admitted_work);
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_join_build_control(
        mut self,
        control: Option<Arc<dyn crate::runtime::join_test_control::JoinBuildPublicationControl>>,
    ) -> Self {
        self.join_build_control = control;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_content_apply_insert_control(
        mut self,
        control: crate::runtime::runtime_state::ContentApplyInsertControl,
    ) -> Self {
        self.content_apply_insert_control = Some(control);
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_exchange_test_observer(
        mut self,
        observer: Option<Arc<dyn crate::runtime::exchange::TestEventObserver>>,
    ) -> Self {
        self.exchange_test_observer = observer;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_task_protocol_test_observer(
        mut self,
        observer: Arc<dyn crate::runtime::exchange::TestEventObserver>,
    ) -> Self {
        self.task_protocol_test_observer = Some(observer);
        self
    }

    pub fn with_execution_runtime(mut self, runtime: Arc<ExecutionRuntime>) -> Self {
        self.execution_runtime = Some(runtime);
        self
    }

    /// tasks keep authorized ingress alive until their inbound gate
    /// retires the registration, independently of local kernel quiescence.
    pub fn with_registration_owned_exchange_receivers(mut self) -> Self {
        self.receiver_construction_lifetime = ReceiverConstructionLifetime::RegistrationOwned;
        self
    }

    pub(super) fn receiver_construction(
        &self,
        runtime_state: &RuntimeState,
    ) -> Result<ReceiverConstruction, crate::exec::pipeline::operator::ConstructionFailure> {
        use crate::exec::pipeline::operator::input_construction::{
            try_task_input_construction_factory, try_task_receiver_input_construction_factory,
        };
        let profile = crate::exec::pipeline::pipeline::representation_construction_profile()?;
        match self.receiver_construction_lifetime {
            ReceiverConstructionLifetime::KernelBound => try_task_input_construction_factory(
                profile,
                #[cfg(any(test, novarocks_dev_controls))]
                None,
                runtime_state.error_state(),
            )
            .map(|factory| (factory, None)),
            ReceiverConstructionLifetime::RegistrationOwned => {
                try_task_receiver_input_construction_factory(
                    profile,
                    #[cfg(any(test, novarocks_dev_controls))]
                    None,
                    runtime_state.error_state(),
                )
                .map(|(factory, stop)| (factory, Some(stop)))
            }
        }
    }

    /// Binds this fragment's push sinks to the per-edge send permission its
    /// task holds.
    ///
    /// Every frozen edge starts closed, so a sink built without this sends the
    /// moment it has rows and the barrier exists only on paper.
    pub fn with_edge_gates(
        mut self,
        gates: Arc<crate::runtime::task::io::exchange_edge::ExchangeEdgeGates>,
    ) -> Self {
        self.edge_gates = Some(gates);
        self
    }

    /// The host supplies the Root session for this Task and frozen contract.
    pub fn with_root_result_session(
        mut self,
        session: Arc<dyn crate::runtime::task::io::RootResultSession>,
    ) -> Self {
        self.root_result_session = Some(session);
        self
    }

    pub fn with_task_control(
        mut self,
        control: Arc<crate::runtime::task_control::TaskExecutionControl>,
    ) -> Self {
        self.task_control = Some(control);
        self
    }

    pub fn with_result_identity(
        mut self,
        identity: novarocks_execution_types::TaskIdentity,
    ) -> Self {
        self.result_identity = Some(identity);
        self
    }

    pub fn with_exchange_receiver_port(mut self, port: Arc<dyn ExchangeReceiverPort>) -> Self {
        self.exchange_receiver_port = port;
        self
    }

    fn cleanup_faults(&self) -> ResourceCleanupFaults {
        #[cfg(test)]
        {
            self.cleanup_faults.clone()
        }
        #[cfg(not(test))]
        {
            ResourceCleanupFaults::default()
        }
    }

    #[cfg(test)]
    fn with_prepare_failure(mut self, failure: PrepareFailurePoint) -> Self {
        self.prepare_failure = Some(failure);
        self
    }

    #[cfg(test)]
    fn with_cleanup_failure(
        mut self,
        resource: crate::runtime::task::resources::ResourceKind,
    ) -> Self {
        self.cleanup_faults = self.cleanup_faults.with_failure(resource);
        self
    }

    fn fail_if_injected(&self, point: PrepareFailurePoint) -> Result<(), LocalTaskLaunchError> {
        #[cfg(test)]
        if self.prepare_failure == Some(point) {
            return Err(LocalTaskLaunchError::from_failure(
                LocalTaskLaunchStage::Register,
                LocalTaskLaunchErrorKind::ResourceUnavailable,
                novarocks_functions::KernelFailure::Internal(
                    novarocks_functions::KernelDiagnostic::new(point.detail()),
                )
                .into(),
            ));
        }
        let _ = point;
        Ok(())
    }

    #[cfg(test)]
    fn with_start_failure(mut self, failure: StartFailurePoint) -> Self {
        self.start_failure = Some(failure);
        self
    }

    fn start_failure(&self) -> Option<StartFailurePoint> {
        #[cfg(test)]
        {
            self.start_failure
        }
        #[cfg(not(test))]
        {
            None
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrepareFailurePoint {
    AfterResult,
    AfterExchange,
}

#[allow(
    dead_code,
    reason = "Failure-point descriptions are retained for lifecycle fault-injection diagnostics."
)]
impl PrepareFailurePoint {
    const fn detail(self) -> &'static str {
        match self {
            Self::AfterResult => "injected failure after result registration",
            Self::AfterExchange => "injected failure after exchange registration",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    dead_code,
    reason = "Start failure injection remains available for lifecycle regression coverage."
)]
enum StartFailurePoint {
    AfterSubmit,
}

#[allow(
    dead_code,
    reason = "Failure-point descriptions are retained for lifecycle fault-injection diagnostics."
)]
impl StartFailurePoint {
    const fn detail(self) -> &'static str {
        match self {
            Self::AfterSubmit => "injected partial start failure",
        }
    }
}

type LocalTaskSuccessValidator = Box<dyn FnOnce() -> super::ExecutionResult<()> + Send + 'static>;

#[allow(
    dead_code,
    reason = "The dormant handle retains fault-injection state for lifecycle regression coverage."
)]
pub struct PreparedTaskExecution {
    prepared: PreparedPipelineExecution,
    resources: LocalTaskResources,
    query_id: QueryId,
    task_key: novarocks_cluster_types::UniqueId,
    profiler: Option<Profiler>,
    /// This fragment's memory tracker, carried so the terminal profile can
    /// report the hierarchy the fragment actually charged against.
    start_failure: Option<StartFailurePoint>,
    admitted_completion: Option<(
        novarocks_execution_types::SettlementPermit<super::ExecutionFailure>,
        novarocks_execution_types::CompletionWork,
    )>,
    success_validator: Option<LocalTaskSuccessValidator>,
}

#[derive(Debug)]
enum PreparedDrainRefusal {
    MissingOwner,
    BeforeConclusion,
}
impl std::fmt::Display for PreparedDrainRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MissingOwner => "stopped preparation drain has no original dormant owner",
            Self::BeforeConclusion => {
                "prepared work drain requires its original accepted stop conclusion"
            }
        })
    }
}
impl std::error::Error for PreparedDrainRefusal {}
impl novarocks_failure_types::FailureProjection for PreparedDrainRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use super::ExecutionReason as R;
        let reason = match self {
            Self::MissingOwner => R::PreparedDrainMissingOwner,
            Self::BeforeConclusion => R::PreparedDrainBeforeConclusion,
        };
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            reason.reason(),
        )
    }
}

impl PreparedTaskExecution {
    /// Extend the original post-stop, pre-settlement success validation. This
    /// author checks facts only; the original Task owner still decides the
    /// outcome. Validators compose instead of replacing earlier obligations.
    pub fn with_success_validator(
        mut self,
        validator: impl FnOnce() -> super::ExecutionResult<()> + Send + 'static,
    ) -> Self {
        let previous = self.success_validator.take();
        self.success_validator = Some(Box::new(move || {
            if let Some(previous) = previous {
                previous()?;
            }
            validator()
        }));
        self
    }
    /// Transfer the original already-stopped prepared work to the existing
    /// executor cleanup path. A refusal leaves the caller's owner untouched.
    /// This does not activate producers or author another Task conclusion.
    pub fn try_drain_stopped(
        slot: &mut Option<Self>,
    ) -> super::ExecutionResult<RunningTaskExecution> {
        let dormant = slot.as_ref().ok_or_else(|| {
            super::ExecutionFailure::from_domain(PreparedDrainRefusal::MissingOwner)
        })?;
        if !dormant.prepared.failure_control().is_stopped() {
            return Err(super::ExecutionFailure::from_domain(
                PreparedDrainRefusal::BeforeConclusion,
            ));
        }
        let dormant = slot.take().expect("the checked original dormant owner");
        Ok(dormant.start())
    }
    /// Transfer the same physical registrations to the task's inbound-close
    /// owner before installation. Without this explicit transfer the fragment
    /// retains its original terminal cleanup and preparation rollback.
    pub fn take_exchange_retirement(
        &mut self,
    ) -> Option<super::resources::ExchangeReceiverRetirement> {
        self.resources.take_exchange_retirement()
    }

    pub const fn submitted_driver_count(&self) -> usize {
        self.prepared.submitted_driver_count()
    }

    /// Move every resource into the execution job before invoking any
    /// driver code. The sender is installed even for an empty group.
    pub fn into_execution_job(
        self,
        stopped: tokio::sync::oneshot::Sender<super::ExecutionResult<()>>,
    ) -> JobTaskExecution {
        debug_assert!(self.admitted_completion.is_none());
        JobTaskExecution {
            control: self.prepared.failure_control(),
            dormant: Some(self.prepared),
            running: None,
            resources: self.resources,
            query_id: self.query_id,
            task_key: self.task_key,
            profiler: self.profiler,
            validator: self.success_validator,
            stopped: Some(stopped),
        }
    }

    pub fn start(self) -> RunningTaskExecution {
        #[cfg(test)]
        let initial_failure = self.start_failure.map(|failure| {
            super::ExecutionFailure::from(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new(failure.detail()),
            ))
        });
        #[cfg(not(test))]
        let initial_failure = None;
        self.start_with_initial_failure(initial_failure)
    }

    /// Enter the running lifecycle with a terminal execution failure already latched.
    ///
    /// Drivers are still submitted and drained through the normal terminal-fact path.
    pub fn start_failed(self, error: impl Into<super::ExecutionFailure>) -> RunningTaskExecution {
        self.start_with_initial_failure(Some(error.into()))
    }

    fn start_with_initial_failure(
        self,
        initial_failure: Option<super::ExecutionFailure>,
    ) -> RunningTaskExecution {
        let Self {
            prepared,
            resources,
            query_id,
            task_key,
            profiler,

            admitted_completion,
            success_validator,
            ..
        } = self;
        let (settlement, publisher_work) = admitted_completion.expect("admitted completion owner");
        let control = prepared.failure_control();
        let finisher = prepared.resources_finisher();
        let lifecycle = Arc::new(RunningTaskLifecycle {
            control: Arc::clone(&control),
            state: std::sync::Mutex::new(RunningTaskState {
                resources: Some(resources.into_runtime()),
                pipeline_result: None,
                interrupt: None,
                advancing: false,
                terminal: None,
            }),
            terminal_cv: std::sync::Condvar::new(),
            publisher: crate::exec::pipeline::global_driver_executor::completion_custody::OnceCustody::from_admitted(
                crate::exec::pipeline::global_driver_executor::completion_custody::CompletionKind::TerminalPublisher,
                publisher_work,
            ),
            settlement: std::sync::Mutex::new(Some(settlement)),
            finisher: Arc::downgrade(&finisher),
            query_id,
            task_key,
            profiler,

        });
        let lifecycle_on_stop = Arc::clone(&lifecycle);
        bind_group_stop(&prepared, success_validator, move |result| {
            lifecycle_on_stop.settle_after_stop(result)
        });
        let pipeline = match initial_failure {
            Some(error) => prepared.start_failed(error),
            None => prepared.start(),
        };
        RunningTaskExecution {
            inner: Arc::new(RunningTaskInner {
                pipeline,
                lifecycle,
            }),
        }
    }
}

fn bind_group_stop(
    prepared: &PreparedPipelineExecution,
    mut validator: Option<LocalTaskSuccessValidator>,
    mut notify: impl FnMut(super::ExecutionResult<()>) -> bool + Send + 'static,
) {
    use crate::exec::pipeline::global_driver_executor::{
        DriverGroupStoppedFact, completion_custody::Callback,
    };
    let control = prepared.failure_control();
    let mut callback: Option<Callback<DriverGroupStoppedFact>> = Some(Box::new(move |stopped| {
        let mut result = stopped.conclusion();
        // An existing termination keeps its source. An originating validation
        // failure must reach the writer before it receives the stopped fact.
        if result.is_ok()
            && !control.is_stopped()
            && let Some(validate) = validator.take()
            && let Err(cause) = validate()
        {
            control.set_error(cause.clone());
            result = Err(cause);
        }
        notify(result)
    }));
    prepared
        .bind_resources_finisher(&mut callback)
        .expect("one resource owner per dormant fragment");
}

/// Owned exclusively by one execution job. The driver callback never touches
/// these resources and cannot race cancellation or resource retirement.
pub struct JobTaskExecution {
    control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    dormant: Option<PreparedPipelineExecution>,
    running: Option<crate::exec::pipeline::executor::RunningPipelineExecution>,
    resources: LocalTaskResources,
    query_id: QueryId,
    task_key: novarocks_cluster_types::UniqueId,
    profiler: Option<Profiler>,
    validator: Option<LocalTaskSuccessValidator>,
    stopped: Option<tokio::sync::oneshot::Sender<super::ExecutionResult<()>>>,
}

impl JobTaskExecution {
    fn bind(&mut self, validate: bool) -> PreparedPipelineExecution {
        let prepared = self.dormant.take().expect("one activation per Task");
        let mut stopped = self.stopped.take();
        let validator = if validate {
            self.validator.take()
        } else {
            None
        };
        bind_group_stop(&prepared, validator, move |result| {
            let _ = stopped.take().expect("one group stop").send(result);
            true
        });
        prepared
    }

    pub fn start(&mut self, initial_failure: Option<super::ExecutionFailure>) {
        if self.control.is_stopped() {
            self.finish_without_start();
            return;
        }
        let prepared = self.bind(true);
        self.running = Some(match initial_failure {
            Some(error) => prepared.start_failed(error),
            None => prepared.start(),
        });
    }

    /// A panic before activation still owes a group-stop signal. Once bound,
    /// the existing group alone owns that signal.
    pub fn recover_activation(&mut self) {
        if self.dormant.is_some() {
            self.finish_without_start();
        }
    }

    pub fn finish_without_start(&mut self) {
        self.bind(false).finish_without_start();
    }

    pub fn interrupt(&mut self, reason: &str) {
        self.resources.interrupt(reason);
    }

    /// After a failed preparation the dormant group was never installed.
    /// Its resource disposition is rollback even if the writer has not
    /// processed the failure proposal yet.
    pub fn rollback(mut self) {
        for error in self.resources.rollback() {
            self.control.report_cleanup(&error);
        }
    }

    /// The writer has consumed every preceding proposal. Consult its current
    /// published decision here, including a stop after the group went idle.
    pub fn retire(mut self, stopped: super::ExecutionResult<()>) -> LocalTaskTerminalFact {
        let outcome = outcome_from_result(stopped, &self.control);
        self.resources.retire(&outcome);
        LocalTaskTerminalFact::new(
            self.query_id,
            self.task_key,
            outcome,
            self.profiler.as_ref().map(Profiler::to_tree),
        )
    }
}

#[derive(Clone)]
pub struct RunningTaskExecution {
    inner: Arc<RunningTaskInner>,
}

struct RunningTaskInner {
    pipeline: crate::exec::pipeline::executor::RunningPipelineExecution,
    lifecycle: Arc<RunningTaskLifecycle>,
}

struct RunningTaskLifecycle {
    control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    state: std::sync::Mutex<RunningTaskState>,
    terminal_cv: std::sync::Condvar,
    settlement: std::sync::Mutex<
        Option<novarocks_execution_types::SettlementPermit<super::ExecutionFailure>>,
    >,
    publisher: Arc<
        crate::exec::pipeline::global_driver_executor::completion_custody::OnceCustody<
            LocalTaskTerminalFact,
        >,
    >,
    finisher: std::sync::Weak<
        crate::exec::pipeline::global_driver_executor::completion_custody::OnceCustody<
            crate::exec::pipeline::global_driver_executor::DriverGroupStoppedFact,
        >,
    >,
    query_id: QueryId,
    task_key: novarocks_cluster_types::UniqueId,
    profiler: Option<Profiler>,
}

struct RunningTaskState {
    resources: Option<super::resources::RuntimeTaskResources>,
    pipeline_result: Option<super::ExecutionResult<()>>,
    interrupt: Option<String>,
    advancing: bool,
    terminal: Option<LocalTaskTerminalFact>,
}

/// The sole application publisher, distinct from the original resource finisher.
pub type LocalTaskTerminalPublisher = Box<dyn FnMut(&LocalTaskTerminalFact) + Send + 'static>;

// A foreign call may unwind through advance. Restore the original bounded
// resource cells before the outer named finisher catches that unwind.
struct ResourceLoan<'a> {
    owner: &'a RunningTaskLifecycle,
    resources: Option<super::resources::RuntimeTaskResources>,
    active: bool,
}
impl Drop for ResourceLoan<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.owner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.resources = self.resources.take();
        state.advancing = false;
    }
}

impl RunningTaskExecution {
    pub fn task_key(&self) -> novarocks_cluster_types::UniqueId {
        self.inner.lifecycle.task_key
    }
    pub fn submitted_driver_count(&self) -> usize {
        self.inner.pipeline.submitted_driver_count()
    }
    pub fn cancel(&self, reason: TaskCancelDetail) {
        if self.stopped_fact().is_some() {
            return;
        }
        self.inner.pipeline.cancel(reason.clone());
        self.inner.lifecycle.interrupt(reason.detail());
    }
    pub fn join(&self) -> LocalTaskTerminalFact {
        // The original once-only finisher owns settlement and resource
        // retirement. A waiter observes its result rather than registering a
        // second finisher (including when several handles join concurrently).
        let _ = self.inner.pipeline.join();
        let mut state = self
            .inner
            .lifecycle
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Unknown resource exit is not a terminal fact. Its original scope is
        // retained and process health closes admission; elapsed time is no proof.
        loop {
            if let Some(fact) = &state.terminal {
                return fact.clone();
            }
            state = self
                .inner
                .lifecycle
                .terminal_cv
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
    /// A hint from the current published state, which can lag handed-off
    /// proposals. Only the settled lifecycle publishes a terminal outcome.
    pub fn conclusion(&self) -> Option<LocalTaskOutcome> {
        self.inner
            .pipeline
            .conclusion()
            .map(|result| outcome_from_result(result, &self.inner.lifecycle.control))
    }
    pub fn stopped_fact(&self) -> Option<LocalTaskTerminalFact> {
        self.inner
            .lifecycle
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminal
            .clone()
    }
    #[cfg(test)]
    fn bind_test_publisher(&self, publisher: impl FnMut(&LocalTaskTerminalFact) + Send + 'static) {
        let mut publisher: Option<LocalTaskTerminalPublisher> = Some(Box::new(publisher));
        self.bind_terminal_publisher(&mut publisher)
            .expect("one publisher per independent test fragment");
    }

    /// Bind exactly one publisher. Rejection preserves the caller slot.
    pub fn bind_terminal_publisher(
        &self,
        publisher: &mut Option<LocalTaskTerminalPublisher>,
    ) -> super::ExecutionResult<()> {
        self.inner
            .lifecycle
            .publisher
            .bind_notification(publisher)?;
        if let Some(fact) = self.stopped_fact() {
            self.inner
                .lifecycle
                .publisher
                .invoke(&fact, &self.inner.lifecycle.control);
        }
        Ok(())
    }
}

impl RunningTaskLifecycle {
    fn interrupt(self: &Arc<Self>, reason: &str) {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.terminal.is_some() {
                return;
            }
            if state.interrupt.is_none() {
                state.interrupt = Some(reason.to_owned());
            }
        }
        self.advance();
    }

    // Design: ADR-0193 (docs/adr/ADR-0193-task-conclusion-proposals-and-settled-points.md)
    fn settle_after_stop(self: &Arc<Self>, result: super::ExecutionResult<()>) -> bool {
        let permit = self
            .settlement
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(permit) = permit else {
            return self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .terminal
                .is_some();
        };
        let lifecycle = Arc::clone(self);
        let continuation: novarocks_execution_types::SettledContinuation<super::ExecutionFailure> =
            Box::new(move |_snapshot| {
                // Settlement is a barrier, not a frozen outcome. Retirement keeps
                // reading the current owner snapshot at the actual decision point.
                lifecycle.finish_from_stopped(result);
            });
        permit.register(continuation);
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminal
            .is_some()
    }

    fn finish_from_stopped(self: &Arc<Self>, result: super::ExecutionResult<()>) -> bool {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.terminal.is_some() {
                return true;
            }
            if state.pipeline_result.is_none() {
                state.pipeline_result = Some(result);
            }
        }
        self.advance();
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminal
            .is_some()
    }

    fn advance(self: &Arc<Self>) {
        let resources = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.advancing || state.terminal.is_some() {
                return;
            }
            state.advancing = true;
            state.resources.take()
        };
        let mut loan = ResourceLoan {
            owner: self,
            resources,
            active: true,
        };
        loop {
            let (interrupt, result) = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                (state.interrupt.take(), state.pipeline_result.clone())
            };
            let Some(resources) = loan.resources.as_mut() else {
                return;
            };
            if let Some(reason) = interrupt {
                resources.interrupt(&reason, &self.control);
            }
            if let Some(result) = result {
                let outcome = outcome_from_result(result, &self.control);
                if !resources.retire(&outcome, &self.control) {
                    return;
                }

                let fact = LocalTaskTerminalFact::new(
                    self.query_id,
                    self.task_key,
                    outcome,
                    self.profiler.as_ref().map(Profiler::to_tree),
                );
                {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    state.terminal = Some(fact.clone());
                    self.terminal_cv.notify_all();
                }
                drop(loan);
                // Terminal publication is metadata; its failure cannot revoke
                // either physical pipeline proof or retired resource proof.
                self.publisher.invoke(&fact, &self.control);
                if let Some(finisher) = self.finisher.upgrade() {
                    finisher.complete_deferred(&self.control);
                }
                return;
            }
            // If cancellation or stop raced the loan, consume that request in
            // this original scope. The check and loan return share the mutex.
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.interrupt.is_some() || state.pipeline_result.is_some() {
                continue;
            }
            state.resources = loan.resources.take();
            state.advancing = false;
            loan.active = false;
            drop(state);
            return;
        }
    }
}

fn outcome_from_result(
    result: super::ExecutionResult<()>,
    control: &crate::runtime::runtime_state::RuntimeErrorState,
) -> LocalTaskOutcome {
    use novarocks_execution_types::{TaskConclusion, TerminationDetail};
    if let Some(accepted) = control.task_conclusion() {
        match accepted.neutral().conclusion() {
            TaskConclusion::Terminated(TerminationDetail::Failed(_)) => {
                return LocalTaskOutcome::Failed(LocalTaskExecutionError::from_failure(
                    LocalTaskExecutionErrorKind::Pipeline,
                    accepted
                        .originating_failure()
                        .expect("accepted failure has its actual source")
                        .clone(),
                ));
            }
            TaskConclusion::Terminated(TerminationDetail::Canceled(reason)) => {
                return LocalTaskOutcome::Cancelled {
                    reason: TaskCancelDetail::new(reason.as_str()),
                };
            }
            TaskConclusion::Terminated(TerminationDetail::Aborted(reason)) => {
                return LocalTaskOutcome::Cancelled {
                    reason: TaskCancelDetail::new(reason.as_str()),
                };
            }
            TaskConclusion::Succeeded => {}
        }
    }
    match result {
        Ok(()) => LocalTaskOutcome::Succeeded,
        Err(error) => {
            // Only this local controller's exact typed stop cause supplies a
            // local cancellation annotation. No text/class or parallel latch
            // can turn another originating failure into cancellation.
            if let super::ExecutionFailureCause::Domain(source) = error.cause()
                && let Some(reason) = source.downcast_ref::<TaskCancelDetail>()
            {
                return LocalTaskOutcome::Cancelled {
                    reason: reason.clone(),
                };
            }
            LocalTaskOutcome::Failed(LocalTaskExecutionError::from_failure(
                LocalTaskExecutionErrorKind::Pipeline,
                error,
            ))
        }
    }
}

impl Drop for RunningTaskInner {
    fn drop(&mut self) {
        if self
            .lifecycle
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminal
            .is_none()
        {
            let reason = TaskCancelDetail::new("running fragment handle dropped");
            self.pipeline.cancel(reason.clone());
            self.lifecycle.interrupt(reason.detail());
        }
    }
}

#[path = "compiled_prepare.rs"]
pub(super) mod compiled_prepare;
pub use compiled_prepare::{
    CompiledTaskSubmission, CompiledWriterBindings, compiled_sink_kind, prepare_compiled_task,
    prepare_compiled_task_with_metadata_host,
};

#[cfg(test)]
fn compiled_root_result_context_fixture() -> LocalTaskPrepareContext {
    let mut context = tests::BoundedRootSession::new().context();
    context.root_sink_dop = Some(1);
    context
}

#[cfg(test)]
pub(crate) fn scan_root_session_for_test(
    task: novarocks_execution_types::TaskIdentity,
) -> Arc<dyn crate::runtime::task::io::RootResultSession> {
    tests::BoundedRootSession::for_task(task, true, None)
}

#[cfg(test)]
mod typed_failure_tests {
    use super::*;
    use novarocks_functions::{KernelDiagnostic, KernelFailure};
    #[test]
    fn typed_failure_fragment_outcome_preserves_original_cause_and_source() {
        for cause in [
            KernelFailure::Cancelled,
            KernelFailure::DeadlineExceeded,
            KernelFailure::ResourceExhausted,
            KernelFailure::InstanceFailed,
            KernelFailure::Internal(KernelDiagnostic::new("internal")),
            KernelFailure::InvalidProgram(KernelDiagnostic::new("invalid")),
            KernelFailure::Operational(KernelDiagnostic::new("operational")),
        ] {
            let LocalTaskOutcome::Failed(error) = outcome_from_result(
                Err(cause.clone().into()),
                &crate::runtime::runtime_state::RuntimeErrorState::default(),
            ) else {
                panic!("unrequested kernel cancellation remains a failure");
            };
            assert_eq!(error.kind(), LocalTaskExecutionErrorKind::Pipeline);
            assert_eq!(
                error.cause().cause(),
                &super::super::ExecutionFailureCause::Kernel(cause.clone())
            );
            assert_eq!(
                std::error::Error::source(&error)
                    .unwrap()
                    .source()
                    .unwrap()
                    .downcast_ref::<KernelFailure>(),
                Some(&cause)
            );
        }
    }
    #[test]
    fn fragment_outcome_uses_the_actual_task_acceptance_in_both_cancel_failure_orders() {
        use crate::runtime::{runtime_state::RuntimeErrorState, task_control::test_support::Owner};
        use novarocks_execution_types::{
            AbortCause, CancelReason, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
        };
        let owner = Owner::new();
        let control =
            RuntimeErrorState::for_task(Arc::new(owner.view(TaskFailurePhase::Execution)));
        owner.submit(TaskConclusionProposal::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let late: super::super::ExecutionFailure = KernelFailure::ResourceExhausted.into();
        control.set_error(late.clone());
        assert_eq!(
            outcome_from_result(Err(late), &control),
            LocalTaskOutcome::Cancelled {
                reason: TaskCancelDetail::new(CancelReason::UpstreamNoLongerNeeded.as_str())
            }
        );
        let owner = Owner::new();
        let control =
            RuntimeErrorState::for_task(Arc::new(owner.view(TaskFailurePhase::Execution)));
        let original: super::super::ExecutionFailure = KernelFailure::ResourceExhausted.into();
        control.set_error(original.clone());
        owner.submit(TaskConclusionProposal::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let observation: super::super::ExecutionFailure =
            TaskCancelDetail::new("late stand-down").into();
        let LocalTaskOutcome::Failed(failure) = outcome_from_result(Err(observation), &control)
        else {
            panic!("the originating resource failure must remain primary");
        };
        assert!(failure.cause().same_occurrence(&original));
        let owner = Owner::new();
        let control =
            RuntimeErrorState::for_task(Arc::new(owner.view(TaskFailurePhase::Execution)));
        owner.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
        let observation = control.error().unwrap();
        assert!(matches!(
            outcome_from_result(Err(observation), &control),
            LocalTaskOutcome::Cancelled { .. }
        ));
        let original: super::super::ExecutionFailure = KernelFailure::ResourceExhausted.into();
        control.set_error(original.clone());
        let LocalTaskOutcome::Failed(failure) = outcome_from_result(Ok(()), &control) else {
            panic!("legal refinement reads the actual shared origin");
        };
        assert!(failure.cause().same_occurrence(&original));
    }
    #[test]
    fn local_fragment_stop_annotation_belongs_only_to_its_exact_typed_cause() {
        let control = crate::runtime::runtime_state::RuntimeErrorState::default();
        let reason = TaskCancelDetail::new("local owner stopped");
        assert_eq!(
            outcome_from_result(Err(reason.clone().into()), &control),
            LocalTaskOutcome::Cancelled { reason }
        );
        assert!(matches!(
            outcome_from_result(Err(KernelFailure::ResourceExhausted.into()), &control),
            LocalTaskOutcome::Failed(_)
        ));
        assert_eq!(
            outcome_from_result(Ok(()), &control),
            LocalTaskOutcome::Succeeded
        );
    }
}
