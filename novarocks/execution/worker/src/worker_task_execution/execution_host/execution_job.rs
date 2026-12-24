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

//! One execution job retains the kernel through actual group stop and cleanup.
//! Task endpoints carry only the identity needed to address the installed receiver.

use super::*;
use crate::worker_task_execution::prepared_owner::ResourceRollback;
use novarocks_execution::runtime::{
    task::handle::{JobTaskExecution, StartOutcome},
    task_control::TaskExecutionControl,
};
use novarocks_execution_types::{
    TaskConclusion, TaskDomainApplication, TaskOperationId, TerminationDetail,
};
use novarocks_worker::{
    ExecutionOutcome, PreparationFailure, PreparationRollback, PreparationWork, PreparedTask,
    PreparedTaskInstallation, StoppedExecution, TaskEndpoints, TaskIngressRetirement,
    TaskTerminalIntent,
};
use std::task::{Context, Poll};
use tokio::sync::oneshot;

struct Endpoints {
    host: Arc<WorkerTaskExecutionHost>,
    descriptor: Arc<TaskDescriptor>,
}

impl Endpoints {
    fn runtime(&self) -> Arc<TaskRuntime> {
        self.host
            .task_runtime(self.descriptor.identity())
            .expect("installed Task receiver")
    }

    fn apply(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        self.host.apply_domain(&self.descriptor, domain, operation)
    }
}

impl TaskEndpoints for Endpoints {
    fn open_edges(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        assert!(matches!(domain, TaskDomainUpdate::OpenExchangeEdges { .. }));
        self.apply(domain, operation)
    }

    fn withdraw(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        assert!(matches!(
            domain,
            TaskDomainUpdate::CloseExchangeDestination { .. }
        ));
        self.apply(domain, operation)
    }

    fn apply_splits(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        assert!(matches!(domain, TaskDomainUpdate::SplitAssignment(_)));
        self.apply(domain, operation)
    }

    fn apply_filter(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        assert!(matches!(domain, TaskDomainUpdate::TaskDynamicFilter { .. }));
        self.apply(domain, operation)
    }
}

/// Preparation owns the child before the first Root can be born. On failure
/// the execution job receives the same child and any installed receiver.
struct Preparation {
    endpoints: Arc<Endpoints>,
    child: Option<Arc<PreparedResources>>,
}

impl Preparation {
    fn prepare(
        &mut self,
        work: PreparationWork,
        stop: &StopToken,
        #[cfg(any(test, novarocks_dev_controls))] observe: Option<InstallObserver>,
    ) -> Result<Arc<dyn PreparedTask>, HostRejection> {
        let PreparationWork {
            descriptor,
            input,
            view,
            control,
            scan_sources,
            statistics,
            dynamic_filters,
            final_statistics,
            exit_wake,
            ..
        } = work;
        let host = &self.endpoints.host;
        let installation = host.prepare_and_install(
            &descriptor,
            input,
            PreparationInputs {
                view,
                control: control.clone(),
                scan_sources,
                readiness: exit_wake,

                statistics,
                dynamic_filters,
                final_statistics,

                stop: stop.clone(),
            },
            |child| {
                self.child = Some(child);
                Ok(())
            },
        );
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(observe) = observe {
            observe(&installation)?;
        }
        let installation = installation?;
        host.capabilities.install(descriptor.clone())?;
        let runtime = self.endpoints.runtime();
        #[cfg(novarocks_dev_controls)]
        let injected = host.claim_execution_failure(descriptor.identity(), &runtime)?;
        host.bind_feedback(&descriptor, &runtime);
        let (send, receive) = oneshot::channel();
        let kernel = runtime.preparation.take_for_job().into_execution_job(send);
        Ok(Arc::new(Prepared {
            endpoints: self.endpoints.clone(),
            control,
            installation: Mutex::new(Some(installation)),
            stopped: Mutex::new(Some(receive)),
            kernel: Mutex::new(Some(kernel)),
            #[cfg(novarocks_dev_controls)]
            injected,
        }))
    }
}

/// What a failed preparation leaves behind. The execution job polls it.
struct Rollback {
    preparation: Preparation,
    resources: Option<ResourceRollback>,
    // An arbitrary payload is destroyed after the resources have left.
    _panic: Option<Box<dyn std::any::Any + Send>>,
}

impl Rollback {
    /// Stop the runtime and withdraw the receiver before anything is destroyed.
    fn begin(preparation: &Preparation, child: &PreparedResources) -> ResourceRollback {
        let Endpoints { host, descriptor } = preparation.endpoints.as_ref();
        if let Some(runtime) = host.task_runtime(descriptor.identity()) {
            runtime.stop.request_stop();
            if let Some(channel) = &runtime.root_channel {
                channel.close(
                    novarocks_execution_types::root_lifetime::RootRetentionClose::NodeExecutionAborted,
                );
            }
            // Revoke peer admission before disposing any receiver.
            if let Err(error) = host.retire_task_receiver(descriptor, TaskIngressRetirement::Remove)
            {
                tracing::warn!(task=%descriptor.identity(), %error, "Task rollback failed to retire its receiver");
            }
        }
        child.begin_rollback()
    }
}

impl PreparationRollback for Rollback {
    fn poll_rollback(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Self {
            preparation,
            resources,
            ..
        } = self;
        let Some(child) = &preparation.child else {
            return Poll::Ready(());
        };
        child.observe(|| {
            resources
                .get_or_insert_with(|| Self::begin(preparation, child))
                .poll(cx)
        })
    }
}

#[cfg(any(test, novarocks_dev_controls))]
type InstallObserver = Box<
    dyn FnOnce(&Result<PreparedTaskInstallation, HostRejection>) -> Result<(), HostRejection>
        + Send,
>;
impl WorkerTaskExecutionHost {
    pub(crate) fn prepare_observed(
        self: Arc<Self>,
        work: PreparationWork,
        stop: &StopToken,
        #[cfg(any(test, novarocks_dev_controls))] observe: Option<InstallObserver>,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        let mut preparation = Preparation {
            endpoints: Arc::new(Endpoints {
                host: self,
                descriptor: work.descriptor.clone(),
            }),
            child: None,
        };
        let prepared = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            preparation.prepare(
                work,
                stop,
                #[cfg(any(test, novarocks_dev_controls))]
                observe,
            )
        }));
        let (failure, panic) = match prepared {
            Ok(Ok(prepared)) => return Ok(prepared),
            Ok(Err(failure)) => (failure, None),
            Err(payload) => (
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::PreparationPanicked,
                    "Task preparation panicked",
                )),
                Some(payload),
            ),
        };
        Err(PreparationFailure {
            failure,
            rollback: Some(Box::new(Rollback {
                preparation,
                resources: None,
                _panic: panic,
            })),
        })
    }
}
impl novarocks_worker::TaskPreparer for WorkerTaskExecutionHost {
    fn prepare(
        self: Arc<Self>,
        work: PreparationWork,
        stop: &StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        self.prepare_observed(
            work,
            stop,
            #[cfg(any(test, novarocks_dev_controls))]
            None,
        )
    }
    fn close_node_execution_admission(&self, node: NodeExecutionRef) {
        self.capabilities.close_node_execution(node);
    }

    fn abort_node_execution_admission(&self, node: NodeExecutionRef) {
        self.capabilities.abort_node_execution(node);
    }

    fn forget_node_execution_admission(&self, node: NodeExecutionRef) {
        self.capabilities.forget_node_execution(node);
    }

    fn retains_normal_close(&self, node: NodeExecutionRef) -> bool {
        self.capabilities.retains_normal_close(node)
    }
}

struct Prepared {
    endpoints: Arc<Endpoints>,
    control: Arc<TaskExecutionControl>,
    installation: Mutex<Option<PreparedTaskInstallation>>,
    stopped: Mutex<Option<oneshot::Receiver<StoppedExecution>>>,
    kernel: Mutex<Option<JobTaskExecution>>,
    #[cfg(novarocks_dev_controls)]
    injected: Option<crate::test_controls::RpcFaultClaim>,
}

impl Prepared {
    fn with_kernel<T>(&self, step: impl FnOnce(&mut JobTaskExecution) -> T) -> T {
        let runtime = self.endpoints.runtime();
        runtime.preparation.observe(|| {
            let mut kernel = self.kernel.lock().unwrap_or_else(|e| e.into_inner());
            step(kernel.as_mut().expect("execution job retains the kernel"))
        })
    }

    fn production(
        &self,
        runtime: &TaskRuntime,
        fact: &LocalTaskTerminalFact,
    ) -> TaskTerminalIntent {
        let output_ready = runtime.sink_kind != FragmentSinkKind::Result
            || runtime.root_channel.as_ref().is_some_and(|channel| {
                matches!(
                    channel.producer_state(),
                    novarocks_execution::runtime::task::io::RootProducerState::NodeExecutionHeld
                )
            });
        let produced = matches!(fact.outcome(), LocalTaskOutcome::Succeeded) && output_ready;
        if let Some(decision) = self.control.accepted()
            && let TaskConclusion::Terminated(reason) = decision.neutral().conclusion()
        {
            let output =
                (produced && reason.is_success_compatible()).then_some(TaskOutputFacts::new(true));
            return TaskTerminalIntent::FinishExistingTermination { output };
        }
        let failure = match fact.outcome() {
            LocalTaskOutcome::Succeeded if produced => {
                return TaskTerminalIntent::SuccessfulProduction {
                    completed_output: Some(TaskOutputFacts::new(true)),
                };
            }
            LocalTaskOutcome::Succeeded => ExecutionFailure::from_domain(RootHandoffMissing),
            LocalTaskOutcome::Failed(error) => error.cause().clone(),
            LocalTaskOutcome::Cancelled { reason } => ExecutionFailure::from_domain(reason.clone()),
        };
        self.control.report_failure(failure);
        TaskTerminalIntent::FinishExistingTermination { output: None }
    }
}

impl PreparedTask for Prepared {
    fn take_installation(&self) -> PreparedTaskInstallation {
        self.installation
            .lock()
            .unwrap()
            .take()
            .expect("one installation")
    }

    fn take_stopped(&self) -> oneshot::Receiver<StoppedExecution> {
        self.stopped
            .lock()
            .unwrap()
            .take()
            .expect("one group stop receiver")
    }

    fn endpoints(&self) -> Arc<dyn TaskEndpoints> {
        self.endpoints.clone()
    }

    fn start(&self) -> StartOutcome {
        #[cfg(test)]
        {
            let pause = self
                .endpoints
                .host
                .before_running
                .lock()
                .unwrap()
                .remove(&self.control.identity());
            if let Some(pause) = pause {
                pause();
            }
        }
        if self.control.is_stopped() {
            self.finish_without_start();
            return StartOutcome::Unstarted;
        }
        #[cfg(novarocks_dev_controls)]
        let failure = self
            .injected
            .as_ref()
            .filter(|claim| claim.cancellation().is_active())
            .map(|claim| {
                match fault::record_task_execution_failure(self.control.identity(), claim) {
                    Ok(()) => fault::injected_task_execution_failure(),
                    Err(error) => error,
                }
            });
        #[cfg(not(novarocks_dev_controls))]
        let failure = None;
        self.with_kernel(|kernel| kernel.start(failure))
    }

    fn finish_without_start(&self) {
        self.with_kernel(JobTaskExecution::finish_without_start);
    }

    fn poll_unstarted(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.with_kernel(|kernel| kernel.poll_unstarted(cx))
    }

    fn notify_stop(&self, cause: TerminationDetail) {
        let runtime = self.endpoints.runtime();
        let reason = match &cause {
            TerminationDetail::Canceled(reason) => reason.as_str(),
            TerminationDetail::Aborted(abort) => abort.as_str(),
            TerminationDetail::Failed(failure) => failure.detail().as_str(),
        };
        let source = match &cause {
            TerminationDetail::Aborted(abort) => Some(ExecutionFailure::from_domain(
                ReceiverConstructionAborted(*abort),
            )),
            TerminationDetail::Failed(_) => self
                .control
                .accepted()
                .and_then(|accepted| accepted.originating_failure().cloned()),
            TerminationDetail::Canceled(_) => None,
        };
        if let Some(source) = source
            && let Some(receiver) = runtime
                .exchange_retirement
                .lock()
                .expect(DORMANT_LOCK)
                .as_ref()
        {
            receiver.stop_construction(source);
        }
        runtime.stop.request_stop();
        self.control.stop_observable().notify_observers();
        self.with_kernel(|kernel| kernel.interrupt(reason));
    }

    fn retire_execution(&self, stopped: StoppedExecution) -> ExecutionOutcome {
        let Endpoints { host, descriptor } = self.endpoints.as_ref();
        let runtime = self.endpoints.runtime();
        runtime.preparation.observe(|| {
            let kernel = self
                .kernel
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .expect("one execution retirement");
            let fact = kernel.retire(stopped);
            let close = record_receiver_terminal(&host.capabilities, &runtime, descriptor, &fact);
            host.split_queues.close_attempt(runtime.attempt);
            let finalizer = runtime
                .final_statistics
                .lock()
                .unwrap()
                .take()
                .expect("one final snapshot");
            let (final_statistics, final_memory, final_split_progress) =
                finalizer.seal_with_profile_diagnostics(fact.profile());
            runtime.execution_counter_sink.stop_sampling();
            let mut intent = self.production(&runtime, &fact);
            let normal_close_validated = close.is_ok();
            if let Err(error) = close
                && matches!(intent, TaskTerminalIntent::SuccessfulProduction { .. })
            {
                self.control.report_failure(error.into_failure());
                intent = TaskTerminalIntent::FinishExistingTermination { output: None };
            }
            ExecutionOutcome {
                intent,
                normal_close_validated,
                output_released: true,
                final_memory,
                final_split_progress,
                final_statistics,
            }
        })
    }

    fn retire_receiver(&self, mode: TaskIngressRetirement) -> Result<(), HostRejection> {
        self.endpoints
            .host
            .retire_task_receiver(&self.endpoints.descriptor, mode)
    }
}
