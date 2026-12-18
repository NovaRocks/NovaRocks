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

//! Register a second pure actor kind on the original FE runtime and ledger.
use super::{
    adapter::LogicalActor,
    application::{LogicalApplicationExecutor, LogicalHostPorts},
    failure::LogicalInfrastructureFailure,
    funding::{LogicalFundingObligation, SourceFundingObligation},
    geometry::LogicalGeometry,
    input_bank::LogicalInputBank,
    inputs::LogicalInputs,
    installed::LogicalInstalledState,
    links::LogicalAttemptLinks,
    observation::LogicalObservations,
    source::{LogicalEffectExecutor, LogicalEffectSource, LogicalSourceAssembly},
    work::LogicalJobExecutor,
};
use crate::control_runtime::{
    CoordinatorAttemptRuntime,
    actor::{CoordinatorActor, CoordinatorActorKind},
    host::{CoordinatorLanePolicy, HostBinding},
};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime},
    transaction::RuntimeError,
};
use novarocks_control_runtime_core::{
    mailbox::InputClass, owned_storage::OwnedSlotNeed, scope::WorkKind,
};
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError,
};
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureReason, domain},
};
use novarocks_logical_execution::{LogicalExecutionCore, start::LogicalStart};
use novarocks_query::{
    api::logical_runtime::{
        InstalledLogicalExecution, LogicalInstallRefusal, LogicalRuntimeInstall,
    },
    coordination::executor::LogicalExecutors,
};
use std::{
    num::NonZeroU16,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Wake, Waker},
};
use tokio::runtime::Handle;

/// P10 receives the original registration and the SAME source inventory. An
/// identity alone never constructs an author or a second routing registry.
pub(crate) struct LogicalPortInstallContext<'a> {
    #[cfg(test)]
    failure: Arc<LogicalInfrastructureFailure>,
    #[cfg(test)]
    failure_work: novarocks_control_runtime_core::identity::ScopedWorkRef,
    #[cfg(test)]
    backend: Weak<novarocks_query::coordination::executor::BackendExecutor>,
    #[cfg(test)]
    consumer: Weak<novarocks_query::coordination::executor::ConsumerExecutor>,
    start: &'a LogicalStart,
    runtime: &'a ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    inputs: Arc<LogicalInputBank>,
    links: Arc<LogicalAttemptLinks>,
}
impl LogicalPortInstallContext<'_> {
    #[cfg(test)]
    pub(crate) fn original_consumer_for_fixture(
        &self,
    ) -> Weak<novarocks_query::coordination::executor::ConsumerExecutor> {
        self.consumer.clone()
    }

    #[cfg(test)]
    pub(crate) fn original_failure_trigger_for_fixture(
        &self,
    ) -> (
        Arc<dyn Fn() + Send + Sync>,
        novarocks_control_runtime_core::identity::ScopedWorkRef,
    ) {
        let original = Arc::downgrade(&self.failure);
        (
            Arc::new(move || {
                original
                    .upgrade()
                    .expect("same live failure owner")
                    .inject_core_turn_panic()
            }),
            self.failure_work,
        )
    }
    #[cfg(test)]
    pub(crate) fn original_failure_probe_for_fixture(
        &self,
    ) -> Arc<dyn Fn() -> String + Send + Sync> {
        let original = Arc::downgrade(&self.failure);
        let backend = self.backend.clone();
        Arc::new(move || {
            let failure = original.upgrade().map_or_else(
                || "original failure owner exited".to_owned(),
                |original| original.original_diagnostic_for_fixture(),
            );
            let backend = backend.upgrade().map(|backend| {
                (
                    backend.has_unhandled_failure(),
                    backend
                        .cleanup_inventory()
                        .map(|inventory| inventory.active),
                )
            });
            format!("{failure}, original_backend={backend:?}")
        })
    }
    pub(crate) fn links(&self) -> Arc<LogicalAttemptLinks> {
        self.links.clone()
    }
    pub(crate) fn start(&self) -> &LogicalStart {
        self.start
    }
    pub(crate) fn runtime(&self) -> &ActorRuntime<CoordinatorActor> {
        self.runtime
    }
    pub(crate) fn registration(&self) -> &ActorRegistration {
        &self.registration
    }
    pub(crate) fn inputs(&self) -> Arc<LogicalInputBank> {
        self.inputs.clone()
    }
}
pub(crate) trait LogicalPortInstaller: Send + Sync {
    fn bind(&self, original: LogicalPortInstallContext<'_>) -> Arc<dyn LogicalHostPorts>;
}
pub(crate) struct LogicalRuntimeInstaller {
    process: Weak<CoordinatorAttemptRuntime>,
    #[cfg(novarocks_dev_controls)]
    memory_observer: Option<Weak<crate::preparation_diagnostics::StatementObservationOwner>>,
    data_runtime: Handle,
    ports: Arc<dyn LogicalPortInstaller>,
    installation_started: AtomicBool,
}
impl LogicalRuntimeInstaller {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_memory_observer(
        mut self,
        observer: Option<Weak<crate::preparation_diagnostics::StatementObservationOwner>>,
    ) -> Self {
        self.memory_observer = observer;
        self
    }

    pub(crate) fn new(
        process: Arc<CoordinatorAttemptRuntime>,
        data_runtime: Handle,
        ports: Arc<dyn LogicalPortInstaller>,
    ) -> Self {
        Self {
            process: Arc::downgrade(&process),
            data_runtime,
            #[cfg(novarocks_dev_controls)]
            memory_observer: None,
            ports,
            installation_started: AtomicBool::new(false),
        }
    }
}
struct LogicalHostWake {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    progress: Arc<AtomicBool>,
}
impl Wake for LogicalHostWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.progress.store(true, Ordering::Release);
        let _ = self.runtime.notify_host_actor(&self.registration);
    }
}
impl LogicalRuntimeInstall for LogicalRuntimeInstaller {
    fn install(
        &self,
        start: LogicalStart,
        executors: LogicalExecutors,
    ) -> Result<Arc<dyn InstalledLogicalExecution>, LogicalInstallRefusal> {
        start
            .validate()
            .map_err(LogicalInstallRefusal::InvalidStart)?;
        // One original request installs at most once, including concurrent
        // calls through an alias of this same capability. Refuse before any
        // funding/registration or the one-shot cell bind can occur.
        if self.installation_started.swap(true, Ordering::AcqRel) {
            return Err(LogicalInstallRefusal::DuplicateExecution);
        }
        // The capability may travel through the original Session. Retaining
        // the process here would form process -> Host -> Source -> Session ->
        // installer -> process after installation.
        let process = self
            .process
            .upgrade()
            .ok_or(LogicalInstallRefusal::RuntimeClosed)?;
        let _registration = process
            .begin_attempt_registration()
            .map_err(|_| LogicalInstallRefusal::RuntimeClosed)?;
        if process.host.contains_logical(start.actor_instance) {
            return Err(LogicalInstallRefusal::DuplicateExecution);
        }
        let funding = LogicalFundingObligation::reserve(&process.ledger)
            .map_err(|error| LogicalInstallRefusal::Resource(resource_failure(error)))?;
        let geometry = match LogicalGeometry::derive(funding.scope().id(), &start) {
            Ok(geometry) => geometry,
            Err(_) => {
                funding.retire_unpublished(&process.ledger);
                return Err(LogicalInstallRefusal::Resource(resource_failure(
                    RuntimeError::IdentityExhausted,
                )));
            }
        };
        let failure_work = funding
            .reserve_reported(WorkKind::Cleanup, 0)
            .expect("original prepaid logical owner failure work");
        let disposal_work = funding
            .reserve_reported(WorkKind::Cleanup, 0)
            .expect("original prepaid executor disposal work");
        let core = LogicalExecutionCore::new(start.clone());
        let observations = Arc::new(LogicalObservations::new());
        let mut adapter =
            LogicalActor::new(core, funding.step_reservations(), observations.clone());
        adapter.memory = executors.memory.clone();
        #[cfg(novarocks_dev_controls)]
        {
            adapter.memory_observer = self.memory_observer.clone();
        }
        let runtime = &process.runtime;
        let registration = runtime
            .register_supervised_bound_with_source_cut(
                geometry.actor,
                funding.scope().clone(),
                CoordinatorActor::Logical(Box::new(adapter)),
                geometry.config,
                failure_work.work(),
                geometry.source(0).expect("logical source geometry"),
            )
            .unwrap_or_else(|(error, _)| {
                panic!("logical runtime registration invariant failed: {error:?}")
            });
        let progress_requested = Arc::new(AtomicBool::new(true));
        let wake = Waker::from(Arc::new(LogicalHostWake {
            runtime: runtime.clone(),
            registration: registration.clone(),
            progress: progress_requested.clone(),
        }));
        let marker_author = SourceFundingObligation::start(
            funding
                .reserve_step(
                    WorkKind::Settlement,
                    OwnedSlotNeed {
                        inputs: 1,
                        work_headers: 1,
                        ..Default::default()
                    },
                )
                .expect("original logical failure marker author"),
        );
        // The normal source catalog occupies [purposes, purposes+A+6).
        let marker_source = geometry
            .source(geometry.purposes + 7)
            .expect("logical marker source geometry");
        let marker = runtime
            .reserve_admitted_input_for(
                &registration,
                marker_source,
                InputClass::Lifecycle,
                marker_author.work(),
            )
            .expect("prepaid original logical failure marker")
            .into_standing_input()
            .unwrap_or_else(|_| panic!("original logical failure marker standing position"));
        let failure = LogicalInfrastructureFailure::new(marker, wake.clone());
        let state = LogicalInstalledState::new(wake.clone(), failure.clone());
        state.bind_failure_actor(runtime, &registration);
        let inputs = LogicalInputs::reserve(
            runtime,
            registration.clone(),
            &funding,
            &geometry,
            &start,
            state.clone(),
            failure.clone(),
            wake.clone(),
        );
        let bootstrap = inputs.bootstrap();
        let inputs = LogicalInputBank::new(inputs, wake.clone());
        let links = LogicalAttemptLinks::new(wake.clone(), failure.reporter());
        links.bind_observations(observations);
        let ports = self.ports.bind(LogicalPortInstallContext {
            #[cfg(test)]
            failure: failure.clone(),
            #[cfg(test)]
            failure_work: failure_work.work().reference(),
            #[cfg(test)]
            backend: Arc::downgrade(&executors.backend),
            #[cfg(test)]
            consumer: Arc::downgrade(&executors.consumer),
            start: &start,
            runtime,
            registration: registration.clone(),
            inputs: inputs.clone(),
            links: links.clone(),
        });
        let application: Arc<dyn LogicalJobExecutor> = Arc::new(LogicalApplicationExecutor {
            original: executors,
            ports,
            replies: state.clone(),
            failure: failure.clone(),
            bootstrap,
            consumer_attached: tokio::sync::OnceCell::new(),
        });
        let executor = Arc::new(LogicalEffectExecutor {
            runtime: self.data_runtime.clone(),
            original: Arc::downgrade(&application),
        });
        let scope = funding.scope().clone();
        let source = LogicalEffectSource::reserve(LogicalSourceAssembly {
            runtime,
            registration: registration.clone(),
            funding,
            geometry: &geometry,
            start: &start,
            failure,
            executor: application,
            wake,
            data_runtime: self.data_runtime.clone(),
            inputs,
            state: state.clone(),
            links: links.clone(),
            failure_work,
            disposal_work,
            marker_author,
            progress_requested,
        });
        let binding = HostBinding {
            scope,
            registration: registration.clone(),
            kind: CoordinatorActorKind::Logical,
            config: geometry.config,
            policy: CoordinatorLanePolicy::logical(super::geometry::OUTPUT_UNITS),
            source: Box::new(source),
            executor,
            transport: None,
            ordered_observations: None,
            startup: None,
            capacity: None,
            membership: None,

            local_exit: None,
        };
        let exit = process
            .host
            .register_logical(binding, start.actor_instance, links)
            .unwrap_or_else(|original| {
                panic!(
                    "logical host registration invariant failed: {}",
                    original.reason
                )
            });
        state.bind_exit(exit);
        // Registration/header wakes may already exist. The original Source
        // stays unstarted until the Registry commits and releases its gate.
        Ok(state)
    }
}
fn resource_failure(error: RuntimeError) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::QUERY, NonZeroU16::new(84).unwrap()),
        ),
        SafeDetail::truncating_display(format_args!(
            "logical runtime installation refused: {error:?}"
        )),
        ExecutionFailureSite::Coordinator,
    ))
}
