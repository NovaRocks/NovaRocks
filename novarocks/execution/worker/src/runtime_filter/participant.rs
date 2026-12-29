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

//! Worker-owned process-local runtime-filter participant state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::task::ExecutionFailure;
use novarocks_execution::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterContractViolation,
    RuntimeFilterContractViolationKind, RuntimeFilterRowEffect, RuntimeFilterSessionRef,
};
use novarocks_execution_types::failure::{BoundedDetail, SharedFailureCause};
use novarocks_memory::{MemoryTrackingContext, lane::CoverageError};
use novarocks_memory_failure::CoverageFailure;

use crate::RuntimeFilterContractError;

use super::domain::{
    BackendChannelIdentity, BackendConsumerSubscriptionIdentity, BackendFilterDeliverySink,
    BackendIngressDedupe, BackendIngressResult, BackendParticipantInstall,
    WorkerCoordinatorFeedbackSink, WorkerRuntimeFilterEvent, WorkerRuntimeFilterEventObserver,
    WorkerRuntimeFilterSession,
};
use super::execution_session::{
    RuntimeFilterParticipantOutbound, WorkerRuntimeFilterExecutionSession,
};
use super::observation::{RuntimeFilterObservationEmitter, RuntimeFilterObservationSnapshot};
use super::participant_ingress::{
    DeliveryIngressFrame, DeliveryIngressRoute, ProducerIngressCommand, ProducerIngressRoute,
    dispatch_delivery_frame, dispatch_producer_failure, dispatch_producer_frame,
};

const MAX_DELIVERY_IDENTITIES_PER_CHANNEL: usize = 16_384;
type ReportDeliveryFailure = Arc<dyn Fn(SharedFailureCause) + Send + Sync>;

#[derive(Default)]
struct RuntimeFilterDeliveryFailure {
    first: Mutex<Option<SharedFailureCause>>,
    report: OnceLock<ReportDeliveryFailure>,
}

/// Runtime-filter memory belongs to the original NodeExecution context.
#[derive(Clone)]
pub struct RuntimeFilterMemoryDelivery {
    context: MemoryTrackingContext,
    failure: Arc<RuntimeFilterDeliveryFailure>,
}

impl RuntimeFilterMemoryDelivery {
    pub fn for_context(context: MemoryTrackingContext) -> Self {
        Self {
            context,
            failure: Arc::new(RuntimeFilterDeliveryFailure::default()),
        }
    }

    pub fn install_failure_reporter(&self, report: ReportDeliveryFailure) {
        assert!(
            self.failure.report.set(report).is_ok(),
            "one original RF sender failure outlet"
        );
    }

    pub fn failure(&self) -> Option<SharedFailureCause> {
        self.failure
            .first
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn prepare<T, E>(
        &self,
        produce: impl FnOnce() -> Result<T, E>,
    ) -> Result<Result<T, E>, SharedFailureCause> {
        if let Some(cause) = self.failure() {
            return Err(cause);
        }
        let candidate = self
            .context
            .run(produce)
            .map_err(|error| self.record_context_failure(error))?;
        if candidate.is_ok() {
            self.check_publication()?;
        }
        Ok(candidate)
    }

    pub fn check_publication(&self) -> Result<(), SharedFailureCause> {
        self.context.check_limit().map_err(|exceeded| {
            let error = ExecutionFailure::task_memory_limit(&self.context, exceeded);
            let detail = BoundedDetail::truncating(error.safe_detail().as_str());
            self.record_failure(SharedFailureCause::from_bounded_detail(error, detail))
        })
    }

    pub fn run<T>(
        &self,
        produce: impl FnOnce() -> Result<T, RuntimeFilterContractViolation>,
    ) -> Result<T, RuntimeFilterContractViolation> {
        self.prepare(produce).map_err(|cause| {
            RuntimeFilterContractViolation::from_domain(
                RuntimeFilterContractViolationKind::ResourceLimit,
                cause,
            )
        })?
    }

    fn record_context_failure(&self, cause: CoverageError) -> SharedFailureCause {
        self.record_failure(SharedFailureCause::new(CoverageFailure(cause)))
    }

    pub fn report_context_failure(&self, cause: CoverageError) {
        self.record_context_failure(cause);
    }

    fn record_failure(&self, cause: SharedFailureCause) -> SharedFailureCause {
        let mut first = self
            .failure
            .first
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(cause) = &*first {
            return cause.clone();
        }
        *first = Some(cause.clone());
        drop(first);
        if let Some(report) = self.failure.report.get() {
            report(cause.clone());
        }
        cause
    }
}

/// One sealed runtime-filter participant's local domain state.
///
/// RPC adapters retain wire decoding and their transport egress, but cannot
/// own or recreate installed routing, session, observation, dedupe, or
/// cancellation state.
pub struct WorkerRuntimeFilterParticipant {
    install: BackendParticipantInstall,
    observation: Arc<RuntimeFilterObservationEmitter>,
    producer_sessions: Arc<BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>>,
    consumer_sessions: Arc<BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>>,
    delivery_dedupe: Arc<BackendIngressDedupe>,
    cancelled: Arc<AtomicBool>,
    memory_delivery: Option<RuntimeFilterMemoryDelivery>,
}

impl WorkerRuntimeFilterParticipant {
    /// Builds the complete local state for one already-decoded sealed install.
    ///
    /// The RPC adapter supplies neither session maps nor lifecycle state:
    /// those are derived once from the Worker-owned installation authority.
    pub fn from_install_with_memory(
        install: &BackendParticipantInstall,
        delivery: RuntimeFilterMemoryDelivery,
    ) -> Result<Self, RuntimeFilterContractError> {
        delivery
            .prepare(|| Self::build_install(install.clone(), Some(delivery.clone())))
            .map_err(RuntimeFilterContractError::from_memory_failure)?
    }

    fn build_install(
        install: BackendParticipantInstall,
        memory_delivery: Option<RuntimeFilterMemoryDelivery>,
    ) -> Result<Self, RuntimeFilterContractError> {
        let participant = install.participant();
        let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
        observation.record(WorkerRuntimeFilterEvent::DeploymentInstalled { participant });
        let events: Arc<dyn WorkerRuntimeFilterEventObserver> = observation.clone();
        let mut producer_sessions = BTreeMap::new();
        let mut consumer_sessions = BTreeMap::new();
        for channel in install.channels().values() {
            let session = Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    participant,
                    channel.clone(),
                    Arc::clone(&events),
                )
                .map_err(|error| RuntimeFilterContractError::invalid_contract(error.to_string()))?
                .with_memory_delivery(memory_delivery.clone()),
            );
            if let Some(producer) = channel.producer()
                && producer_sessions
                    .insert(producer.contract().binding_id(), Arc::clone(&session))
                    .is_some()
            {
                return Err(RuntimeFilterContractError::invalid_contract(
                    "runtime filter producer binding is installed by multiple channels",
                ));
            }
            for binding_id in channel.consumers().keys() {
                if consumer_sessions
                    .insert(*binding_id, Arc::clone(&session))
                    .is_some()
                {
                    return Err(RuntimeFilterContractError::invalid_contract(
                        "runtime filter consumer binding is installed by multiple channels",
                    ));
                }
            }
        }
        let mut state = Self::new(
            install,
            observation,
            producer_sessions,
            consumer_sessions,
            Arc::new(BackendIngressDedupe::new(
                MAX_DELIVERY_IDENTITIES_PER_CHANNEL,
            )),
            Arc::new(AtomicBool::new(false)),
        );
        state.memory_delivery = memory_delivery;
        Ok(state)
    }

    pub fn new(
        install: BackendParticipantInstall,
        observation: Arc<RuntimeFilterObservationEmitter>,
        producer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
        consumer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
        delivery_dedupe: Arc<BackendIngressDedupe>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            install,
            observation,
            producer_sessions: Arc::new(producer_sessions),
            consumer_sessions: Arc::new(consumer_sessions),
            delivery_dedupe,
            cancelled,
            memory_delivery: None,
        }
    }

    pub const fn participant(&self) -> super::domain::BackendParticipantIdentity {
        self.install.participant()
    }

    pub fn memory_delivery(&self) -> Option<&RuntimeFilterMemoryDelivery> {
        self.memory_delivery.as_ref()
    }

    pub fn observation_emitter(&self) -> Arc<RuntimeFilterObservationEmitter> {
        Arc::clone(&self.observation)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn session_for_fragment(
        &self,
        task_key: UniqueId,
        outbound: Arc<dyn RuntimeFilterParticipantOutbound>,
    ) -> RuntimeFilterSessionRef {
        Arc::new(WorkerRuntimeFilterExecutionSession::new(
            task_key,
            self.install.participant(),
            Arc::clone(&self.producer_sessions),
            Arc::clone(&self.consumer_sessions),
            outbound,
            Arc::clone(&self.observation),
            Arc::clone(&self.cancelled),
        )) as RuntimeFilterSessionRef
    }

    pub fn dispatch_delivery(
        &self,
        route: DeliveryIngressRoute,
        frame: DeliveryIngressFrame<'_>,
    ) -> BackendIngressResult {
        dispatch_delivery_frame(
            &self.install,
            &self.consumer_sessions,
            &self.delivery_dedupe,
            self.memory_delivery.as_ref(),
            route,
            frame,
        )
    }

    pub fn dispatch_producer(
        &self,
        route: ProducerIngressRoute,
        command: ProducerIngressCommand,
    ) -> BackendIngressResult {
        dispatch_producer_frame(
            &self.install,
            &self.producer_sessions,
            &self.observation,
            route,
            command,
        )
    }

    pub fn dispatch_membership(
        &self,
        channel_id: RuntimeFilterChannelId,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        digest: [u8; 32],
        payload: &[u8],
    ) -> BackendIngressResult {
        super::participant_ingress::dispatch_membership(
            &self.install,
            &self.producer_sessions,
            channel_id,
            binding_id,
            task_key,
            digest,
            payload,
        )
    }

    pub fn dispatch_producer_failure(
        &self,
        channel_id: RuntimeFilterChannelId,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        payload: &[u8],
    ) -> BackendIngressResult {
        dispatch_producer_failure(
            &self.install,
            &self.producer_sessions,
            channel_id,
            binding_id,
            task_key,
            payload,
        )
    }

    pub fn set_filter_delivery_sink(&self, sink: Arc<dyn BackendFilterDeliverySink>) {
        for session in self.producer_sessions.values() {
            session.set_filter_delivery_sink(Arc::clone(&sink));
        }
    }

    pub fn close(&self) {
        self.cancelled.store(true, Ordering::Release);
        for session in self.producer_sessions.values() {
            session.close_memberships();
            session.clear_coordinator_feedback_sink();
        }
    }

    pub fn set_coordinator_feedback_sink(
        &self,
        bindings: &[RuntimeFilterBindingId],
        sink: Weak<dyn WorkerCoordinatorFeedbackSink>,
    ) {
        for id in bindings {
            self.producer_sessions[id].set_coordinator_feedback_sink(sink.clone());
        }
    }

    pub fn capture_observation(&self) -> RuntimeFilterObservationSnapshot {
        self.observation.capture()
    }

    pub fn prepare_terminal_capture(
        &self,
        coordinator_finalize: bool,
    ) -> RuntimeFilterObservationSnapshot {
        if coordinator_finalize {
            self.observation.seal()
        } else {
            self.observation.cancel_open_channels_and_seal()
        }
    }

    pub fn record_row_effect(&self, task_key: UniqueId, effect: RuntimeFilterRowEffect) {
        let Some(identity) = self.consumer_identity(effect.binding_id(), task_key) else {
            return;
        };
        self.observation
            .record(WorkerRuntimeFilterEvent::ConsumerRowsEvaluated {
                identity,
                logical_version: effect.logical_version(),
                input_rows: effect.input_rows(),
                output_rows: effect.output_rows(),
            });
    }

    fn consumer_identity(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
    ) -> Option<BackendConsumerSubscriptionIdentity> {
        let session = self.consumer_sessions.get(&binding_id)?;
        Some(BackendConsumerSubscriptionIdentity::new(
            BackendChannelIdentity::new(
                self.install.participant(),
                binding_id,
                session.channel().channel_id(),
            ),
            binding_id,
            task_key,
        ))
    }
}

#[cfg(test)]
pub(super) mod tests;
