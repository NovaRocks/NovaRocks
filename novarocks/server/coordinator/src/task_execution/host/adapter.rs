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

//! Bind the pure AttemptCore to the original FE actor turn and work authors.

use super::failure_lifecycle::FailureLifecycle;
use super::failure_publication::{FailureContext, FailurePublications};
use super::failure_supervisor::FailureSupervisor;
use super::observations::{
    ObservationBudget, ObservationError, ObservationSourcePool, OrderedObservationInput,
    RootControlBinding,
    backing::{ObservationBackingPin, ObservationBackingQuote, PaidObservationMetadata},
    credits::ObservationCredits,
    host_turn::OrderedObservationHost,
    read_progress::ReadProgressInput,
    source::BoundObservationSource,
};
use super::pumps::{AttemptPumpSource, DiagnosticRecords, DynamicFilterRecords, split::SplitPump};
use super::startup::{AttemptStartup, AttemptStartupSource, StartupInput};
#[cfg(test)]
use super::transport::{BackendReceiptInput, SendKey};
use crate::{
    control_runtime::{
        actor::{CoordinatorActor, CoordinatorActorKind, CoordinatorEffect, CoordinatorInput},
        host::{CoordinatorLanePolicy, EffectExecutor, EffectSource, HostBinding},
        membership::{FrozenMember, MembershipRegistration, MembershipTarget, membership_input},
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::host::custody::TransportRetirements,
};
use novarocks_attempt::{
    AttemptCore, Core, InputSelection,
    effect::{AttemptEffect, EffectBody, EffectClass, PumpKind},
    failure::AttemptFailure,
    input::{
        AttemptInput, AttemptInputClaim, AttemptInputId, AttemptSourceCut, AttemptSourceId,
        ExecutorFact,
    },
    start::{AttemptStart, PayloadRef},
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    actor::{ActorConfig, ActorStep, InputSourceCut},
    actor_turn::{
        ActorRegistration, ActorRuntime, ActorTurnError, InputAuthor, StandingInputObligation,
    },
    causal_input::CausalInputObligation,
    coalescing_input::CoalescingInput,
    obligation::{ReservationObligation, WorkObligation},
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::ReservationResources,
    effect::{EffectDescriptor, EffectKind},
    identity::{ActionId, ActorId, ConsumerId, Generation, InputId, ScopedWorkRef, Tick},
    mailbox::{InputClass, InputEnvelope},
    owned_storage::OwnedSlotNeed,
};
use novarocks_coordination_types::{LogicalToAttemptBody, MonotonicClock, MonotonicInstant};
use novarocks_execution_types::NodeExecutionRef;
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU64,
    sync::{Arc, OnceLock},
    task::Waker,
    time::Duration,
};

pub(crate) struct AttemptActor {
    actor: ActorId,
    owner: ActorId,
    core: Core,
    binding: Arc<OnceLock<AttemptBinding>>,
}

pub(crate) struct AttemptActorRegistration {
    pub(crate) original: ActorRegistration,
    scope: ScopeHandle,
    backend_source: ActorId,
    transport_source: ActorId,
    subscription_source: ActorId,
    owner_source: ActorId,
    process_source: ActorId,
    publication_source: ActorId,
    observation_source: ActorId,
    membership_source: ActorId,
    members: Option<Arc<[FrozenMember]>>,
    failure_members: Arc<[FrozenMember]>,
    #[cfg(novarocks_dev_controls)]
    pub(super) control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
    failure_lifecycle: Option<FailureLifecycle>,
    failure_publications: Arc<FailurePublications>,
    failure_work: ScopedWorkRef,
    dynamic_pump: Option<PayloadRef>,
    split_pump: Option<PayloadRef>,
    read_final_task_info: bool,
    root_control: RootControlBinding,
    ordered_host: Option<OrderedObservationHost>,
    ordered_bound: bool,
    read_progress_roles: Option<Vec<ReadProgressInput>>,
    startup_reserved: bool,
    abort_bound: bool,
    controls_bound: bool,
    config: ActorConfig,
    binding: Arc<OnceLock<AttemptBinding>>,
}

pub(crate) struct ObservationSourceBacking<'a> {
    pub(crate) budget: ObservationBudget,
    pub(crate) work: &'a WorkObligation,
    pub(crate) positions: &'a mut ReservationObligation,
}

pub(crate) struct AttemptEffectAuthors {
    pub(crate) business: InputAuthor,
    pub(crate) publication: InputAuthor,
    pub(crate) reply: InputAuthor,
    pub(crate) cleanup: InputAuthor,
    pub(crate) settlement: InputAuthor,
}

struct AttemptBinding {
    #[cfg(novarocks_dev_controls)]
    control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
    root_control: RootControlBinding,
    authors: AttemptEffectAuthors,
    generation: Generation,
}

#[must_use]
pub(crate) struct PreparedAttemptHost {
    pub(crate) binding: HostBinding,
    pub(crate) startup: AttemptStartup,
    pub(crate) membership: MembershipRegistration,
}
/// The same two original Lifecycle roles, reserved once before endpoints bind.
#[must_use = "Install or retain the original startup and local-exit positions"]
pub(crate) struct PreparedAttemptStartup {
    source: AttemptStartupSource,
    pub(crate) witness: AttemptStartup,
    local_exit: super::port::local_exit::LocalExitInputObligation,
}
type AttemptHostPreparationRefusal = (
    AttemptRegistrationError,
    PreparedAttemptStartup,
    MembershipRegistration,
    Box<dyn EffectSource>,
    AttemptTransportBinding,
);

pub(crate) struct AttemptTransportBinding {
    pub(crate) counter: super::transport::CounterWindow,
    pub(crate) retirement: TransportRetirements,
    pub(crate) payloads: super::transport::SendPayloads,
    pub(crate) ports:
        [super::transport::AttemptCallSource; super::port::facts::FactRole::ALL.len()],
    pub(crate) port_binding: AttemptPortSourceBinding,
    pub(crate) process: super::transport::AttemptCallSource,
    pub(crate) publication: [super::transport::AttemptCallSource; 2],
    pub(crate) release: super::transport::AttemptCallSource,
    pub(crate) read_confirmation: super::transport::AttemptCallSource,
    pub(crate) subscription_control: super::transport::AttemptCallSource,
    pub(crate) subscriptions: super::transport::AttemptSubscriptions,
    pub(crate) send: super::transport::AttemptSendSource,
    pub(crate) pumps: AttemptPumpSource,
    pub(crate) diagnostics: Arc<super::publication::AttemptDiagnosticSources>,
    pub(crate) next_payload: NonZeroU64,
    pub(crate) executor: super::transport::ActorTransportExecutor,
    pub(crate) failure: FailureSupervisor,
}

/// Original owned endpoint/custody objects consumed by the one AP Source.
/// The LP inventory and activation link are borrowed separately at assembly;
/// a typed refusal therefore returns every owned object without retaining a
/// borrowed constructor frame or losing the Backend pending originals.
pub(crate) struct AttemptPortSourceBinding {
    pub(crate) endpoints: Arc<super::port::AttemptPortEndpoints>,
    pub(crate) creation_header: Arc<super::transport::AttemptCreationHeaderMaterial>,
    pub(crate) receipts: Arc<super::port::abort::AbortReceiptTable>,
    pub(crate) reader: super::port::control::ControlReaderObligation,
    pub(crate) residual: super::failure_residual::FailureResidualReceiveObligation,
    pub(crate) residual_sink: Box<dyn super::transport::FailureResidualPort>,
    pub(crate) observation:
        Arc<crate::query_execution::logical_binding::OriginalAttemptObservation>,
}

/// Borrow the same endpoint pair, activation link and original Source inputs.
/// This assembly context creates no registration, Work or capacity authority.
pub(crate) struct AttemptHostOriginals<'a> {
    pub(crate) logical: &'a crate::query_execution::logical_binding::BoundLogicalPorts,
    pub(crate) link: &'a crate::control_runtime::logical::links::AttemptActivationLinkLoan,
    pub(crate) inputs: crate::query_execution::backend_execution_adapter::AttemptSourceInputs<'a>,
}

pub(crate) struct PreparedBackendSubscriptions {
    pub(crate) original: super::transport::AttemptSubscriptions,
    pub(crate) control: super::transport::AttemptCallSource,
    pub(crate) endpoints: Arc<super::transport::SubscriptionEndpoints>,
    data: CoordinatorDataRuntime,
}

pub(crate) struct AttemptSendInputs<'a> {
    pub(crate) ledger: &'a RuntimeLedger,
    pub(crate) parent: novarocks_control_runtime_core::identity::ReservationId,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) observer: ConsumerId,
    pub(crate) result_counts: [usize; 2],
}

type TransportResultPositions = [VecDeque<CausalInputObligation<CoordinatorActor>>; 2];

#[derive(Clone, Debug)]
pub(crate) struct AttemptNotice {
    pub(crate) diagnostic_failure: Option<AttemptFailure>,
    pub(crate) round_failure: Option<AttemptFailure>,
}

impl AttemptNotice {
    pub(crate) fn requires_reporting(&self) -> bool {
        self.diagnostic_failure.is_some() || self.round_failure.is_some()
    }
}

#[derive(Debug)]
#[allow(
    dead_code,
    reason = "Installation reports the original preparation or registration error through Debug."
)]
pub(crate) enum AttemptRegistrationError {
    InvalidConfig(&'static str),
    Core(AttemptFailure),
    Runtime(ActorTurnError),
    Subscription(super::transport::SubscriptionEndpointError),
}

impl AttemptActorRegistration {
    #[cfg(test)]
    pub(crate) fn subscription_source_for_test(&self) -> ActorId {
        self.subscription_source
    }

    pub(crate) fn prepare_auxiliary_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        work: &WorkObligation,
    ) -> Result<
        (
            super::auxiliary::AttemptAuxiliarySource,
            super::auxiliary::AttemptInfrastructureHealth,
        ),
        ActorTurnError,
    > {
        let input =
            self.reserve_standing(runtime, self.original.actor(), InputClass::Lifecycle, work)?;
        Ok(super::auxiliary::AttemptAuxiliarySource::new(
            self.original.clone(),
            input,
        ))
    }

    pub(crate) fn prepare_pump_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: ConsumerId,
        dynamic: Option<Arc<DynamicFilterRecords>>,
        diagnostics: Option<Arc<DiagnosticRecords>>,
        split: Option<&Arc<SplitPump>>,
    ) -> Result<AttemptPumpSource, AttemptRegistrationError> {
        if self.dynamic_pump.is_some() != dynamic.is_some()
            || self.read_final_task_info != diagnostics.is_some()
            || self.split_pump != split.map(|pump| pump.reference())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "pump Sources differ from the original attempt plan",
            ));
        }
        AttemptPumpSource::bind(
            runtime,
            &self.original,
            // Pump callbacks are independent facts, outside the Backend ACK prefix.
            self.transport_source,
            parent,
            payer,
            observer,
            self.dynamic_pump.zip(dynamic),
            diagnostics,
            split,
        )
        .map_err(AttemptRegistrationError::Runtime)
    }

    /// Each fixed port family has its own result position. Its producer is
    /// the SAME frozen LP actor, so current-ticket replies pass the kernel's
    /// cross-owner forwarding check and the AP core's exact source check.
    pub(crate) fn prepare_port_sources(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        logical: &ActorRegistration,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
    ) -> Result<
        [super::transport::AttemptCallSource; super::port::facts::FactRole::ALL.len()],
        AttemptRegistrationError,
    > {
        let binding = self
            .binding
            .get()
            .ok_or(AttemptRegistrationError::InvalidConfig(
                "port Sources require their original attempt binding",
            ))?;
        if logical.actor() != self.owner_source || logical.same_registration(&self.original) {
            return Err(AttemptRegistrationError::InvalidConfig(
                "port result producer differs from the frozen original logical actor",
            ));
        }
        if !self.scope.same_scope(parent.scope())
            || !payer.belongs_to_bound_work(&self.scope, parent.id())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "port Sources belong to another original attempt",
            ));
        }
        let mut positions = Vec::with_capacity(super::port::facts::FactRole::ALL.len());
        for _ in super::port::facts::FactRole::ALL {
            match CausalInputObligation::reserve_admitted(
                runtime,
                &self.original,
                logical.actor(),
                InputClass::Lifecycle,
                parent,
            ) {
                Ok(position) => positions.push(position),
                Err(error) => {
                    for mut original in positions {
                        original
                            .close_after_exit()
                            .expect("original unpublished port result position");
                    }
                    return Err(AttemptRegistrationError::Runtime(error));
                }
            }
        }
        let mut positions = positions.into_iter();
        Ok(super::port::facts::FactRole::ALL.map(|role| {
            super::transport::AttemptCallSource::new(
                parent,
                payer,
                binding.generation,
                observer,
                super::transport::AttemptCallOwner::LogicalPort(role),
                positions
                    .next()
                    .expect("one original position per port family"),
            )
        }))
    }

    pub(crate) fn prepare_port_controls(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        logical: &ActorRegistration,
        work: &WorkObligation,
    ) -> Result<super::port::control::ControlPositions, AttemptRegistrationError> {
        self.validate_port_owner(runtime, logical, work)?;
        if self.controls_bound {
            return Err(AttemptRegistrationError::InvalidConfig(
                "original controls are already bound",
            ));
        }
        let mut positions = Vec::with_capacity(2);
        for class in [InputClass::Control, InputClass::Control] {
            match self.reserve_standing(runtime, logical.actor(), class, work) {
                Ok(position) => positions.push(position),
                Err(error) => {
                    for mut position in positions {
                        position
                            .close_after_exit()
                            .expect("unpublished original port control");
                    }
                    return Err(AttemptRegistrationError::Runtime(error));
                }
            }
        }
        self.controls_bound = true;
        let mut positions = positions.into_iter();
        Ok(super::port::control::ControlPositions {
            stop: positions.next().unwrap(),
            convergence: positions.next().unwrap(),
        })
    }
    pub(crate) fn prepare_port_abort(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        logical: &ActorRegistration,
        work: &WorkObligation,
    ) -> Result<Arc<super::port::abort::AttemptAbortIngress>, AttemptRegistrationError> {
        self.validate_port_owner(runtime, logical, work)?;
        if self.abort_bound {
            return Err(AttemptRegistrationError::InvalidConfig(
                "original Abort roles are already bound",
            ));
        }
        let mut positions = Vec::with_capacity(self.failure_members.len());
        for member in &*self.failure_members {
            match self.reserve_standing(runtime, logical.actor(), InputClass::Control, work) {
                Ok(position) => positions.push((member.node_execution, position)),
                Err(error) => {
                    for (_, mut position) in positions {
                        position
                            .close_after_exit()
                            .expect("unpublished original Abort control");
                    }
                    return Err(AttemptRegistrationError::Runtime(error));
                }
            }
        }
        self.abort_bound = true;
        Ok(Arc::new(super::port::abort::AttemptAbortIngress::new(
            logical.clone(),
            self.original.clone(),
            self.root_control.activation(),
            positions,
        )))
    }
    fn validate_port_owner(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        logical: &ActorRegistration,
        work: &WorkObligation,
    ) -> Result<(), AttemptRegistrationError> {
        runtime
            .validate_registration(logical)
            .map_err(AttemptRegistrationError::Runtime)?;
        if logical.actor() != self.owner_source
            || logical.matches_scope(&self.scope)
            || !self.scope.same_scope(work.scope())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "original logical owner differs from the frozen port pair",
            ));
        }
        Ok(())
    }

    pub(crate) fn prepare_process_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
        source: novarocks_query::api::WorkerProcessObservationService,
        clock: Arc<dyn novarocks_control_runtime::actor_turn::Clock>,
    ) -> Result<super::transport::AttemptCallSource, AttemptRegistrationError> {
        let original = super::transport::AttemptProcessObserver::new(
            source,
            self.failure_members.clone(),
            clock,
        );
        self.prepare_call_source(
            runtime,
            parent,
            payer,
            observer,
            self.process_source,
            super::transport::AttemptCallOwner::Process(Arc::new(original)),
        )
    }

    pub(crate) fn prepare_publication_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
        owner: Arc<super::publication::AttemptPublicationOwner>,
    ) -> Result<super::transport::AttemptCallSource, AttemptRegistrationError> {
        if owner.activation() != self.root_control.activation()
            || !owner.matches_root(&self.root_control)
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "publication Source belongs to another original activation",
            ));
        }
        self.prepare_call_source(
            runtime,
            parent,
            payer,
            observer,
            self.publication_source,
            super::transport::AttemptCallOwner::Publication(owner),
        )
    }

    pub(crate) fn prepare_transport_release_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
    ) -> Result<super::transport::AttemptCallSource, AttemptRegistrationError> {
        self.prepare_call_source(
            runtime,
            parent,
            payer,
            observer,
            self.transport_source,
            super::transport::AttemptCallOwner::Release,
        )
    }

    pub(crate) fn prepare_read_confirmation_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
        ingress: OrderedObservationInput<CoordinatorActor>,
    ) -> Result<super::transport::AttemptCallSource, AttemptRegistrationError> {
        if !ingress.root_binding().same_original(&self.root_control) {
            return Err(AttemptRegistrationError::InvalidConfig(
                "read confirmation Source belongs to another original activation",
            ));
        }
        self.prepare_call_source(
            runtime,
            parent,
            payer,
            observer,
            self.subscription_source,
            super::transport::AttemptCallOwner::ReadConfirmation(ingress),
        )
    }

    pub(crate) fn bind_staged_subscriptions(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
        staged: super::transport::StagedSubscriptionEndpoints,
        ingress: &OrderedObservationInput<CoordinatorActor>,
    ) -> Result<PreparedBackendSubscriptions, AttemptRegistrationError> {
        if !ingress.root_binding().same_original(&self.root_control)
            || !self.scope.same_scope(parent.scope())
            || !payer.belongs_to_bound_work(&self.scope, parent.id())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "subscription Source differs from the original activation or payer",
            ));
        }
        let data = staged.data().clone();
        let endpoints = staged
            .bind(&self.failure_members, ingress)
            .map_err(AttemptRegistrationError::Subscription)?;
        let mut control = match self.prepare_call_source(
            runtime,
            parent,
            payer,
            observer,
            self.subscription_source,
            super::transport::AttemptCallOwner::SubscriptionControl(endpoints.clone()),
        ) {
            Ok(original) => original,
            Err(error) => {
                super::transport::retire_unpublished_endpoints(&endpoints);
                return Err(error);
            }
        };
        match super::transport::AttemptSubscriptions::bind(
            runtime.clone(),
            self.original.clone(),
            self.subscription_source,
            &self.root_control,
            parent,
            payer,
            observer,
            endpoints.clone(),
        ) {
            Ok(original) => Ok(PreparedBackendSubscriptions {
                original,
                control,
                endpoints,
                data,
            }),
            Err(error) => {
                assert!(
                    control
                        .close_idle()
                        .expect("original unpublished subscription control")
                );
                super::transport::retire_unpublished_endpoints(&endpoints);
                Err(AttemptRegistrationError::Runtime(error))
            }
        }
    }

    /// Use the exact clients already selected from this attempt's frozen roster.
    /// The returned paid result inventory is independent of admission results.
    pub(crate) fn prepare_send_routes(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        subscriptions: &PreparedBackendSubscriptions,
        inputs: AttemptSendInputs<'_>,
    ) -> Result<
        (
            Arc<BTreeMap<WorkerProcessId, super::transport::SendContext>>,
            TransportResultPositions,
        ),
        AttemptRegistrationError,
    > {
        if !self.scope.belongs_to_ledger(inputs.ledger)
            || !subscriptions
                .original
                .matches(&self.original, self.subscription_source)
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "send Source differs from the original attempt or frozen transport",
            ));
        }
        let idle = self.reserve_transport_results(runtime, parent, inputs.result_counts)?;
        let contexts = subscriptions
            .endpoints
            .iter()
            .map(|(node_execution, endpoint)| {
                let context = super::transport::SendContext {
                    registration: self.original.clone(),
                    ledger: inputs.ledger.clone(),
                    parent: inputs.parent,
                    scope: self.scope.clone(),
                    transport: subscriptions.data.transport_budget(),
                    client: endpoint.client.clone(),
                    apply: subscriptions.data.apply_send_port().clone(),
                    clock: inputs.clock.clone(),
                    observer: inputs.observer,
                };
                (node_execution.worker_process_id(), context)
            })
            .collect();
        Ok((Arc::new(contexts), idle))
    }

    pub(crate) fn reserve_transport_result(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
    ) -> Result<CausalInputObligation<CoordinatorActor>, ActorTurnError> {
        if !self.scope.same_scope(parent.scope()) {
            return Err(ActorTurnError::InputAuthorMismatch);
        }
        CausalInputObligation::reserve_admitted(
            runtime,
            &self.original,
            self.transport_source,
            InputClass::Lifecycle,
            parent,
        )
    }

    fn prepare_call_source(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        payer: &ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
        source: ActorId,
        owner: super::transport::AttemptCallOwner,
    ) -> Result<super::transport::AttemptCallSource, AttemptRegistrationError> {
        let binding = self
            .binding
            .get()
            .ok_or(AttemptRegistrationError::InvalidConfig(
                "call Source requires its original attempt binding",
            ))?;
        if !self.scope.same_scope(parent.scope())
            || !payer.belongs_to_bound_work(&self.scope, parent.id())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "call Source belongs to another original attempt",
            ));
        }
        let position = CausalInputObligation::reserve_admitted(
            runtime,
            &self.original,
            source,
            InputClass::Lifecycle,
            parent,
        )
        .map_err(AttemptRegistrationError::Runtime)?;
        Ok(super::transport::AttemptCallSource::new(
            parent,
            payer,
            binding.generation,
            observer,
            owner,
            position,
        ))
    }

    fn reserve_transport_results(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        parent: &WorkObligation,
        counts: [usize; 2],
    ) -> Result<TransportResultPositions, AttemptRegistrationError> {
        let mut positions = counts.map(VecDeque::with_capacity);
        for (lane, count) in counts.into_iter().enumerate() {
            for _ in 0..count {
                match self.reserve_transport_result(runtime, parent) {
                    Ok(position) => positions[lane].push_back(position),
                    Err(error) => {
                        for mut original in positions
                            .iter_mut()
                            .flat_map(|positions| positions.drain(..))
                        {
                            original
                                .close_after_exit()
                                .expect("unpublished transport result position");
                        }
                        return Err(AttemptRegistrationError::Runtime(error));
                    }
                }
            }
        }
        Ok(positions)
    }

    pub(crate) fn prepare_startup(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        startup_work: &WorkObligation,
    ) -> Result<PreparedAttemptStartup, ActorTurnError> {
        if self.startup_reserved || !self.scope.same_scope(startup_work.scope()) {
            return Err(ActorTurnError::InvalidConfig);
        }
        let mut input = self.reserve_standing(
            runtime,
            self.original.actor(),
            InputClass::Lifecycle,
            startup_work,
        )?;
        let local_exit = match self.reserve_standing(
            runtime,
            self.original.actor(),
            InputClass::Lifecycle,
            startup_work,
        ) {
            Ok(position) => position,
            Err(error) => {
                input
                    .close_after_exit()
                    .expect("unpublished startup position");
                return Err(error);
            }
        };
        let (source, witness) = AttemptStartupSource::new(self.original.clone(), input);
        let local_exit = super::port::local_exit::LocalExitInputObligation::new(
            self.original.clone(),
            local_exit,
        );
        self.startup_reserved = true;
        Ok(PreparedAttemptStartup {
            source,
            witness,
            local_exit,
        })
    }

    pub(crate) fn prepare_host(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        startup_work: &WorkObligation,
        startup: PreparedAttemptStartup,
        membership: MembershipRegistration,
        source: Box<dyn EffectSource>,
        executor: &Arc<dyn EffectExecutor>,
        transport: AttemptTransportBinding,
        originals: AttemptHostOriginals<'_>,
    ) -> Result<PreparedAttemptHost, AttemptHostPreparationRefusal> {
        let AttemptHostOriginals {
            logical,
            link,
            inputs: originals,
        } = originals;
        let transient_calls = super::geometry::CALL_SOURCES;
        let required_joins = transport
            .send
            .idle
            .iter()
            .try_fold(0usize, |n, rows| n.checked_add(rows.len()))
            .and_then(|count| count.checked_add(transient_calls))
            .and_then(|count| count.checked_add(transport.subscriptions.result_positions()))
            .and_then(|count| count.checked_add(transport.pumps.capacity()));
        let endpoints = &transport.port_binding.endpoints;
        if !self.startup_reserved
            || !self.controls_bound
            || !self.abort_bound
            || !startup.source.matches(&self.original)
            || !startup.witness.matches_registration(&self.original)
            || !startup.local_exit.matches(&self.original)
            || !self.ordered_bound
            || self.read_progress_roles.is_none()
            || !membership
                .target
                .registration
                .same_registration(&self.original)
            || !self.scope.same_scope(startup_work.scope())
            || !logical.runtime.same_runtime(runtime)
            || !logical
                .links
                .matches_loan(link, self.root_control.activation())
            || !endpoints.attempt().same_registration(&self.original)
            || !endpoints.logical().same_registration(&logical.registration)
            || endpoints.activation() != self.root_control.activation()
            || originals.activation() != self.root_control.activation()
            || !transport
                .subscriptions
                .matches(&self.original, self.subscription_source)
            || required_joins.is_none_or(|count| count > transport.retirement.capacity())
            || !transport.pumps.matches(&self.original)
            || !transport
                .retirement
                .matches_registration(runtime, &self.original)
            || !transport
                .failure
                .matches(runtime, &self.original, self.failure_work)
        {
            return Err((
                AttemptRegistrationError::InvalidConfig(
                    "attempt startup requires its original two-core Sources and Work",
                ),
                startup,
                membership,
                source,
                transport,
            ));
        }
        let PreparedAttemptStartup {
            source: startup_source,
            witness: startup,
            local_exit,
        } = startup;
        let AttemptTransportBinding {
            counter,
            retirement,
            payloads,
            ports,
            port_binding,
            process,
            publication: [publication, successor],
            release,
            read_confirmation,
            subscription_control,
            subscriptions,
            send,
            pumps,
            diagnostics,
            next_payload,
            executor: actor_transport,
            failure,
        } = transport;
        let AttemptPortSourceBinding {
            endpoints,
            creation_header,
            receipts,
            reader,
            residual,
            residual_sink,
            observation,
        } = port_binding;
        let cleanup = super::transport::BackendFailureCleanup::new(
            send.contexts.clone(),
            failure.reservation_id(),
            actor_transport.clone(),
            residual_sink,
        );
        let ordered_host = self
            .ordered_host
            .take()
            .expect("original ordered writer was bound")
            .with_read_progress(
                self.read_progress_roles
                    .take()
                    .expect("original progress roles"),
            );
        let [lifecycle] = ports;
        // No typed preflight follows this move. The same pending M/Ready and
        // rich captures now belong to the actual Source, including on a later
        // whole HostBinding registration refusal.
        let originals = originals.take();
        let source = super::transport::AttemptTransportSource::new(
            actor_transport.clone(),
            runtime.clone(),
            self.original.clone(),
            (self.backend_source, self.transport_source),
            payloads,
            [
                Some(lifecycle),
                Some(process),
                Some(publication),
                Some(successor),
                Some(release),
                Some(read_confirmation),
                Some(subscription_control),
            ],
            Some(subscriptions),
            send,
            (
                FailureContext {
                    lifecycle: self
                        .failure_lifecycle
                        .take()
                        .expect("original failure lifecycle"),
                    publications: self.failure_publications.clone(),
                },
                super::transport::AttemptFailureBinding {
                    supervisor: failure,
                    port: Box::new(cleanup),
                },
            ),
            source,
        )
        .with_releases(retirement.host_waker())
        .with_counter(counter)
        .with_pumps(pumps, diagnostics, next_payload)
        .with_failure_residual(residual, self.root_control.activation())
        .with_ports(endpoints, creation_header, receipts, reader, logical, link)
        .with_original_observation(observation);
        let source = match originals {
            Some(originals) => source.with_backend_originals(originals),
            None => source,
        };
        Ok(PreparedAttemptHost {
            binding: HostBinding {
                scope: self.scope.clone(),
                registration: self.original.clone(),
                kind: CoordinatorActorKind::Attempt,
                config: self.config,
                policy: CoordinatorLanePolicy::attempt(),
                startup: Some(startup_source),
                membership: None,
                local_exit: Some(local_exit),
                ordered_observations: Some(ordered_host),
                source: Box::new(source),
                executor: Arc::new(super::transport::AttemptTransportExecutor {
                    actor_transport,
                    other: executor.clone(),
                }),
                transport: Some(retirement),
            },
            startup,
            membership,
        })
    }

    pub(crate) fn root_control_binding(&self) -> &RootControlBinding {
        &self.root_control
    }

    pub(crate) fn bind_membership(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        work: &WorkObligation,
    ) -> Result<MembershipRegistration, AttemptRegistrationError> {
        if self.members.is_none() || !self.scope.same_scope(work.scope()) {
            return Err(AttemptRegistrationError::InvalidConfig(
                "attempt membership requires its unused original roster and Work",
            ));
        }
        let standing = self
            .reserve_standing(runtime, self.membership_source, InputClass::Ordinary, work)
            .map_err(AttemptRegistrationError::Runtime)?;
        Ok(MembershipTarget::register(
            self.original.clone(),
            self.members
                .take()
                .expect("the original roster was checked"),
            CoalescingInput::new(standing, membership_input),
        ))
    }

    /// Reserve one stable Ordinary notification role for each frozen
    /// node execution on the same original observation Source.
    pub(crate) fn bind_read_progress(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        observation_work: &WorkObligation,
        backing: Option<&ObservationBackingPin>,
    ) -> Result<BTreeMap<NodeExecutionRef, ReadProgressInput>, ObservationError> {
        if self.read_progress_roles.is_some() || self.startup_reserved {
            return Err(ObservationError::Busy);
        }
        if !self.scope.same_scope(observation_work.scope()) {
            return Err(ObservationError::Runtime(
                ActorTurnError::InputAuthorMismatch,
            ));
        }
        let mut roles: BTreeMap<_, ReadProgressInput> = BTreeMap::new();
        for member in self.failure_members.iter() {
            let standing = match self.reserve_standing(
                runtime,
                self.subscription_source,
                InputClass::Ordinary,
                observation_work,
            ) {
                Ok(standing) => standing,
                Err(error) => {
                    for role in roles.values() {
                        role.close_after_exit().expect("unpublished progress role");
                    }
                    return Err(ObservationError::Runtime(error));
                }
            };
            roles.insert(
                member.node_execution,
                ReadProgressInput::new(&self.original, member.node_execution, standing)
                    .with_backing(backing.cloned()),
            );
        }
        self.read_progress_roles = Some(roles.values().cloned().collect());
        Ok(roles)
    }

    #[cfg(test)]
    pub(crate) fn observation_resources(
        node_execution_count: usize,
    ) -> Result<ReservationResources, ObservationError> {
        Self::observation_resources_with_budget(
            ObservationBudget::for_task_attempt(),
            node_execution_count,
        )
    }

    // This is the same quote and original reservation recipe for both callers.
    pub(in crate::task_execution::host) fn observation_resources_with_budget(
        budget: ObservationBudget,
        node_execution_count: usize,
    ) -> Result<ReservationResources, ObservationError> {
        let backing = ObservationBackingQuote::new(budget, node_execution_count)?;
        let quota = budget
            .byte_window()
            .and_then(|window| Ok(window.checked_add(backing.quota())?))
            .map_err(|error| ObservationError::Runtime(error.into()))?;
        Ok(ReservationResources::new(
            quota,
            OwnedSlotNeed {
                work_headers: 1,
                inputs: budget.total_positions,
                ..Default::default()
            },
        ))
    }

    /// Assemble the attempt's real credits, stream publishers, and canonical
    /// QA request owner before the shared writer is published.
    pub(crate) fn bind_observation_source<T: super::observations::source::RootControlProjection>(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        backing: ObservationSourceBacking<'_>,
        root_control_work: &WorkObligation,
        requests: &Arc<T>,
        clock: Arc<dyn MonotonicClock>,
        progress: Waker,
    ) -> Result<OrderedObservationInput<CoordinatorActor>, ObservationError> {
        if self.ordered_bound || self.read_progress_roles.is_some() {
            return Err(ObservationError::Busy);
        }
        if !requests.matches(&self.root_control) || self.scope.same_scope(root_control_work.scope())
        {
            return Err(ObservationError::InvalidRootControl);
        }
        let budget = backing.budget;
        let quote = ObservationBackingQuote::new(budget, self.failure_members.len())?;
        let metadata = PaidObservationMetadata::take_from(
            quote,
            backing.work,
            backing.positions,
            progress.clone(),
        )?;
        let roles = match self.bind_read_progress(runtime, backing.work, Some(&metadata.pin())) {
            Ok(roles) => roles,
            Err(error) => {
                metadata.retire_unpublished();
                return Err(error);
            }
        };
        let credits = match ObservationCredits::bind(
            budget,
            roles.keys().copied(),
            backing.work,
            backing.positions,
            Some(metadata.pin()),
        ) {
            Ok(credits) => credits,
            Err(error) => {
                self.read_progress_roles = None;
                for role in roles.values() {
                    role.close_after_exit()
                        .expect("unpublished read progress role");
                }
                drop(roles);
                metadata.retire_unpublished();
                return Err(error);
            }
        };
        let source = BoundObservationSource::new(
            self.root_control.clone(),
            requests.clone(),
            credits,
            roles,
            metadata.clone(),
        );
        match self.bind_observations(
            runtime,
            backing.work,
            root_control_work,
            source.clone(),
            clock,
            progress,
        ) {
            Ok(ingress) => {
                requests.bind_ingress(&ingress)?;
                Ok(ingress)
            }
            Err(error) => {
                self.read_progress_roles = None;
                source
                    .retire_unpublished()
                    .expect("unpublished observation Source");
                drop(source);
                metadata.retire_unpublished();
                Err(error)
            }
        }
    }

    /// One original writer owns both mailbox classes for this registration.
    /// A later Control input therefore cannot overtake its Lifecycle prefix.
    pub(crate) fn bind_observations(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        observation_work: &WorkObligation,
        root_control_work: &WorkObligation,
        pool: Arc<dyn ObservationSourcePool>,
        clock: Arc<dyn MonotonicClock>,
        progress: Waker,
    ) -> Result<OrderedObservationInput<CoordinatorActor>, ObservationError> {
        if self.ordered_bound {
            return Err(ObservationError::Busy);
        }
        if !self
            .root_control
            .same_original(&pool.fixed_root_control_binding())
            || !self.scope.same_scope(observation_work.scope())
            || self.scope.same_scope(root_control_work.scope())
        {
            return Err(ObservationError::InvalidRootControl);
        }
        let mut observations = self
            .reserve_standing(
                runtime,
                self.observation_source,
                InputClass::Lifecycle,
                observation_work,
            )
            .map_err(ObservationError::Runtime)?;
        let controls = match self.reserve_standing(
            runtime,
            self.observation_source,
            InputClass::Control,
            root_control_work,
        ) {
            Ok(controls) => controls,
            Err(error) => {
                observations
                    .close_after_exit()
                    .expect("unpublished observation position is unused");
                return Err(ObservationError::Runtime(error));
            }
        };
        let reply_author = controls
            .author()
            .expect("original admitted root-control position");
        let ingress = OrderedObservationInput::new(
            observations,
            controls,
            pool,
            self.root_control.clone(),
            clock,
            |input| CoordinatorInput::Attempt(Box::new(input)),
            progress,
        )
        .map_err(|(error, mut observations, mut controls)| {
            observations
                .close_after_exit()
                .expect("unpublished observation position is unused");
            controls
                .close_after_exit()
                .expect("unpublished root-control position is unused");
            error
        })?;
        self.root_control.bind_reply_author(reply_author);
        self.ordered_host = Some(OrderedObservationHost::new(ingress.clone()));
        self.ordered_bound = true;
        Ok(ingress)
    }

    #[cfg(test)]
    pub(crate) fn reserve_backend_receipt(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        work: &WorkObligation,
        key: SendKey,
        kind: novarocks_execution_types::OperationKind,
    ) -> Result<BackendReceiptInput, ActorTurnError> {
        if !self.scope.same_scope(work.scope()) {
            return Err(ActorTurnError::InputAuthorMismatch);
        }
        let position =
            self.reserve_standing(runtime, self.backend_source, InputClass::Lifecycle, work)?;
        Ok(BackendReceiptInput::new(key, kind, position))
    }

    pub(super) fn reserve_standing(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        source: ActorId,
        class: InputClass,
        work: &WorkObligation,
    ) -> Result<StandingInputObligation<CoordinatorActor>, ActorTurnError> {
        runtime
            .reserve_admitted_input_for(&self.original, source, class, work)?
            .into_standing_input()
            .map_err(|(error, original)| {
                original
                    .revoke_unused()
                    .expect("the unused input position can be revoked");
                error
            })
    }

    /// Attach already admitted roles from this exact registration before
    /// opening protocol ingress. The caller continues to own their custody.
    pub(crate) fn bind(
        &mut self,
        authors: AttemptEffectAuthors,
    ) -> Result<(), AttemptRegistrationError> {
        use AttemptRegistrationError::InvalidConfig;
        if self.binding.get().is_some() {
            return Err(InvalidConfig(
                "attempt effect authors were already installed",
            ));
        }
        for author in [
            &authors.business,
            &authors.publication,
            &authors.reply,
            &authors.cleanup,
            &authors.settlement,
        ] {
            if !self.original.matches_input_author(author)
                || author.work().scope != self.original.scope_id()
                || author.generation() != self.original.initial_epoch()
            {
                return Err(InvalidConfig(
                    "attempt effect author belongs to a different registration",
                ));
            }
        }
        assert!(
            self.binding
                .set(AttemptBinding {
                    #[cfg(novarocks_dev_controls)]
                    control_rpc: self.control_rpc.take(),
                    root_control: self.root_control.clone(),
                    authors,
                    generation: self.original.initial_epoch()
                })
                .is_ok(),
            "source authors bind once"
        );
        Ok(())
    }

    pub(crate) fn bind_source_parent(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        work: &WorkObligation,
        payer: &ReservationObligation,
    ) -> Result<(), AttemptRegistrationError> {
        if !payer.belongs_to_bound_work(&self.scope, work.id()) {
            return Err(AttemptRegistrationError::InvalidConfig(
                "source parent mismatch",
            ));
        }
        // An unused position establishes CR's exact registration/work
        // provenance. The author keeps that provenance after the position
        // is revoked. Work lifetime remains owned by AttemptHostFunding.
        let original = runtime
            .reserve_admitted_input_for(
                &self.original,
                self.backend_source,
                InputClass::Lifecycle,
                work,
            )
            .map_err(AttemptRegistrationError::Runtime)?;
        let author = original.author();
        original
            .revoke_unused()
            .map_err(AttemptRegistrationError::Runtime)?;
        let author = author.map_err(AttemptRegistrationError::Runtime)?;
        self.bind(AttemptEffectAuthors {
            business: author.clone(),
            publication: author.clone(),
            reply: author.clone(),
            cleanup: author.clone(),
            settlement: author,
        })
    }
}

impl AttemptActor {
    pub(crate) fn register(
        runtime: &ActorRuntime<CoordinatorActor>,
        start: AttemptStart,
        members: &Arc<[FrozenMember]>,
        scope: ScopeHandle,
        config: ActorConfig,
        failure_work: &WorkObligation,
    ) -> Result<AttemptActorRegistration, AttemptRegistrationError> {
        Self::register_with_core(
            runtime,
            start,
            members,
            scope,
            config,
            failure_work,
            |start| {
                Core::new(
                    start,
                    crate::task_execution::manifest_projection::price_task,
                )
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_with_core(
        runtime: &ActorRuntime<CoordinatorActor>,
        start: AttemptStart,
        members: &Arc<[FrozenMember]>,
        scope: ScopeHandle,
        config: ActorConfig,
        failure_work: &WorkObligation,
        create_core: impl FnOnce(AttemptStart) -> Result<Core, AttemptFailure>,
    ) -> Result<AttemptActorRegistration, AttemptRegistrationError> {
        config
            .validate()
            .map_err(AttemptRegistrationError::InvalidConfig)?;
        if config.mailbox != start.sources.mailbox {
            return Err(AttemptRegistrationError::InvalidConfig(
                "attempt config cannot fit its original input and output",
            ));
        }
        let actor = runtime_source(start.sources.actor);
        let owner = runtime_source(start.sources.owner);
        let backend_source = runtime_source(start.sources.backend_source);
        let transport_source = runtime_source(start.sources.transport);
        let subscription_source = runtime_source(start.sources.subscription);
        let process_source = runtime_source(start.sources.process);
        let publication_source = runtime_source(start.sources.publication);
        let observation_source = runtime_source(start.sources.observation);
        let membership_source = runtime_source(start.sources.membership);
        if !members
            .iter()
            .map(|row| &row.node_execution)
            .eq(start.plan.headers.keys())
        {
            return Err(AttemptRegistrationError::InvalidConfig(
                "attempt membership roster differs from the frozen node executions",
            ));
        }
        let activation = start.activation.identity;
        let root = start.plan.graph.root;
        if activation.execution() != root.query_execution_id() {
            return Err(AttemptRegistrationError::InvalidConfig(
                "attempt root differs from its activation",
            ));
        }
        let binding = Arc::new(OnceLock::new());
        let dynamic_pump = start
            .plan
            .pumps
            .iter()
            .find_map(|(id, kind)| (*kind == PumpKind::DynamicFilters).then_some(*id));
        let split_pump = start
            .plan
            .pumps
            .iter()
            .find_map(|(id, kind)| (*kind == PumpKind::SplitAssignment).then_some(*id));
        let read_final_task_info =
            start.activation.policy.reads_final_task_info() || start.observe_lifecycle_diagnostics;
        let cleanup_budget = start.plan.max_error_duration;
        let retry = start.plan.retry;
        let core = create_core(start).map_err(AttemptRegistrationError::Core)?;
        let adapter = Self {
            actor,
            owner,
            core,
            binding: binding.clone(),
        };
        let original = runtime
            .register_supervised_bound_with_source_cut(
                actor,
                scope.clone(),
                CoordinatorActor::Attempt(Box::new(adapter)),
                config,
                failure_work,
                backend_source,
            )
            .map_err(|(error, _)| AttemptRegistrationError::Runtime(error))?;
        let root_control =
            RootControlBinding::for_registered_source(original.clone(), activation, root)
                .expect("the registered root belongs to the same activation");
        let failure_publications = Arc::new(FailurePublications::new(
            original.clone(),
            activation,
            &scope,
        ));
        Ok(AttemptActorRegistration {
            original,
            scope,
            backend_source,
            transport_source,
            subscription_source,
            owner_source: owner,
            process_source,
            publication_source,
            observation_source,
            membership_source,
            members: Some(members.clone()),
            failure_members: members.clone(),
            #[cfg(novarocks_dev_controls)]
            control_rpc: None,
            failure_lifecycle: Some(FailureLifecycle::freeze(
                members.iter().map(|member| member.node_execution),
                cleanup_budget,
                retry,
            )),
            failure_publications,
            failure_work: failure_work.reference(),
            dynamic_pump,
            split_pump,
            read_final_task_info,
            root_control,
            ordered_host: None,
            ordered_bound: false,
            read_progress_roles: None,
            startup_reserved: false,
            abort_bound: false,
            controls_bound: false,
            config,
            binding,
        })
    }

    pub(crate) fn handle(
        &mut self,
        now: Tick,
        input: InputEnvelope,
        value: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        let claim = AttemptInputClaim {
            source: attempt_source(input.source),
            input: AttemptInputId(positive(input.input.get())),
            backend_cut: step.input_source_cut().map(project_cut),
            selected_cut: step.selected_source_cut().map(project_cut),
        };
        let class = input.class;
        let input = match value {
            CoordinatorInput::Timer => AttemptInput::Timer,
            CoordinatorInput::AttemptInfrastructureFailed => {
                assert_eq!(input.source, self.actor);
                assert_eq!(class, InputClass::Lifecycle);
                std::panic::panic_any(AttemptFailure::OwnerFailed);
            }
            CoordinatorInput::AttemptStartup(StartupInput::Bootstrap) => AttemptInput::Bootstrap,
            CoordinatorInput::AttemptStartup(StartupInput::StartProtocol) => {
                AttemptInput::StartProtocol
            }
            CoordinatorInput::Membership(view) => AttemptInput::Membership(view.0),
            CoordinatorInput::Attempt(input) => *input,
            CoordinatorInput::Logical(_)
            | CoordinatorInput::LogicalInfrastructureFailed
            | CoordinatorInput::LogicalHostSettled => {
                panic!("logical input entered the production attempt actor")
            }
            #[cfg(test)]
            CoordinatorInput::Test(_) => panic!("test input entered the production attempt actor"),
        };
        assert_eq!(
            class,
            input_class(&input),
            "attempt input used the wrong mailbox class"
        );
        #[cfg(novarocks_dev_controls)]
        if let AttemptInput::Executor(ExecutorFact::Operation(observation)) = &input
            && let Some(control) = self
                .binding
                .get()
                .and_then(|binding| binding.control_rpc.as_ref())
        {
            control.panic_after_acceptance(observation);
        }
        let mut result = self
            .core
            .handle(
                MonotonicInstant::from_origin(Duration::from_nanos(now.0)),
                claim,
                input,
            )
            .unwrap_or_else(|error| {
                std::panic::panic_any(AttemptFailure::TaskProtocol(Box::new(error)))
            });
        let notices = step_notices(&mut result);
        step.reserve_effect_batch(result.effects.len() + notices.iter().flatten().count());
        let mut context = TurnContext {
            step,
            binding: self.binding.get(),
        };
        if result.stop_producing {
            context.step.stop_producing();
        }
        match result.selection {
            InputSelection::Only(source) => context
                .step
                .select_input_source_with_owner(runtime_source(source), self.owner),
            InputSelection::Prefer(source) => context
                .step
                .prefer_input_source_with_owner(runtime_source(source), self.owner),
        }

        let mut headers = BTreeMap::new();
        for effect in result.effects {
            // The logical port must own the original dispatch record before
            // its matching batch can reach the transport start fence.
            if let EffectBody::Port(port) = &effect.body
                && let novarocks_attempt::port_output::AttemptToLogicalBody::HeaderDispatch {
                    send,
                    settlement: novarocks_coordination_types::AttemptIssueSettlement::TransportOwned,
                    ..
                } = port.body
            {
                assert!(
                    headers
                        .insert(send, ActionId::new(effect.id.get()).unwrap())
                        .is_none()
                );
            }
            let predecessor = headers.remove(&effect.id);
            if matches!(&effect.body,EffectBody::SendBatch{batch} if batch.header().is_some()) {
                assert!(predecessor.is_some());
            }
            context.emit(effect, predecessor);
        }
        assert!(headers.is_empty(), "unpaired header dispatch");
        for (action, metadata) in notices.into_iter().flatten() {
            let binding = context
                .binding
                .expect("attempt notice uses its original Source");
            let author = &binding.authors.settlement;
            context
                .step
                .effect_from_author(
                    author,
                    descriptor(action, author.work(), EffectKind::Settlement),
                    metadata,
                )
                .unwrap();
        }
    }

    pub(crate) fn next_deadline(&self) -> Option<Tick> {
        self.core
            .next_deadline()
            .map(|at| Tick(u64::try_from(at.since_origin().as_nanos()).unwrap_or(u64::MAX)))
    }
}

/// Processing the original ordered control releases its ingress barrier.
/// A failure observed at that same instant keeps its own reporting action.
fn step_notices(
    step: &mut novarocks_attempt::AttemptStep,
) -> [Option<(u64, CoordinatorEffect)>; 2] {
    let root = step.root_control_processed.map(|(action, input)| {
        (
            action.get(),
            CoordinatorEffect::AttemptRootControlProcessed(
                InputId::new(input.0.get()).expect("original input id"),
            ),
        )
    });
    let reporting = step.notice_action.map(|action| {
        (
            action.get(),
            CoordinatorEffect::AttemptNotice(Arc::new(AttemptNotice {
                diagnostic_failure: step.diagnostic_failure.take(),
                round_failure: step.round_result.take().and_then(Result::err),
            })),
        )
    });
    [root, reporting]
}

pub(crate) fn input_class(input: &AttemptInput) -> InputClass {
    match input {
        AttemptInput::Timer => InputClass::Timer,
        AttemptInput::Membership(_)
        | AttemptInput::Executor(
            ExecutorFact::ReadProgress(_)
            | ExecutorFact::PumpTaskUpdate { .. }
            | ExecutorFact::SplitProfile { .. },
        ) => InputClass::Ordinary,
        AttemptInput::Port(port)
            if matches!(
                &port.body,
                LogicalToAttemptBody::Abort { .. }
                    | LogicalToAttemptBody::Stop { .. }
                    | LogicalToAttemptBody::SealRequest { .. }
                    | LogicalToAttemptBody::TerminalControlDemand { .. }
                    | LogicalToAttemptBody::BeginConvergence { .. }
            ) =>
        {
            InputClass::Control
        }
        AttemptInput::Bootstrap
        | AttemptInput::StartProtocol
        | AttemptInput::Port(_)
        | AttemptInput::Executor(_) => InputClass::Lifecycle,
    }
}

struct TurnContext<'step, 'runtime> {
    step: &'step mut ActorStep<'runtime, CoordinatorEffect>,
    binding: Option<&'step AttemptBinding>,
}

impl TurnContext<'_, '_> {
    fn emit(&mut self, effect: AttemptEffect, predecessor: Option<ActionId>) {
        let (kind, author) = {
            let binding = self
                .binding
                .expect("attempt effect uses its original Source");
            let authors = &binding.authors;
            match effect.class {
                EffectClass::Business => (EffectKind::Business, &authors.business),
                EffectClass::Publication => (EffectKind::Publication, &authors.publication),
                EffectClass::Reply => {
                    let author = match &effect.body {
                        EffectBody::Port(port) if matches!(port.body,
                            novarocks_attempt::port_output::AttemptToLogicalBody::SealResult { .. }
                            | novarocks_attempt::port_output::AttemptToLogicalBody::TerminalControlResult { .. }
                        ) => binding.root_control.reply_author().expect("original root-control reply author"),
                        _ => &authors.reply,
                    };
                    (EffectKind::Reply, author)
                }
                EffectClass::Cleanup => (EffectKind::Cleanup, &authors.cleanup),
                EffectClass::Settlement => (EffectKind::Settlement, &authors.settlement),
            }
        };
        let mut description = descriptor(effect.id.get(), author.work(), kind);
        description.dependencies.extend(predecessor);
        self.step
            .effect_from_author(
                author,
                description,
                CoordinatorEffect::Attempt(
                    crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope::new(
                        effect,
                    ),
                ),
            )
            .expect("all original attempt effects fit the reserved batch");
    }
}

pub(crate) fn descriptor(id: u64, work: ScopedWorkRef, kind: EffectKind) -> EffectDescriptor {
    EffectDescriptor {
        id: ActionId::new(id).expect("original nonzero action"),
        work,
        kind,
        dependencies: Vec::new(),
    }
}

fn positive(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("original nonzero runtime identity")
}
fn attempt_source(source: ActorId) -> AttemptSourceId {
    AttemptSourceId(positive(source.get()))
}
fn runtime_source(source: AttemptSourceId) -> ActorId {
    ActorId::new(source.0.get()).expect("original nonzero attempt source")
}
fn project_cut(cut: InputSourceCut) -> AttemptSourceCut {
    AttemptSourceCut {
        source: attempt_source(cut.source),
        tail: cut.tail.map(|id| AttemptInputId(positive(id.get()))),
    }
}

#[cfg(test)]
pub(crate) mod tests;
