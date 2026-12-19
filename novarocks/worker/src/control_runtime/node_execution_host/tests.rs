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

//! These tests drive private Work custody through the original host and ledger.

mod host_wakes;
mod io_bank;
mod lifecycle_bank;
mod owner_cells;
use super::*;
pub(super) use crate::control_runtime::actors::{
    ControlActor, ControlMessage, RequestMetadata, WorkerMessage,
};
pub(super) use crate::control_runtime::service::WorkerService;
pub(super) use crate::control_runtime_policy::IngressPositionLimits;
pub(super) use novarocks_control_runtime::{
    actor::ActorConfig,
    actor_turn::StandingInputObligation,
    publication::{PublishedReply, PublishedSnapshot},
};
pub(super) use novarocks_control_runtime_core::capacity::ResourceVector;
pub(super) use novarocks_control_runtime_core::{
    effect::EffectState,
    identity::{Generation, InputId, Tick},
    mailbox::InputClass,
};
pub(super) use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
pub(super) use novarocks_execution_types::{
    ContentFingerprint, CredentialDomainId, CredentialEpoch, NodeExecutionState, OperationOutcome,
    TaskOperationId,
};
pub(super) use novarocks_worker_decisions::{
    control::{ControlConfig, ControlCore, ControlInput, HeaderFacts},
    creation::PayloadId,
    node_execution::{NodeExecutionConfig, RequestResult},
    retention::MonotonicInstant,
};
pub(super) use std::{sync::Arc, time::Duration};

pub(super) fn actual_component_inventory(fixture: &Harness) -> [u64; 2] {
    let root = fixture.scope.snapshot().unwrap();
    let child = fixture
        .service
        .node_execution(fixture.identity)
        .and_then(|address| {
            let host = address.lock()?;
            host.resources
                .scope
                .as_ref()
                .map(|scope| scope.snapshot().unwrap())
        });
    [
        u64::try_from(root.work + child.map_or(0, |s| s.work)).unwrap(),
        u64::try_from(root.storage + child.map_or(0, |s| s.storage)).unwrap(),
    ]
}
pub(super) fn finish_unused_bundle(bundle: &mut ReservationObligation) {
    let quota = bundle.resources().unwrap().quota;
    bundle.release_quota(&quota).unwrap();
    bundle.finish().unwrap();
}
pub(super) fn generation() -> Generation {
    Generation::new(1).unwrap()
}
pub(super) fn control_actor() -> ActorId {
    ActorId::new(1).unwrap()
}
pub(super) fn node_execution_actor() -> ActorId {
    ActorId::new(2).unwrap()
}
pub(super) fn operation(value: u8) -> TaskOperationId {
    let mut bytes = [value; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    TaskOperationId::try_from_bytes(bytes).unwrap()
}
pub(super) fn exit(role: &mut HostMetadataResources) {
    role.work.body_exited().unwrap();
    role.work.captures_exited().unwrap();
}
pub(super) fn release(role: &mut HostMetadataResources) {
    assert!(
        role.work.actual_exit_ready().unwrap(),
        "the original fixture parent still owns live work: scope={:?}, work={:?}, lifecycle={:?}, inventory={:?}",
        role.work.scope().id(),
        role.work.id(),
        role.work.scope().work_lifecycle(role.work.id()).unwrap(),
        role.work.scope().snapshot().unwrap(),
    );
    let quota = role.capacity.resources().unwrap().quota;
    role.capacity.release_quota(&quota).unwrap();
    role.capacity.finish().unwrap();
}

// The real ControlActor issues the original metadata receipt and NodeExecution
// guard. This fixture owns the original roles; no EffectTicket or
// protocol Core is fabricated by an adapter.
pub(super) struct Harness {
    pub(super) ledger: RuntimeLedger,
    pub(super) scope: ScopeHandle,
    pub(super) runtime: ActorRuntime<WorkerActor>,
    pub(super) service: WorkerService,
    pub(super) metadata_resources: Vec<HostMetadataResources>,
    pub(super) input: StandingInputObligation<WorkerActor>,
    pub(super) route: PublishedSnapshot<NodeExecutionState>,
    pub(super) replies: BTreeMap<TaskOperationId, PublishedReply<RequestResult>>,
    pub(super) completed: Vec<(TaskOperationId, RequestResult)>,
    directory_snapshot: PublishedSnapshot<super::super::node_metrics::ControlRetentionProjection>,
    pub(super) node_execution_owner: Option<HostMetadataResources>,
    pub(super) policy: ControlRuntimePolicy,
    pub(super) storage: AdmissionStorage,
    pub(super) identity: NodeExecutionRef,

    pub(super) now: Tick,
    pub(super) model_establishment_decision:
        Option<novarocks_worker_decisions::node_execution::HeaderDecision>,
    pub(super) capture_control: bool,
    retirement_identity:
        Option<crate::control_runtime::node_execution_lifecycle::NodeExecutionRetirementIdentity>,
}
impl Harness {
    pub(super) fn new(node_execution_storage: StorageNeed) -> Self {
        Self::new_with_request_capacity(node_execution_storage, 0)
    }
    pub(super) fn new_with_request_capacity(
        node_execution_storage: StorageNeed,
        requests: usize,
    ) -> Self {
        Self::new_with_node_execution_identity(node_execution_storage, requests, 0, None)
    }
    pub(super) fn new_with_node_execution_identity(
        node_execution_storage: StorageNeed,
        _requests: usize,
        _former_task_positions: usize,
        identity: Option<NodeExecutionRef>,
    ) -> Self {
        let policy = ControlRuntimePolicy::try_new(IngressPositionLimits {
            ordinary_running: 1,
            ordinary_waiting: 0,

            root_read_holders: 1,
        })
        .unwrap();
        // Control owns its three actual roles, a timer and one sequential
        // return/request position. Only the real NodeExecution pays separately.
        let limits = ResourceVector::default();
        let ledger = RuntimeLedger::new(limits);
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let mut metadata_resources = Vec::new();
        for (index, kind) in [WorkKind::Cleanup, WorkKind::Step, WorkKind::Step]
            .into_iter()
            .enumerate()
        {
            let mut need = StorageNeed {
                work: 1,
                ..StorageNeed::default()
            };
            if index != 0 {
                need.inputs = 1;
                need.batches = 1;
                need.effects = ControlActor::BATCH_SLOTS;
            }
            if index == 2 {
                need.replies = 2;
            }
            let (mut work, capacity) = scope
                .reserve_next(
                    generation(),
                    need.resources().unwrap(),
                    kind,
                    WorkAdmission::External,
                )
                .unwrap()
                .bind(kind)
                .unwrap();
            if kind == WorkKind::Step {
                work.start().unwrap();
            }
            metadata_resources.push(HostMetadataResources { work, capacity });
        }
        let identity = identity.unwrap_or_else(|| {
            NodeExecutionRef::new(
                QueryExecutionId::new(QueryId::new(8701, 8702), AttemptId::new(1).unwrap())
                    .unwrap(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        });
        let storage = AdmissionStorage {
            loading: policy.loading.resources().unwrap(),
            accepted: policy.accepted.resources().unwrap(),
            node_execution: node_execution_storage.resources().unwrap(),
        };
        let core = ControlCore::new(
            identity.worker_process_id(),
            ControlConfig {
                info_max_age: std::time::Duration::from_secs(60),
            },
            MonotonicInstant::ORIGIN,
        )
        .unwrap();

        let actor = ControlActor::new(
            core,
            scope.clone(),
            storage.clone(),
            metadata_resources[1].work.reference(),
            metadata_resources[0].work.reference(),
        );
        let runtime = ActorRuntime::new();
        runtime
            .register_supervised_next(
                control_actor(),
                scope.clone(),
                WorkerActor::Control(Box::new(actor)),
                ActorConfig {
                    mailbox: [1, 1, 1, 1],
                    max_batches: 4,
                    max_effects_per_step: crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                    max_dependencies_per_effect:
                        crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                    turn_budget: crate::control_runtime::actors::ControlActor::TURN_BUDGET,
                    max_step_work: crate::control_runtime::actors::ControlActor::BATCH_COST,
                },
                &metadata_resources[0].work,
            )
            .unwrap_or_else(|(error, _)| panic!("actual Control actor registration: {error:?}"));
        let input = runtime
            .reserve_admitted_input(
                control_actor(),
                ActorId::new(90).unwrap(),
                InputClass::Lifecycle,
                &metadata_resources[2].work,
            )
            .unwrap()
            .into_standing_input()
            .unwrap();
        let service = WorkerService::from_admitted_control(
            runtime.clone(),
            ledger.clone(),
            control_actor(),
            &metadata_resources[0].work,
        );
        Self {
            ledger,
            scope: scope.clone(),
            service,
            runtime,
            metadata_resources,
            input,
            route: PublishedSnapshot::new(&scope, Arc::new(NodeExecutionState::Absent)),
            replies: BTreeMap::new(),
            completed: Vec::new(),
            directory_snapshot: PublishedSnapshot::new(
                &scope,
                Arc::new(super::super::node_metrics::ControlRetentionProjection {
                    control_retention: Default::default(),
                }),
            ),
            node_execution_owner: None,
            policy,
            storage,
            identity,
            now: Tick(1),
            model_establishment_decision: None,
            capture_control: false,
            retirement_identity: None,
        }
    }
    pub(super) fn binding(
        &self,
        actor: ActorId,
        materialize: &EffectTicket<WorkerAction>,
    ) -> NodeExecutionHostBinding {
        let establishment = match &materialize.effect {
            WorkerAction::Control {
                effect:
                    ControlEffect::Materialize {
                        header: establishment,
                        ..
                    },
                ..
            } => *establishment,
            _ => panic!("NodeExecution binding requires its actual Materialize facts"),
        };
        self.binding_with_establishment(actor, establishment)
    }
    pub(super) fn binding_with_establishment(
        &self,
        actor: ActorId,
        establishment: novarocks_worker_decisions::node_execution::HeaderClaim,
    ) -> NodeExecutionHostBinding {
        NodeExecutionHostBinding {
            info_max_age: std::time::Duration::from_secs(60),
            actor,
            health: Arc::new(
                novarocks_execution::runtime::execution_health::ExecutionHealth::new(),
            ),
            core: NodeExecutionCore::new(
                self.identity,
                std::num::NonZeroU64::MIN,
                establishment,
                NodeExecutionConfig {
                    client_timeout: std::time::Duration::from_secs(30),
                    info_max_age: std::time::Duration::from_secs(60),
                    metric_publish_interval: Duration::from_millis(100),
                },
            )
            .unwrap(),
            policy: self.policy,
            storage: self.storage.clone(),
        }
    }
    pub(super) fn command(
        &mut self,
        command: ControlInput,
        request: Option<TaskOperationId>,
    ) -> Option<EffectTicket<WorkerAction>> {
        if let Some(request) = request {
            assert!(
                self.replies
                    .insert(request, PublishedReply::new(&self.scope))
                    .is_none()
            );
        }
        let input = self
            .input
            .fill(WorkerMessage::Control(ControlMessage::Command {
                work: self.metadata_resources[2].work.reference(),
                request: request.map(|operation| RequestMetadata {
                    operation,
                    deadline: MonotonicInstant::from_origin(Duration::from_secs(100)),
                }),
                command,
            }))
            .unwrap();
        assert!(self.runtime.poll_one(self.now).unwrap());
        let materialize = self.drain(input);
        if materialize.is_none() {
            self.runtime.retire_input(control_actor(), input).unwrap();
        }
        materialize
    }
    pub(super) fn drain(&mut self, input: InputId) -> Option<EffectTicket<WorkerAction>> {
        let mut materialize = None;
        loop {
            let inventory = self
                .runtime
                .committed_effects(control_actor(), input)
                .unwrap();
            let states: BTreeMap<_, _> = inventory
                .iter()
                .map(|(descriptor, state)| (descriptor.id, *state))
                .collect();
            for (descriptor, state) in inventory {
                if state == EffectState::Pending {
                    for predecessor in descriptor.dependencies {
                        if states[&predecessor] == EffectState::Completed {
                            self.runtime
                                .acknowledge_dependency(
                                    control_actor(),
                                    input,
                                    descriptor.id,
                                    predecessor,
                                )
                                .unwrap();
                        }
                    }
                }
            }
            let ready = self
                .runtime
                .ready_effects(
                    control_actor(),
                    input,
                    self.runtime
                        .committed_effects(control_actor(), input)
                        .unwrap()
                        .len(),
                )
                .unwrap();
            if ready.is_empty() {
                break;
            }
            for action in ready {
                let ticket = self
                    .runtime
                    .take_effect(control_actor(), input, action)
                    .unwrap();
                match &ticket.effect {
                    WorkerAction::Control {
                        effect: ControlEffect::Materialize { .. },
                        ..
                    } => {
                        assert!(materialize.replace(ticket).is_none());
                        continue;
                    }
                    WorkerAction::ControlRetention(projection) => {
                        self.runtime
                            .commit_snapshot(
                                &ticket,
                                &self.directory_snapshot,
                                Arc::new(*projection),
                            )
                            .unwrap();
                    }
                    WorkerAction::Control {
                        effect:
                            ControlEffect::Route {
                                node_execution,
                                state,
                                ..
                            },
                        ..
                    } => {
                        assert_eq!(*node_execution, self.identity);
                        if let Some(decision) = &self.model_establishment_decision {
                            if *state == NodeExecutionState::Active {
                                assert_eq!(decision.state, NodeExecutionState::Active);
                                assert_eq!(decision.outcome, Ok(OperationOutcome::Accepted));
                                let original = decision.acknowledgement.as_ref().expect(
                                    "Active follows the actual NodeExecution acknowledgement",
                                );
                                assert_eq!(original.outcome, OperationOutcome::Accepted);
                                assert_eq!(original.receipt.node_execution(), self.identity);
                                assert_eq!(original.receipt.state(), NodeExecutionState::Active);
                            }
                        } else {
                            assert_ne!(
                                *state,
                                NodeExecutionState::Active,
                                "metadata bootstrap is not materialization"
                            );
                        }
                        drop(
                            self.runtime
                                .commit_snapshot(&ticket, &self.route, Arc::new(*state))
                                .unwrap(),
                        );
                    }
                    WorkerAction::Control {
                        effect: ControlEffect::RemoveHost { .. },
                        ..
                    } => {
                        if self.capture_control {
                            return Some(ticket);
                        }
                        if let Some(host) =
                            self.service.take_removing_node_execution(&ticket).unwrap()
                        {
                            let (resources, tasks) = host.into_resources();
                            assert!(tasks.is_empty());
                            assert!(resources.scope.is_none());
                            assert!(!resources.registered);
                            assert!(
                                resources
                                    .metadata_resources
                                    .iter()
                                    .all(|role| role.capacity.is_released())
                            );
                            assert!(
                                self.node_execution_owner
                                    .replace(resources.admission)
                                    .is_none()
                            );
                        }
                    }
                    WorkerAction::Control {
                        effect: ControlEffect::RetireReservation(id),
                        ..
                    } => {
                        if self.capture_control {
                            return Some(ticket);
                        }
                        let address = self
                            .service
                            .node_execution(self.identity)
                            .expect("same original NodeExecution");
                        let mut host = address.lock().unwrap();
                        assert_eq!(host.admission().get(), id.get());
                        host.authorize_parent_retirement(&ticket).unwrap();
                    }
                    WorkerAction::ControlReply(settlement) => {
                        if settlement.request.operation == operation(2)
                            && settlement.result
                                == RequestResult::Outcome(OperationOutcome::Accepted)
                        {
                            let original = self
                                .model_establishment_decision
                                .as_ref()
                                .expect("Accepted follows the original NodeExecution decision")
                                .acknowledgement
                                .as_ref()
                                .expect("Accepted retains the original acknowledgement");
                            let novarocks_worker_decisions::control::ControlReplyBody::NodeExecution(
                                actual,
                            ) = &settlement.body
                            else {
                                panic!(
                                    "Accepted Establish returns its original NodeExecution acknowledgement"
                                );
                            };
                            assert_eq!(actual, original);
                            assert!(Arc::ptr_eq(&actual.receipt, &original.receipt));
                            assert_eq!(*self.route.read(), NodeExecutionState::Active);
                        }
                        let reply = self
                            .replies
                            .remove(&settlement.request.operation)
                            .expect("original bounded reply outbox");
                        self.runtime
                            .commit_reply(&ticket, &reply, Arc::new(settlement.result))
                            .unwrap();
                        assert_eq!(*reply.take_once().unwrap(), settlement.result);
                        self.completed
                            .push((settlement.request.operation, settlement.result));
                    }
                    other => panic!("unexpected bootstrap protocol effect: {other:?}"),
                }
                self.runtime.effect_completed(ticket).unwrap();
            }
        }
        materialize
    }
    pub(super) fn materialize(&mut self) -> EffectTicket<WorkerAction> {
        self.command(
            ControlInput::CreationHeader {
                request: operation(2),
                node_execution: self.identity,
                payload: PayloadId(1),
                semantics: HeaderFacts {
                    requires_task_catalogs: false,
                    catalog: ContentFingerprint::from_bytes([1; 16]),
                    shared_filter: ContentFingerprint::from_bytes([2; 16]),
                    identity: novarocks_execution_types::operation_identity_fingerprint(
                        &novarocks_execution_types::OperationIdentity::Background,
                    ),
                    query_options: ContentFingerprint::from_bytes([3; 16]),
                    credential_domain_id: CredentialDomainId::new(1),
                    credential_epoch: CredentialEpoch::new(1).unwrap(),
                },
                generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            },
            Some(operation(2)),
        )
        .expect("real Control Materialize effect carries the original NodeExecution guard")
    }
    pub(super) fn complete_materialize_handoff(&mut self, ticket: EffectTicket<WorkerAction>) {
        let input = ticket.input;
        self.runtime.effect_completed(ticket).unwrap();
        assert!(self.drain(input).is_none());
        self.runtime.retire_input(control_actor(), input).unwrap();
    }
    pub(super) fn dispose_inventory(
        runtime: &ActorRuntime<WorkerActor>,
        ledger: &RuntimeLedger,
        parent: &ScopeHandle,
        resources: &mut NodeExecutionHostResources,
        actor: ActorId,
    ) {
        assert!(resources.owner_control.close_for_teardown().unwrap());
        assert!(resources.internal.close_for_teardown().unwrap());
        Self::release_drained_effect_claims(runtime);
        if resources.registered {
            runtime.close_actor_admission(actor).unwrap();
            runtime.close_timer_source(actor).unwrap();
            runtime.seal_actor(actor).unwrap();
        }
        if let Some(scope) = resources.scope.take() {
            scope.close_external().unwrap();
            for role in resources.metadata_resources.iter_mut().rev() {
                exit(role);
            }
            ledger.reap_scope_ready(scope.id(), 32).unwrap();
            for role in &mut resources.metadata_resources {
                release(role);
            }
            if resources.registered {
                drop(runtime.remove_actor(actor).unwrap());
                resources.registered = false;
            }
            assert!(scope.snapshot().unwrap().retirement_ready);
            ledger.remove_scope(scope.id()).unwrap();
            ledger.reap_scope_ready(parent.id(), 32).unwrap();
        }
    }
    pub(super) fn release_drained_effect_claims(runtime: &ActorRuntime<WorkerActor>) {
        while let Some(original_host_turn) = runtime.claim_host_actor() {
            let actor = original_host_turn.actor();
            assert!(runtime.pending_batches(actor, None, 1).unwrap().is_empty());
            original_host_turn.release(false).unwrap();
        }
    }
    pub(super) fn close_model_core(&mut self) {
        let Some(address) = self.service.node_execution(self.identity) else {
            return;
        };
        let host = address.lock().unwrap();
        if host.resources.scope.is_none()
            || host.resources.execution_close_epoch.is_some()
            || self.runtime.snapshot(host.actor()).unwrap().failed
            || host
                .resources
                .scope
                .as_ref()
                .is_some_and(|scope| scope.gates().unwrap().failed)
        {
            return;
        }
        drop(host);
        // The external Root waiter may expire independently. Only the
        // actual NodeExecution decision determines whether materialization ended.
        let fact = if self.model_establishment_decision.is_some() {
            novarocks_worker_decisions::node_execution::NodeExecutionInput::OwnerFenced
        } else {
            novarocks_worker_decisions::node_execution::NodeExecutionInput::MaterializationFinished {
                result: Err(
                    novarocks_worker_decisions::creation::AdmissionRefusal::Verdict(
                        OperationOutcome::OwnerFailed,
                    ),
                ),
            }
        };
        let input = requests::tests::model_fact(self, fact, self.now.0);
        requests::tests::complete_model_effects(self, input);
        self.runtime
            .retire_input(node_execution_actor(), input)
            .unwrap();
    }
    pub(super) fn dispose_service_bootstrap(&mut self, actor: ActorId) {
        self.close_model_core();
        let host_address = self.service.node_execution(self.identity).unwrap();
        let mut host = host_address.lock().unwrap();
        if let Ok(proof) = self.runtime.failure_proof_for(host.registration()) {
            self.retirement_identity = Some(
                crate::control_runtime::node_execution_lifecycle::NodeExecutionRetirementIdentity::OwnerFailure {
                    actor: proof.registration().actor(),
                    initial_epoch: proof.initial_epoch(),
                    failed_epoch: proof.failed_epoch(),
                },
            );
        } else if let Some(close_epoch) = host.resources.execution_close_epoch {
            self.retirement_identity = Some(
                crate::control_runtime::node_execution_lifecycle::NodeExecutionRetirementIdentity::Protocol {
                    close_epoch,
                },
            );
        }
        Self::dispose_inventory(
            &self.runtime,
            &self.ledger,
            &self.scope,
            &mut host.resources,
            actor,
        );
    }
    pub(super) fn dispose_bootstrap(
        &mut self,
        mut resources: NodeExecutionHostResources,
        actor: ActorId,
    ) {
        Self::dispose_inventory(
            &self.runtime,
            &self.ledger,
            &self.scope,
            &mut resources,
            actor,
        );
        assert!(
            self.node_execution_owner
                .replace(resources.admission)
                .is_none()
        );
    }
    pub(super) fn one_control_effect(
        &mut self,
        command: ControlInput,
    ) -> EffectTicket<WorkerAction> {
        self.capture_control = true;
        let result = self.command(command, None);
        self.capture_control = false;
        result.expect("actual original Root retirement/removal effect")
    }
    pub(super) fn complete_control_effect(&mut self, ticket: EffectTicket<WorkerAction>) {
        let input = ticket.input;
        self.runtime.effect_completed(ticket).unwrap();
        // Capturing one original removal/retirement effect does not retire
        // the same batch's remaining admission snapshot or continuation.
        assert!(self.drain(input).is_none());
        self.runtime.retire_input(control_actor(), input).unwrap();
    }
    pub(super) fn actual_model_refusal_removal(&mut self) -> EffectTicket<WorkerAction> {
        self.dispose_service_bootstrap(node_execution_actor());
        let retirement = self
            .retirement_identity
            .expect("actual Core close or Actor failure proof");
        assert!(
            self.command(
                ControlInput::ExecutionRetired {
                    node_execution: self.identity,
                    retirement: retirement.local()
                },
                None
            )
            .is_none()
        );
        self.capture_control = true;
        let mut removal = self.command(ControlInput::ProcessDrain, None);
        if removal.is_none() {
            removal = self.command(ControlInput::ProcessIngressClosed, None);
        }
        self.capture_control = false;
        let removal = removal
            .expect("actual process drain removes only the physically retired NodeExecution");
        assert!(
            matches!(&removal.effect, WorkerAction::Control { effect: ControlEffect::RemoveHost { node_execution }, .. } if *node_execution == self.identity)
        );
        removal
    }
    pub(super) fn actual_model_refusal_retirement(
        &mut self,
    ) -> (NodeExecutionHostRecord, EffectTicket<WorkerAction>) {
        self.dispose_service_bootstrap(node_execution_actor());
        let retirement = self
            .retirement_identity
            .expect("actual Core close or Actor failure proof");
        let ticket = self.one_control_effect(ControlInput::ExecutionRetired {
            node_execution: self.identity,
            retirement: retirement.local(),
        });
        let address = self.service.node_execution(self.identity).unwrap();
        let host = {
            let mut original = address.lock().unwrap();
            assert!(original.resources.scope.is_none());
            assert!(!original.resources.registered);
            original.take_for_parent()
        };
        self.service.directory().remove_original(&address);
        assert!(host.resources.scope.is_none());
        assert!(!host.resources.registered);
        assert!(
            matches!(&ticket.effect, WorkerAction::Control { effect: ControlEffect::RetireReservation(id), .. } if id.get() == host.admission().get())
        );
        (host, ticket)
    }
    pub(super) fn finish_retired_node_execution(
        mut self,
        mut host: NodeExecutionHostRecord,
        retirement: EffectTicket<WorkerAction>,
    ) {
        host.authorize_parent_retirement(&retirement).unwrap();
        self.complete_control_effect(retirement);
        let (resources, tasks) = host.into_resources();
        assert!(tasks.is_empty());
        assert!(resources.scope.is_none());
        assert!(!resources.registered);
        assert!(
            self.node_execution_owner
                .replace(resources.admission)
                .is_none()
        );
        self.finish_removed();
    }
    pub(super) fn finish_model_refusal(mut self) {
        if let Some(address) = self.service.node_execution(self.identity) {
            let host = {
                let mut original = address.lock().unwrap();
                assert!(original.resources.scope.is_none());
                assert!(!original.resources.registered);
                original.take_for_parent()
            };
            assert!(host.resources.scope.is_none());
            assert!(!host.resources.registered);
            self.service.directory().remove_original(&address);
            let (resources, tasks) = host.into_resources();
            assert!(tasks.is_empty());
            assert!(
                self.node_execution_owner
                    .replace(resources.admission)
                    .is_none()
            );
        }
        self.finish_removed();
    }
    pub(super) fn finish_removed(mut self) {
        if !self.replies.is_empty() {
            self.now = Tick(101_000_000_000);
            assert!(self.command(ControlInput::Tick, None).is_none());
        }
        assert!(self.replies.is_empty());

        assert_eq!(
            usize::from(self.service.node_execution(self.identity).is_some()),
            0
        );
        let mut admission = self.node_execution_owner.take().unwrap();
        assert!(admission.capacity.resources().unwrap().quota.is_empty());
        assert!(!admission.work.retirement_observer().is_retired());
        exit(&mut admission);
        self.ledger.reap_scope_ready(self.scope.id(), 32).unwrap();
        release(&mut admission);
        self.input.close_after_exit().unwrap();
        self.runtime.close_actor_admission(control_actor()).unwrap();
        Self::release_drained_effect_claims(&self.runtime);
        self.runtime.seal_actor(control_actor()).unwrap();
        self.scope.close_external().unwrap();
        for role in &mut self.metadata_resources {
            exit(role);
        }
        self.ledger.reap_scope_ready(self.scope.id(), 32).unwrap();
        for role in &mut self.metadata_resources {
            release(role);
        }
        drop(self.runtime.remove_actor(control_actor()).unwrap());
        self.ledger.remove_scope(self.scope.id()).unwrap();
        assert!(self.runtime.is_empty());
        assert!(self.ledger.is_empty());
        assert!(self.replies.is_empty());
    }
}

#[test]
pub(super) fn actual_control_materialize_guard_pays_original_bootstrap_and_io_bank_once() {
    let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let ticket = fixture.materialize();
    let original = match &ticket.effect {
        WorkerAction::Control {
            effect: ControlEffect::Materialize { reservation, .. },
            ..
        } => *reservation,
        _ => unreachable!(),
    };
    let root_work_before_adoption = fixture.scope.snapshot().unwrap().work;
    let binding = fixture.binding(node_execution_actor(), &ticket);
    assert_eq!(binding.core.state(), NodeExecutionState::Establishing);
    let actual_deadline = binding.core.next_deadline();
    let expected_deadline = match &ticket.effect {
        WorkerAction::Control {
            effect:
                ControlEffect::Materialize {
                    header: establishment,
                    ..
                },
            ..
        } => establishment
            .elected_at
            .saturating_add(Duration::from_secs(30)),
        _ => unreachable!(),
    };
    fixture
        .service
        .adopt_node_execution(&ticket, binding)
        .unwrap();
    let host_address = fixture.service.node_execution(fixture.identity).unwrap();
    let host = host_address.lock().unwrap();
    assert_eq!(
        host.admission(),
        crate::control_runtime::request_endpoint::runtime_reservation(original)
    );
    assert!(
        fixture
            .scope
            .work_lifecycle(host.resources.admission.work.id())
            .unwrap()
            .is_some(),
        "the same original bootstrap author remains owned while its child Scope exists"
    );
    assert_eq!(host.identity(), fixture.identity);
    assert_eq!(host.actor(), node_execution_actor());
    assert_ne!(host.scope().id(), fixture.scope.id());
    assert_eq!(host.scope().snapshot().unwrap().work, 3);
    assert_eq!(
        fixture.scope.snapshot().unwrap().work,
        root_work_before_adoption + 1,
        "the child Scope adds exactly one real parent-link Work beside the original Materialize payment"
    );
    assert!(
        fixture.scope.snapshot().unwrap().work >= 4,
        "the original bootstrap parent remains physically owned"
    );
    assert_eq!(*fixture.route.read(), NodeExecutionState::Absent);
    assert!(matches!(
        fixture.runtime.take_step_reservation(
            &ticket,
            crate::control_runtime::request_endpoint::runtime_reservation(original)
        ),
        Err(ActorTurnError::UnknownReservation)
    ));
    drop(host);
    fixture.complete_materialize_handoff(ticket);
    fixture.dispose_service_bootstrap(node_execution_actor());
    fixture.finish_model_refusal();
    assert_eq!(
        actual_deadline,
        Some(expected_deadline),
        "client timeout begins when the actual creator is elected"
    );
}

#[test]
pub(super) fn foreign_root_retirement_cannot_release_a_matching_numeric_node_execution_permit() {
    let mut first = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let mut second = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    for fixture in [&mut first, &mut second] {
        let materialize = fixture.materialize();
        let binding = fixture.binding(node_execution_actor(), &materialize);
        fixture
            .service
            .adopt_node_execution(&materialize, binding)
            .unwrap();
        fixture.complete_materialize_handoff(materialize);
    }
    let (first_host, first_retirement) = first.actual_model_refusal_retirement();
    let second_host_address = second.service.node_execution(second.identity).unwrap();
    let mut second_host = second_host_address.lock().unwrap();
    assert_eq!(first_host.admission(), second_host.admission());
    assert_eq!(first_retirement.actor, second_host.control);
    let original = second_host
        .resources
        .admission
        .capacity
        .resources()
        .unwrap();
    let scope_work = second.scope.snapshot().unwrap().work;
    let result = second_host.authorize_parent_retirement(&first_retirement);
    let after = second_host
        .resources
        .admission
        .capacity
        .resources()
        .unwrap();
    let quota = usize::from(second.service.node_execution(second.identity).is_some());
    let after_work = second.scope.snapshot().unwrap().work;
    // The original source ticket still retires its own actual holder. A
    // broken target rule has already released B's unit; B's own genuine
    // retirement is idempotent and still permits honest cleanup below.
    first.finish_retired_node_execution(first_host, first_retirement);
    drop(second_host);
    let (second_host, second_retirement) = second.actual_model_refusal_retirement();
    second.finish_retired_node_execution(second_host, second_retirement);
    assert!(matches!(
        result,
        Err(NodeExecutionHostError::ActorTurn(
            ActorTurnError::EffectTicketOriginMismatch
        ))
    ));
    assert_eq!(after, original);
    assert_eq!(quota, 1);
    assert_eq!(after_work, scope_work);
}

#[test]
pub(super) fn foreign_root_remove_host_cannot_move_the_original_service_inventory() {
    use crate::control_runtime::service::ServiceHostError;
    let mut first = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    // Equal complete protocol coordinates in independent actual runtimes
    // still do not confer ownership of the other Service's original map.
    let mut second = Harness::new_with_node_execution_identity(
        NODE_EXECUTION_BOOTSTRAP_STORAGE,
        0,
        0,
        Some(first.identity),
    );
    for fixture in [&mut first, &mut second] {
        let materialize = fixture.materialize();
        let binding = fixture.binding(node_execution_actor(), &materialize);
        fixture
            .service
            .adopt_node_execution(&materialize, binding)
            .unwrap();
        fixture.complete_materialize_handoff(materialize);
    }
    let removal = first.actual_model_refusal_removal();
    let original = {
        let host_address = second.service.node_execution(second.identity).unwrap();
        let host = host_address.lock().unwrap();
        (host.admission(), host.scope().id(), host.tasks.len())
    };
    let fee = usize::from(second.service.node_execution(second.identity).is_some());
    let outcome = second.service.take_removing_node_execution(&removal);
    let retained = second
        .service
        .node_execution(second.identity)
        .map(|address| {
            let host = address.lock().unwrap();
            (host.admission(), host.scope().id(), host.tasks.len())
        });
    let fee_after = usize::from(second.service.node_execution(second.identity).is_some());
    let (error, moved) = match outcome {
        Err(error) => (Some(error), None),
        Ok(owner) => (None, owner),
    };
    // The genuine source effect still moves its own original owner.
    let first_host = first
        .service
        .take_removing_node_execution(&removal)
        .unwrap()
        .unwrap();
    first.complete_control_effect(removal);
    assert!(
        first
            .command(
                ControlInput::HostRemoved {
                    node_execution: first.identity
                },
                None
            )
            .is_none()
    );
    let (resources, tasks) = first_host.into_resources();
    assert!(tasks.is_empty() && resources.scope.is_none() && !resources.registered);
    assert!(
        first
            .node_execution_owner
            .replace(resources.admission)
            .is_none()
    );
    first.finish_removed();
    if let Some(mut wrong_owner) = moved {
        // A broken gate has moved the ACTUAL B owner; keep it and perform
        // its real physical cleanup, never reconstruct or reinsert it.
        Harness::dispose_inventory(
            &second.runtime,
            &second.ledger,
            &second.scope,
            &mut wrong_owner.resources,
            node_execution_actor(),
        );
        let (resources, tasks) = wrong_owner.into_resources();
        assert!(tasks.is_empty());
        assert!(
            second
                .node_execution_owner
                .replace(resources.admission)
                .is_none()
        );
    } else {
        second.dispose_service_bootstrap(node_execution_actor());
    }
    // B's own real RemoveHost is still observed; if the wrong rule already
    // moved it, the same actual payer above remains its cleanup owner.
    second.finish_model_refusal();
    assert!(matches!(
        error,
        Some(ServiceHostError::ActorTurn(
            ActorTurnError::EffectTicketOriginMismatch
        ))
    ));
    assert_eq!(retained, Some(original));
    assert_eq!(fee_after, fee);
}

#[test]
pub(super) fn admitted_node_execution_bootstrap_attaches_after_ledger_close_without_reopening_business()
 {
    let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let ticket = fixture.materialize();
    fixture.ledger.close_admission();
    let binding = fixture.binding(node_execution_actor(), &ticket);
    assert_eq!(binding.core.state(), NodeExecutionState::Establishing);
    fixture
        .service
        .adopt_node_execution(&ticket, binding)
        .unwrap();
    let host_address = fixture.service.node_execution(fixture.identity).unwrap();
    let host = host_address.lock().unwrap();
    let scope = host.scope();
    assert!(!scope.gates().unwrap().external_open);
    assert!(matches!(
        scope.reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Business,
            WorkAdmission::External
        ),
        Err(RuntimeError::Scope(
            novarocks_control_runtime_core::scope::ScopeError::Closed
        ))
    ));
    let lifetime = host.resources.metadata_resources[LIFETIME].capacity.id();
    // External admission is closed, but a real pre-existing owner may
    // derive during drain. Storage is prepaid per holder, not a metadata
    // NodeExecution count/byte cap. This is no Task or Accepted permission.
    let before_child = scope.snapshot().unwrap();
    let (mut child, mut capacity) = scope
        .reserve_child_next(
            generation(),
            lifetime,
            fixture.policy.loading.resources().unwrap(),
            WorkKind::Business,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    assert_eq!(scope.snapshot().unwrap().work, before_child.work + 1);
    assert!(!scope.gates().unwrap().external_open);
    child.body_exited().unwrap();
    child.captures_exited().unwrap();
    fixture.ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(child.actual_exit_ready().unwrap());
    assert!(capacity.resources().unwrap().quota.is_empty());
    capacity.finish().unwrap();
    assert_eq!(scope.snapshot().unwrap(), before_child);
    scope.request_stop().unwrap();
    assert!(matches!(
        scope.reserve_child_next(
            generation(),
            lifetime,
            fixture.policy.loading.resources().unwrap(),
            WorkKind::Business
        ),
        Err(RuntimeError::Capacity(
            novarocks_control_runtime_core::capacity::CapacityError::Scope(
                novarocks_control_runtime_core::scope::ScopeError::Stopped
            )
        ))
    ));
    assert_eq!(scope.snapshot().unwrap().work, 3);
    assert!(
        fixture.scope.snapshot().unwrap().work >= 4,
        "the original bootstrap parent remains physically owned"
    );
    drop(host);
    fixture.complete_materialize_handoff(ticket);
    fixture.dispose_service_bootstrap(node_execution_actor());
    fixture.finish_model_refusal();
}

#[test]
pub(super) fn storage_policy_refusal_keeps_original_materialize_guard_for_corrected_binding() {
    for loading in [false, true] {
        let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
        let ticket = fixture.materialize();
        let guards = fixture
            .runtime
            .step_reservations(
                ticket.actor,
                ticket.input,
                None,
                crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
            )
            .unwrap();
        assert_eq!(guards.len(), 1);
        assert_eq!(guards[0].1, ticket.descriptor.work.work);
        let work_before = fixture.scope.snapshot().unwrap().work;
        let mut binding = fixture.binding(node_execution_actor(), &ticket);
        if loading {
            binding.storage.loading = ReservationResources::default();
        } else {
            binding.storage.accepted = ReservationResources::default();
        }
        let refusal = NodeExecutionHostRecord::adopt(
            &fixture.runtime,
            &fixture.ledger,
            &ticket,
            binding,
            fixture.metadata_resources[0]
                .work
                .child_authority()
                .unwrap(),
        )
        .err()
        .expect("deviating from the actual policy must refuse before ownership transfer");
        assert!(matches!(
            refusal.error,
            NodeExecutionHostError::InvalidStoragePolicy
        ));
        assert!(refusal.resources.is_none());
        assert_eq!(
            fixture
                .runtime
                .step_reservations(
                    ticket.actor,
                    ticket.input,
                    None,
                    crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                )
                .unwrap(),
            guards
        );
        assert_eq!(fixture.scope.snapshot().unwrap().work, work_before);
        assert!(
            fixture.service.node_execution(fixture.identity).is_none(),
            "a rejected direct adoption cannot publish a Service host"
        );

        // Reuse this exact original ticket/guard, with no second Core
        // decision, NodeExecution reservation or invented Materialized fact.
        let binding = fixture.binding(node_execution_actor(), &ticket);
        fixture
            .service
            .adopt_node_execution(&ticket, binding)
            .unwrap();
        assert_eq!(
            fixture
                .service
                .node_execution(fixture.identity)
                .unwrap()
                .lock()
                .unwrap()
                .admission(),
            guards[0].0
        );
        assert!(
            fixture
                .runtime
                .step_reservations(
                    ticket.actor,
                    ticket.input,
                    None,
                    crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                )
                .unwrap()
                .is_empty()
        );
        assert!(
            fixture.scope.snapshot().unwrap().work >= 4,
            "the original bootstrap parent remains physically owned"
        );
        fixture.complete_materialize_handoff(ticket);
        fixture.dispose_service_bootstrap(node_execution_actor());
        fixture.finish_model_refusal();
    }
}

#[test]
pub(super) fn different_initial_establish_facts_cannot_take_the_original_node_execution_bootstrap_guard()
 {
    for field in 0..9 {
        let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
        let ticket = fixture.materialize();
        let mut initial = match &ticket.effect {
            WorkerAction::Control {
                effect:
                    ControlEffect::Materialize {
                        header: establishment,
                        ..
                    },
                ..
            } => *establishment,
            _ => unreachable!(),
        };
        match field {
            0 => initial.operation = operation(8),
            1 => initial.semantics.identity = ContentFingerprint::from_bytes([8; 16]),
            2 => initial.payload = PayloadId(8),
            3 => initial.semantics.catalog = ContentFingerprint::from_bytes([8; 16]),
            4 => initial.semantics.shared_filter = ContentFingerprint::from_bytes([8; 16]),
            5 => initial.semantics.query_options = ContentFingerprint::from_bytes([8; 16]),
            6 => initial.semantics.credential_domain_id = CredentialDomainId::new(8),
            7 => initial.semantics.credential_epoch = CredentialEpoch::new(8).unwrap(),
            _ => initial.elected_at = MonotonicInstant::from_origin(Duration::from_secs(8)),
        }
        let before = fixture
            .runtime
            .step_reservations(
                ticket.actor,
                ticket.input,
                None,
                crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
            )
            .unwrap();
        let work_before = fixture.scope.snapshot().unwrap().work;
        let binding = fixture.binding_with_establishment(node_execution_actor(), initial);
        // Exact NodeExecution and runtime generation are insufficient: the
        // actual creator's original operation, ticket and facts must agree.
        assert_eq!(binding.core.identity(), fixture.identity);
        assert_eq!(
            binding.core.generation(),
            crate::control_runtime::request_endpoint::local_key(generation().get())
        );
        let refusal = NodeExecutionHostRecord::adopt(
            &fixture.runtime,
            &fixture.ledger,
            &ticket,
            binding,
            fixture.metadata_resources[0]
                .work
                .child_authority()
                .unwrap(),
        )
        .err()
        .expect("a different original creation must not take the guard");
        let refused = matches!(refusal.error, NodeExecutionHostError::WrongEstablishment)
            && refusal.resources.is_none();
        let original_guard = fixture
            .runtime
            .step_reservations(
                ticket.actor,
                ticket.input,
                None,
                crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
            )
            .unwrap()
            == before;
        let no_work = fixture.scope.snapshot().unwrap().work == work_before;
        let binding = fixture.binding(node_execution_actor(), &ticket);
        fixture
            .service
            .adopt_node_execution(&ticket, binding)
            .unwrap();
        fixture.complete_materialize_handoff(ticket);
        fixture.dispose_service_bootstrap(node_execution_actor());
        fixture.finish_model_refusal();
        assert!(refused, "initial fact {field}");
        assert!(original_guard);
        assert!(no_work);
    }
}

#[test]
pub(super) fn insufficient_fifth_work_returns_original_bound_node_execution_payer_without_a_child()
{
    let mut storage = NODE_EXECUTION_BOOTSTRAP_STORAGE;
    storage.work -= 1;
    let mut fixture = Harness::new(storage);
    let ticket = fixture.materialize();
    let refusal = NodeExecutionHostRecord::adopt(
        &fixture.runtime,
        &fixture.ledger,
        &ticket,
        fixture.binding(node_execution_actor(), &ticket),
        fixture.metadata_resources[0]
            .work
            .child_authority()
            .unwrap(),
    )
    .err()
    .unwrap();
    assert!(matches!(
        refusal.error,
        NodeExecutionHostError::BootstrapUnfunded
    ));
    let resources = *refusal
        .resources
        .expect("same bound original payer survives refusal");
    assert!(resources.scope.is_none());
    assert!(resources.metadata_resources.is_empty());
    assert!(!resources.registered);
    assert!(
        fixture.scope.snapshot().unwrap().work >= 4,
        "the original bootstrap parent remains physically owned"
    );
    fixture.complete_materialize_handoff(ticket);
    fixture.dispose_bootstrap(resources, node_execution_actor());
    fixture.finish_model_refusal();
}

#[test]
pub(super) fn actor_registration_refusal_preserves_all_three_child_roles_and_original_funding() {
    let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let ticket = fixture.materialize();
    let refusal = NodeExecutionHostRecord::adopt(
        &fixture.runtime,
        &fixture.ledger,
        &ticket,
        fixture.binding(control_actor(), &ticket),
        fixture.metadata_resources[0]
            .work
            .child_authority()
            .unwrap(),
    )
    .err()
    .unwrap();
    assert!(matches!(
        refusal.error,
        NodeExecutionHostError::ActorTurn(_)
    ));
    let resources = *refusal
        .resources
        .expect("bound partial NodeExecution inventory returned intact");
    assert!(resources.scope.is_some());
    assert_eq!(resources.metadata_resources.len(), 3);
    assert!(!resources.registered);
    assert_eq!(
        resources.scope.as_ref().unwrap().snapshot().unwrap().work,
        3
    );
    assert!(
        fixture.scope.snapshot().unwrap().work >= 4,
        "the original bootstrap parent remains physically owned"
    );
    fixture.complete_materialize_handoff(ticket);
    fixture.dispose_bootstrap(resources, node_execution_actor());
    fixture.finish_model_refusal();
}
