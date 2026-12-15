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

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_control_runtime_core::identity::{
    Generation, InputId, ReservationId, ScopeId, ScopedWorkRef, WorkId,
};
use novarocks_execution_types::{
    AcquireParticipationAdmissionTicket, AdmissionTicketId, AttemptId, LeaseValidFor,
    OperationOutcome, ParticipationRef, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    TaskOperationId, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use novarocks_worker_decisions::{
    admission::AdmissionTicketConfig,
    creation::{
        AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag,
    },
    lease::{LeaseBounds, MonotonicInstant},
    participation::{
        ParticipationCommand, ParticipationConfig, ParticipationCore, ParticipationEffect,
        ParticipationEstablishment, ParticipationEstablishmentDecision, ParticipationInput,
        ParticipationMaterialized, ParticipationRequestSettlement, ParticipationStep,
    },
};
use std::time::Duration;

pub(crate) fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}
// One explicit model process owns these requests. The fixture's non-reused
// input issuance ordinal also names its original R Work; this is plain protocol
// metadata and cannot create runtime Work, capacity or an InputAuthor proof.
pub(crate) fn model_request_author(token: InputId) -> ScopedWorkRef {
    ScopedWorkRef {
        scope: ScopeId::new(1).expect("the model process Scope"),
        work: WorkId::new(token.get()).expect("the original model request ordinal"),
    }
}

pub(crate) fn at(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(n))
}
pub(crate) fn operation(n: u8) -> TaskOperationId {
    TaskOperationId::try_from_bytes(bytes(n)).unwrap()
}
pub(crate) fn participation() -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(7101, 7102), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
pub(crate) fn task(n: u32) -> TaskIdentity {
    let c = participation();
    TaskIdentity::new(
        c.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        c.worker_process_id(),
    )
}
pub(crate) fn core(max_preparing: usize) -> ParticipationCore {
    core_with_initial_lease(max_preparing, at(0))
}
pub(crate) fn core_with_initial_lease(
    max_preparing: usize,
    elected_at: MonotonicInstant,
) -> ParticipationCore {
    core_with_establishment(
        ParticipationEstablishment {
            operation: operation(2),
            ticket: AdmissionTicketId::try_from_bytes([4; 16]).unwrap(),
            payload: PayloadId(1),
            semantics: semantics(),
            elected_at,
        },
        max_preparing,
    )
}
pub(crate) fn core_with_establishment(
    establishment: ParticipationEstablishment,

    max_preparing: usize,
) -> ParticipationCore {
    core_from_original_establishment(
        participation(),
        Generation::new(1).unwrap(),
        establishment,
        max_preparing,
    )
}
pub(crate) fn core_from_original_establishment(
    identity: ParticipationRef,
    generation: Generation,
    establishment: ParticipationEstablishment,

    max_preparing: usize,
) -> ParticipationCore {
    ParticipationCore::new(
        identity,
        generation,
        establishment,
        ParticipationConfig {
            max_preparing,
            max_task_bytes: 100,
            step_budget: ParticipationCore::MAX_STEP_WORK,
            lease_bounds: LeaseBounds::DEFAULT,
            metric_publish_interval: Duration::from_millis(100),
            request_horizon: novarocks_worker_decisions::lease::RequestHorizon::DEFAULT,
        },
    )
    .unwrap()
}
#[derive(Default)]
pub(crate) struct Port {
    pub(crate) calls: Vec<AdmissionNeed>,
    pub(crate) next: u64,
    pub(crate) reject: Option<OperationOutcome>,
    pub(crate) typed_reject: Option<AdmissionRefusal>,
    pub(crate) next_participation_input: u64,
    pub(crate) participation_tokens: std::collections::BTreeMap<TaskOperationId, InputId>,
}
impl AdmissionPort for Port {
    fn try_reserve(&mut self, need: AdmissionNeed) -> Result<ReservationId, AdmissionRefusal> {
        self.calls.push(need);
        if let Some(refusal) = &self.typed_reject {
            return Err(refusal.clone());
        }
        if let Some(reject) = self.reject {
            return Err(reject.into());
        }
        self.next += 1;
        Ok(ReservationId::new(self.next).unwrap())
    }
}

#[derive(Debug)]
pub(crate) enum FixtureInput {
    Fact(Box<ParticipationInput>),
    Rpc(TaskOperationId, Box<ParticipationCommand>),
}
impl From<ParticipationInput> for FixtureInput {
    fn from(input: ParticipationInput) -> Self {
        Self::Fact(Box::new(input))
    }
}
pub(crate) fn rpc(operation: TaskOperationId, command: ParticipationCommand) -> FixtureInput {
    FixtureInput::Rpc(operation, Box::new(command))
}
impl Port {
    pub(crate) fn request_token(&self, operation: TaskOperationId) -> InputId {
        *self
            .participation_tokens
            .get(&operation)
            .expect("the fixture issued this actual request")
    }
}
pub(crate) trait FixtureParticipation {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<ParticipationStep, novarocks_worker_decisions::participation::CoreError>;
}
impl FixtureParticipation for ParticipationCore {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<ParticipationStep, novarocks_worker_decisions::participation::CoreError> {
        match input.into() {
            FixtureInput::Fact(input) => self.handle(now, *input, port),
            FixtureInput::Rpc(operation, command) => {
                // The external fixture issues every token, even for the same wire operation.
                port.next_participation_input += 1;
                let token = InputId::new(1_000_000 + port.next_participation_input).unwrap();
                port.participation_tokens.insert(operation, token);
                self.handle_request(
                    now,
                    RequestReplyTag {
                        author: model_request_author(token),
                        token,
                        operation,
                        deadline: at(10_000),
                    },
                    *command,
                    port,
                )
            }
        }
    }
}

pub(crate) fn cost() -> CreationCost {
    CreationCost {
        input_retained_bytes: 3,
        ingress_retained_bytes: 4,
        structural_bytes: 7,
    }
}
pub(crate) fn activate(core: &mut ParticipationCore, port: &mut Port) {
    core.handle(
        at(0),
        ParticipationInput::MaterializationFinished {
            result: Ok(ParticipationMaterialized {
                initial_credential_resource: 101,
            }),
        },
        port,
    )
    .unwrap();
}
pub(crate) fn create(core: &mut ParticipationCore, port: &mut Port, n: u8) {
    core.apply_fixture(
        at(0),
        rpc(
            operation(n),
            ParticipationCommand::Create {
                task: task(n.into()),
                payload: PayloadId(n.into()),
            },
        ),
        port,
    )
    .unwrap();
}
pub(crate) struct LoadedSteps {
    pub(crate) steps: Vec<ParticipationStep>,
}
impl LoadedSteps {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &ParticipationEffect> {
        self.steps.iter().flat_map(|step| &step.effects)
    }
    pub(crate) fn requests(&self) -> impl Iterator<Item = &ParticipationRequestSettlement> {
        self.steps.iter().flat_map(|step| &step.requests)
    }
}

pub(crate) fn loaded(core: &mut ParticipationCore, port: &mut Port, n: u8) -> LoadedSteps {
    let mut all = Vec::new();
    let mut input = ParticipationInput::Loaded {
        task: task(n.into()),
        result: Ok(cost()),
    };
    loop {
        let step = core.handle(at(0), input, port).unwrap();
        assert!(step.charged_work() <= ParticipationCore::MAX_BODY_WORK);
        let more = step
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::ContinueReplies { .. }));
        all.push(step);
        if !more {
            return LoadedSteps { steps: all };
        }
        input = ParticipationInput::ContinueReplies {
            task: task(n.into()),
        };
    }
}

pub(crate) fn semantics() -> novarocks_worker_decisions::control::EstablishSemanticFacts {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    novarocks_worker_decisions::control::EstablishSemanticFacts {
        requires_task_catalogs: false,
        catalog: ContentFingerprint::from_bytes([1; 16]),
        shared_filter: ContentFingerprint::from_bytes([2; 16]),
        query_options: ContentFingerprint::from_bytes([3; 16]),
        credential_domain_id: CredentialDomainId::new(1),
        credential_epoch: CredentialEpoch::new(1).unwrap(),
        initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(30)).unwrap(),
    }
}

pub(crate) fn status(version: u64) -> TaskStatus {
    TaskStatus::try_new(
        task(1),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Planned,
        None,
        TaskOutputFacts::new(false),
    )
    .unwrap()
}

pub(crate) fn control() -> novarocks_worker_decisions::control::ControlCore {
    use novarocks_worker_decisions::control::{ControlConfig, ControlCore};
    ControlCore::new(
        participation().worker_process_id(),
        ControlConfig {
            step_budget: ControlCore::MAX_STEP_WORK,
        },
        AdmissionTicketConfig::DEFAULT,
        [1; 8],
        at(0),
    )
    .unwrap()
}
pub(crate) fn grant(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
) -> AdmissionTicketId {
    use novarocks_worker_decisions::control::ControlInput;
    let ticket = AdmissionTicketId::try_from_bytes([4; 16]).unwrap();
    let request = AcquireParticipationAdmissionTicket::new(
        operation(1),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    control
        .handle(at(0), ControlInput::Acquire { request, ticket }, port)
        .unwrap();
    ticket
}

pub(crate) fn active_establish_input(
    ticket: AdmissionTicketId,
    payload: u64,
) -> novarocks_worker_decisions::control::ControlInput {
    novarocks_worker_decisions::control::ControlInput::Establish {
        request: operation(2),
        participation: participation(),
        ticket,
        payload: PayloadId(payload),
        semantics: semantics(),
        generation: Generation::new(1).unwrap(),
    }
}

pub(crate) fn routed_establish_request(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (
    ParticipationRef,
    novarocks_worker_decisions::participation::EstablishReplayRequest,
) {
    let routes: Vec<_> = step
        .effects
        .iter()
        .filter_map(|effect| match effect {
            novarocks_worker_decisions::control::ControlEffect::RouteEstablish {
                participation,
                request,
            } => Some((*participation, *request)),
            _ => None,
        })
        .collect();
    assert_eq!(
        routes.len(),
        1,
        "one actual neutral route for this original R"
    );
    assert!(step.charged_work() <= novarocks_worker_decisions::control::ControlCore::MAX_STEP_WORK);
    assert!(step.requests.is_empty());
    routes[0]
}
pub(crate) fn finish_routed_establish(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
    route: &novarocks_worker_decisions::control::ControlStep,
    now: u64,
    decided_at: u64,
    result: Result<OperationOutcome, novarocks_worker_decisions::participation::DomainRefusal>,
) -> novarocks_worker_decisions::control::ControlStep {
    let (participation, request) = routed_establish_request(route);
    let step = control
        .handle(
            at(now),
            novarocks_worker_decisions::control::ControlInput::RoutedEstablishFinished {
                participation,
                request: request.request,
                result,
                acknowledgement: None,
                decided_at: at(decided_at),
            },
            port,
        )
        .unwrap();
    assert!(step.charged_work() <= control.max_step_work());
    step
}

pub(crate) fn active_decision_from_original_materialization(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (ParticipationRef, ParticipationEstablishmentDecision) {
    use novarocks_worker_decisions::control::ControlEffect;
    let mut original = step.effects.iter().filter_map(|effect| match effect {
        ControlEffect::Materialize {
            participation,
            generation,
            establishment,
            ..
        } => Some((*participation, *generation, *establishment)),
        _ => None,
    });
    let (identity, generation, establishment) =
        original.next().expect("the original Materialize handoff");
    assert!(
        original.next().is_none(),
        "one Participation per original handoff"
    );
    let mut core = core_from_original_establishment(identity, generation, establishment, 1);
    let completed = core
        .handle(
            at(0),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut Port::default(),
        )
        .unwrap();
    let mut decisions = completed.effects.iter().filter_map(|effect| match effect {
        ParticipationEffect::EstablishmentDecided {
            participation,
            decision,
            ..
        } => {
            assert_eq!(*participation, identity);
            Some(decision.clone())
        }
        _ => None,
    });
    let decision = decisions
        .next()
        .expect("the same original Participation decided materialization");
    assert!(decisions.next().is_none());
    (identity, decision)
}
