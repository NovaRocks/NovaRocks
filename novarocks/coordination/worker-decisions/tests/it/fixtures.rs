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
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, OperationOutcome, QueryExecutionId, QueryId, StageId, TaskId,
    TaskIdentity, TaskOperationId, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use novarocks_worker_decisions::{
    creation::{
        AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag,
    },
    node_execution::{
        HeaderClaim, HeaderDecision, NodeExecutionCommand, NodeExecutionConfig, NodeExecutionCore,
        NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized,
        NodeExecutionRequestSettlement, NodeExecutionStep,
    },
    retention::MonotonicInstant,
};
use std::num::NonZeroU64;
use std::time::Duration;

pub(crate) fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}

pub(crate) fn at(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(n))
}
pub(crate) fn operation(n: u8) -> TaskOperationId {
    TaskOperationId::try_from_bytes(bytes(n)).unwrap()
}
pub(crate) fn node_execution() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(7101, 7102), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
pub(crate) fn task(n: u32) -> TaskIdentity {
    let c = node_execution();
    TaskIdentity::new(
        c.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        c.worker_process_id(),
    )
}
pub(crate) fn core() -> NodeExecutionCore {
    core_at(at(0))
}
pub(crate) fn core_at(elected_at: MonotonicInstant) -> NodeExecutionCore {
    core_with_header(HeaderClaim {
        operation: operation(2),
        payload: PayloadId(1),
        semantics: semantics(),
        elected_at,
    })
}
pub(crate) fn core_with_header(header: HeaderClaim) -> NodeExecutionCore {
    core_from_original_header(node_execution(), NonZeroU64::new(1).unwrap(), header)
}
pub(crate) fn core_from_original_header(
    identity: NodeExecutionRef,
    generation: NonZeroU64,
    header: HeaderClaim,
) -> NodeExecutionCore {
    NodeExecutionCore::new(
        identity,
        generation,
        header,
        NodeExecutionConfig {
            client_timeout: Duration::from_secs(30),
            metric_publish_interval: Duration::from_millis(100),
            info_max_age: Duration::from_secs(120),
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
    pub(crate) next_node_execution_input: u64,
    pub(crate) node_execution_tokens: std::collections::BTreeMap<TaskOperationId, NonZeroU64>,
}
impl AdmissionPort for Port {
    fn try_reserve(&mut self, need: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
        self.calls.push(need);
        if let Some(refusal) = &self.typed_reject {
            return Err(refusal.clone());
        }
        if let Some(reject) = self.reject {
            return Err(reject.into());
        }
        self.next += 1;
        Ok(NonZeroU64::new(self.next).unwrap())
    }
}

#[derive(Debug)]
pub(crate) enum FixtureInput {
    Fact(Box<NodeExecutionInput>),
    Rpc(TaskOperationId, Box<NodeExecutionCommand>),
}
impl From<NodeExecutionInput> for FixtureInput {
    fn from(input: NodeExecutionInput) -> Self {
        Self::Fact(Box::new(input))
    }
}
pub(crate) fn rpc(operation: TaskOperationId, command: NodeExecutionCommand) -> FixtureInput {
    FixtureInput::Rpc(operation, Box::new(command))
}
impl Port {
    pub(crate) fn request_token(&self, operation: TaskOperationId) -> NonZeroU64 {
        *self
            .node_execution_tokens
            .get(&operation)
            .expect("the fixture issued this actual request")
    }
}
pub(crate) trait FixtureNodeExecution {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<NodeExecutionStep, novarocks_worker_decisions::node_execution::CoreError>;
}
impl FixtureNodeExecution for NodeExecutionCore {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<NodeExecutionStep, novarocks_worker_decisions::node_execution::CoreError> {
        match input.into() {
            FixtureInput::Fact(input) => self.handle(now, *input, port),
            FixtureInput::Rpc(operation, command) => {
                // The external fixture issues every token, even for the same wire operation.
                port.next_node_execution_input += 1;
                let token = NonZeroU64::new(1_000_000 + port.next_node_execution_input).unwrap();
                port.node_execution_tokens.insert(operation, token);
                self.handle_request(
                    now,
                    RequestReplyTag {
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
pub(crate) fn activate(core: &mut NodeExecutionCore, port: &mut Port) {
    core.handle(
        at(0),
        NodeExecutionInput::MaterializationFinished {
            result: Ok(NodeExecutionMaterialized {
                initial_credential_resource: 101,
            }),
        },
        port,
    )
    .unwrap();
}
pub(crate) fn create(core: &mut NodeExecutionCore, port: &mut Port, n: u8) {
    core.apply_fixture(
        at(0),
        rpc(
            operation(n),
            NodeExecutionCommand::Create {
                task: task(n.into()),
                payload: PayloadId(n.into()),
            },
        ),
        port,
    )
    .unwrap();
}
pub(crate) struct LoadedSteps {
    pub(crate) steps: Vec<NodeExecutionStep>,
}
impl LoadedSteps {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &NodeExecutionEffect> {
        self.steps.iter().flat_map(|step| &step.effects)
    }
    pub(crate) fn requests(&self) -> impl Iterator<Item = &NodeExecutionRequestSettlement> {
        self.steps.iter().flat_map(|step| &step.requests)
    }
}

pub(crate) fn loaded(core: &mut NodeExecutionCore, port: &mut Port, n: u8) -> LoadedSteps {
    let step = core
        .handle(
            at(0),
            NodeExecutionInput::Loaded {
                task: task(n.into()),
                result: Ok(cost()),
            },
            port,
        )
        .unwrap();
    LoadedSteps { steps: vec![step] }
}

pub(crate) fn semantics() -> novarocks_worker_decisions::control::HeaderFacts {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    novarocks_worker_decisions::control::HeaderFacts {
        requires_task_catalogs: false,
        catalog: ContentFingerprint::from_bytes([1; 16]),
        shared_filter: ContentFingerprint::from_bytes([2; 16]),
        identity: novarocks_execution_types::operation_identity_fingerprint(
            &novarocks_execution_types::OperationIdentity::Background,
        ),
        query_options: ContentFingerprint::from_bytes([3; 16]),
        credential_domain_id: CredentialDomainId::new(1),
        credential_epoch: CredentialEpoch::new(1).unwrap(),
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
        node_execution().worker_process_id(),
        ControlConfig {
            info_max_age: Duration::from_secs(120),
        },
        at(0),
    )
    .unwrap()
}
pub(crate) fn active_header_input(
    payload: u64,
) -> novarocks_worker_decisions::control::ControlInput {
    novarocks_worker_decisions::control::ControlInput::CreationHeader {
        request: operation(2),
        node_execution: node_execution(),

        payload: PayloadId(payload),
        semantics: semantics(),
        generation: NonZeroU64::new(1).unwrap(),
    }
}

pub(crate) fn routed_header_request(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (
    NodeExecutionRef,
    novarocks_worker_decisions::node_execution::HeaderReplayRequest,
) {
    let routes: Vec<_> = step
        .effects
        .iter()
        .filter_map(|effect| match effect {
            novarocks_worker_decisions::control::ControlEffect::RouteHeader {
                node_execution,
                request,
            } => Some((*node_execution, *request)),
            _ => None,
        })
        .collect();
    assert_eq!(
        routes.len(),
        1,
        "one actual neutral route for this original R"
    );

    assert!(step.requests.is_empty());
    routes[0]
}
pub(crate) fn finish_routed_header(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
    route: &novarocks_worker_decisions::control::ControlStep,
    now: u64,
    decided_at: u64,
    result: Result<OperationOutcome, novarocks_worker_decisions::node_execution::DomainRefusal>,
) -> novarocks_worker_decisions::control::ControlStep {
    let (node_execution, request) = routed_header_request(route);
    control
        .handle(
            at(now),
            novarocks_worker_decisions::control::ControlInput::RoutedHeaderFinished {
                node_execution,
                request: request.request,
                result,
                acknowledgement: None,
                decided_at: at(decided_at),
            },
            port,
        )
        .unwrap()
}

pub(crate) fn active_decision_from_original_materialization(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (NodeExecutionRef, HeaderDecision) {
    use novarocks_worker_decisions::control::ControlEffect;
    let mut original = step.effects.iter().filter_map(|effect| match effect {
        ControlEffect::Materialize {
            node_execution,
            generation,
            header,
            ..
        } => Some((*node_execution, *generation, *header)),
        _ => None,
    });
    let (identity, generation, header) = original.next().expect("the original Materialize handoff");
    assert!(
        original.next().is_none(),
        "one NodeExecution per original handoff"
    );
    let mut core = core_from_original_header(identity, generation, header);
    let completed = core
        .handle(
            at(0),
            NodeExecutionInput::MaterializationFinished {
                result: Ok(NodeExecutionMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut Port::default(),
        )
        .unwrap();
    let mut decisions = completed.effects.iter().filter_map(|effect| match effect {
        NodeExecutionEffect::HeaderDecided {
            node_execution,
            decision,
            ..
        } => {
            assert_eq!(*node_execution, identity);
            Some(decision.clone())
        }
        _ => None,
    });
    let decision = decisions
        .next()
        .expect("the same original NodeExecution decided materialization");
    assert!(decisions.next().is_none());
    (identity, decision)
}

pub(crate) fn has_verdict(
    replies: &[NodeExecutionRequestSettlement],
    token: NonZeroU64,
    outcome: OperationOutcome,
) -> bool {
    replies.iter().any(|reply| reply.request.token == token
        && reply.result == RequestResult::Outcome(outcome)
        && matches!(reply.body.as_ref(), NodeExecutionReplyBody::Verdict(value) if *value == reply.result))
}
pub(crate) fn assert_node_execution_acknowledgement(
    replies: &[NodeExecutionRequestSettlement],
    token: NonZeroU64,
    outcome: OperationOutcome,
    state: NodeExecutionState,
    cause: Option<AbortCause>,
) {
    let mut matches = replies.iter().filter(|reply| reply.request.token == token);
    let reply = matches.next().expect("the original NodeExecution reply");
    assert!(matches.next().is_none(), "one reply for the original token");
    assert_eq!(reply.result, RequestResult::Outcome(outcome));
    assert!(reply.task.is_none());
    let NodeExecutionReplyBody::NodeExecution(ack) = reply.body.as_ref() else {
        panic!("the operation retains its complete original NodeExecution acknowledgement")
    };
    assert_eq!(ack.outcome, outcome);
    assert_eq!(ack.receipt.node_execution(), node_execution());
    assert_eq!(ack.receipt.state(), state);
    assert_eq!(ack.termination_cause, cause);
}
pub(crate) fn assert_domain_reply(
    replies: &[NodeExecutionRequestSettlement],
    token: NonZeroU64,
    expected: &AdmissionRefusal,
) {
    let reply = replies
        .iter()
        .find(|reply| reply.request.token == token)
        .expect("the original request has a complete typed reply");
    let AdmissionRefusal::Domain(outcome, failure) = expected else {
        panic!("this oracle requires the original typed domain refusal")
    };
    assert_eq!(reply.result, RequestResult::Outcome(outcome.outcome()));
    assert!(
        matches!(reply.body.as_ref(), NodeExecutionReplyBody::Domain(actual) if actual.outcome == *outcome && actual.failure == *failure)
    );
}
pub(crate) fn actual_stop_version(
    step: &NodeExecutionStep,
) -> novarocks_execution_types::TaskStopVersion {
    step.effects
        .iter()
        .find_map(|effect| match effect {
            NodeExecutionEffect::PublishFinalCounters(fact) => Some(fact.version()),
            _ => None,
        })
        .expect("the first actual-stop receipt")
}
pub(crate) fn final_info_reply(
    step: &NodeExecutionStep,
    token: NonZeroU64,
) -> std::sync::Arc<novarocks_execution_types::FinalTaskInfo> {
    let reply = step
        .requests
        .iter()
        .find(|reply| reply.request.token == token)
        .expect("the actual request settled");
    assert_eq!(
        reply.result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    match reply.body.as_ref() {
        NodeExecutionReplyBody::FinalInfo(info) => info.clone(),
        _ => panic!("the same request retains the original final information"),
    }
}
pub(crate) fn proposal(conclusion: TaskConclusion) -> Proposal {
    Proposal {
        conclusion,
        evidence: None,
        source: None,
        diagnostic: None,
    }
}
pub(crate) fn completion_fixture() -> (NodeExecutionCore, Port) {
    let mut core = core();
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    for input in [
        NodeExecutionInput::Installed { task: task(1) },
        NodeExecutionInput::Running { task: task(1) },
    ] {
        completion_step(&mut core, &mut port, input);
    }
    (core, port)
}
pub(crate) fn completion_step(
    core: &mut NodeExecutionCore,
    port: &mut Port,
    input: impl Into<FixtureInput>,
) -> novarocks_worker_decisions::node_execution::NodeExecutionStep {
    let input = input.into();
    core.apply_fixture(at(0), input, port).unwrap()
}
pub(crate) fn completion_failure(source: u64) -> Proposal {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::SourceId;
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(51).unwrap()),
            ),
            SafeDetail::truncating("original completion failure"),
        ))),
        evidence: Some(FailureEvidence::Originating),
        source: Some(SourceId(source)),
        diagnostic: None,
    }
}

pub(crate) fn typed_resource_refusal() -> AdmissionRefusal {
    use novarocks_execution_types::{
        OperationDomainFailure, SafeDetail,
        failure::{
            FailureClass, FailureFact, FailureReason, ResourceDimension, ResourceFacts,
            ResourceScope, domain,
        },
        operation::DomainFailureOutcome,
    };
    let fact = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(73).unwrap()),
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Task),
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: Some(9),
        required_growth: Some(9),
        limit: Some(10),
        live: None,
        committed: Some(8),
    });
    AdmissionRefusal::Domain(
        DomainFailureOutcome::ResourceExhausted,
        OperationDomainFailure::new(
            fact,
            SafeDetail::truncating("original typed resource refusal"),
        ),
    )
}

use novarocks_execution_types::{
    AbortCause, NodeExecutionState, TaskConclusion, TerminationDetail,
};
use novarocks_worker_decisions::{
    node_execution::{NodeExecutionReplyBody, RequestResult},
    proposal_summary::Proposal,
};
pub(crate) mod terminal {
    pub(crate) use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    pub(crate) use novarocks_execution_types::{
        AbortCause, CancelReason, ContentFingerprint, CredentialDomainId, CredentialEpoch,
        FinalTaskInfo, NodeExecutionRef, OperatorStats, SafeDetail, TaskConclusion, TaskFailure,
        TaskIdentity, TaskOperationId, TaskOutputFacts, TaskState, TerminationDetail,
        failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
    };
    pub(crate) use novarocks_execution_types::{
        AttemptId, QueryExecutionId, QueryId, StageId, TaskId,
    };
    pub(crate) use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{
            AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId,
            RequestReplyTag,
        },
        node_execution::{
            CoreError, HeaderClaim, NodeExecutionAbortOrigin, NodeExecutionClose,
            NodeExecutionCommand, NodeExecutionConfig, NodeExecutionCore, NodeExecutionEffect,
            NodeExecutionInput, NodeExecutionMaterialized, NodeExecutionReplyBody,
            NodeExecutionStep, PhysicalFact, TerminalIntent, TerminalObservation,
            TerminalStatistics,
        },
        proposal_summary::{Proposal, SourceId},
        retention::MonotonicInstant,
    };
    pub(crate) use std::num::NonZeroU64;
    pub(crate) use std::{num::NonZeroU16, sync::Arc, time::Duration};

    pub(crate) fn bytes(n: u8) -> [u8; 16] {
        let mut value = [n; 16];
        value[6] = 0x70;
        value[8] = 0x80;
        value
    }
    pub(crate) fn operation(n: u8) -> TaskOperationId {
        TaskOperationId::try_from_bytes(bytes(n)).unwrap()
    }

    pub(crate) fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    pub(crate) fn node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(7303, 7304), AttemptId::new(1).unwrap()).unwrap(),
            CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
            WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
        )
    }
    pub(crate) fn task() -> TaskIdentity {
        let node_execution = node_execution();
        TaskIdentity::new(
            node_execution.query_execution_id(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            node_execution.worker_process_id(),
        )
    }
    #[derive(Default)]
    pub(crate) struct Port {
        next: u64,
    }
    impl AdmissionPort for Port {
        fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            self.next += 1;
            Ok(NonZeroU64::new(self.next).unwrap())
        }
    }
    pub(crate) struct Model {
        pub(crate) core: NodeExecutionCore,
        pub(crate) port: Port,
        pub(crate) now: MonotonicInstant,
        next_request: u64,
        pub(crate) stop_version: Option<novarocks_execution_types::TaskStopVersion>,
    }
    impl Model {
        pub(crate) fn new() -> Self {
            let semantics = HeaderFacts {
                requires_task_catalogs: false,
                catalog: ContentFingerprint::from_bytes([1; 16]),
                shared_filter: ContentFingerprint::from_bytes([2; 16]),
                identity: novarocks_execution_types::operation_identity_fingerprint(
                    &novarocks_execution_types::OperationIdentity::Background,
                ),
                query_options: ContentFingerprint::from_bytes([3; 16]),
                credential_domain_id: CredentialDomainId::new(1),
                credential_epoch: CredentialEpoch::FIRST,
            };
            let core = NodeExecutionCore::new(
                node_execution(),
                NonZeroU64::new(1).unwrap(),
                HeaderClaim {
                    operation: operation(2),
                    payload: PayloadId(1),
                    semantics,
                    elected_at: at(0),
                },
                NodeExecutionConfig {
                    client_timeout: Duration::from_secs(30),
                    metric_publish_interval: Duration::from_millis(100),
                    info_max_age: Duration::from_secs(120),
                },
            )
            .unwrap();
            let mut model = Self {
                core,
                port: Port::default(),
                now: at(0),
                next_request: 1,
                stop_version: None,
            };
            model.apply(NodeExecutionInput::MaterializationFinished {
                result: Ok(NodeExecutionMaterialized {
                    initial_credential_resource: 101,
                }),
            });
            model.request(
                operation(3),
                NodeExecutionCommand::Create {
                    task: task(),
                    payload: PayloadId(3),
                },
            );
            let loaded = model.apply(NodeExecutionInput::Loaded {
                task: task(),
                result: Ok(CreationCost {
                    input_retained_bytes: 1,
                    ingress_retained_bytes: 1,
                    structural_bytes: 1,
                }),
            });
            assert_eq!(loaded.requests.len(), 1);
            model.apply(NodeExecutionInput::Installed { task: task() });
            model.apply(NodeExecutionInput::Running { task: task() });
            model
        }
        pub(crate) fn request(
            &mut self,
            operation: TaskOperationId,
            command: NodeExecutionCommand,
        ) -> NodeExecutionStep {
            let token = NonZeroU64::new(self.next_request).unwrap();
            self.next_request += 1;
            self.core
                .handle_request(
                    self.now,
                    RequestReplyTag {
                        token,
                        operation,
                        deadline: at(10_000),
                    },
                    command,
                    &mut self.port,
                )
                .unwrap()
        }
        pub(crate) fn apply(&mut self, input: NodeExecutionInput) -> NodeExecutionStep {
            let step = self.core.handle(self.now, input, &mut self.port).unwrap();
            for effect in &step.effects {
                if let NodeExecutionEffect::PublishFinalCounters(fact) = effect {
                    assert!(self.stop_version.replace(fact.version()).is_none());
                }
            }
            step
        }
        pub(crate) fn observe(&mut self, observation: TerminalObservation) -> NodeExecutionStep {
            self.apply(NodeExecutionInput::TerminalObservation {
                task: task(),
                observation,
            })
        }
        pub(crate) fn physical(&mut self, fact: PhysicalFact) -> NodeExecutionStep {
            self.apply(NodeExecutionInput::Physical { task: task(), fact })
        }
        pub(crate) fn complete(
            &mut self,
            operators: Option<TerminalStatistics>,
        ) -> NodeExecutionStep {
            self.apply(NodeExecutionInput::CompletionExited {
                task: task(),
                operators,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            })
        }
        pub(crate) fn final_info(&mut self, request: u8) -> Arc<FinalTaskInfo> {
            let stop_version = self
                .stop_version
                .expect("the original completion issued an actual-stop receipt");
            self.request(
                operation(request),
                NodeExecutionCommand::GetFinalInfo {
                    task: task(),
                    stop_version,
                },
            )
            .requests
            .into_iter()
            .find_map(|reply| match reply.body.as_ref() {
                NodeExecutionReplyBody::FinalInfo(info) => {
                    assert_eq!(reply.request.operation, operation(request));
                    assert_eq!(reply.task, Some(task()));
                    assert!(reply.body.matches(reply.result));
                    Some(info.clone())
                }
                _ => None,
            })
            .expect("the model's terminal status froze final information")
        }
        pub(crate) fn other_physical_gates(&mut self) {
            // Explicit pure-world facts, not observations of any host work.
            for fact in [
                PhysicalFact::LoaderExited,
                PhysicalFact::PreparationBodyExited,
                PhysicalFact::PreparationExited,
                PhysicalFact::RootIdle,
            ] {
                self.physical(fact);
            }
        }
    }
    pub(crate) fn statistics(rows: u64) -> Vec<OperatorStats> {
        vec![OperatorStats::new(1, SafeDetail::truncating("scan")).with_output_rows(rows)]
    }
    pub(crate) fn success(output_released: bool) -> TerminalObservation {
        TerminalObservation {
            intent: TerminalIntent::SuccessfulProduction {
                completed_output: Some(TaskOutputFacts::new(true)),
            },
            normal_close_validated: false,
            output_released,
            final_memory: None,
            final_split_progress: Default::default(),
            final_statistics: Some(TerminalStatistics {
                statistics: statistics(7),
                truncated: false,
            }),
        }
    }
    pub(crate) fn finish(output_released: bool) -> TerminalObservation {
        TerminalObservation {
            intent: TerminalIntent::FinishExistingTermination {
                output: Some(TaskOutputFacts::new(true)),
            },
            normal_close_validated: false,
            output_released,
            final_memory: None,
            final_split_progress: Default::default(),
            final_statistics: Some(TerminalStatistics {
                statistics: statistics(7),
                truncated: true,
            }),
        }
    }
    pub(crate) fn failure(source: u64, evidence: FailureEvidence) -> Proposal {
        Proposal {
            conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
                FailureFact::new(
                    FailureClass::Data,
                    FailureReason::new(domain::EXECUTION, NonZeroU16::new(51).unwrap()),
                ),
                SafeDetail::truncating("original terminal failure"),
            ))),
            evidence: Some(evidence),
            source: Some(SourceId(source)),
            diagnostic: None,
        }
    }
    pub(crate) fn cancel() -> Proposal {
        Proposal {
            conclusion: TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            evidence: None,
            source: None,
            diagnostic: None,
        }
    }
    pub(crate) fn has_retire(step: &NodeExecutionStep) -> bool {
        step.effects
            .iter()
            .any(|effect| matches!(effect, NodeExecutionEffect::RetireTask { .. }))
    }
}
