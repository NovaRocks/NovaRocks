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

//! Public-contract fixtures for the single-writer node decisions.
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
pub(super) use novarocks_execution_types::{
    AbortCause, CancelReason, ContentFingerprint, DomainVersion, NodeExecutionState,
    OperationOutcome, TaskConclusion, TaskIdentity, TaskOutputFacts, TaskState, TerminationDetail,
};
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, NodeExecutionTiming, ProtocolRetention, QueryExecutionId, QueryId,
    StageId, TaskId, TaskOperationId, UnixMillis,
};
pub(super) use novarocks_worker_decisions::{
    creation::{AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag},
    node_execution::{
        Command, CoreError, DomainRefusal, Effect, ExecutionOutcome, HeaderClaim, Input, JobPanic,
        NodeExecutionConfig, NodeExecutionCore, NodeExecutionMaterialized,
        NodeExecutionReplyBody as Body, NodeExecutionRequestSettlement, RequestResult,
        TaskIngressRetirement, TerminalIntent, TerminalStatistics,
    },
    proposal_summary::{Proposal, ProposalSummary, SourceId},
    retention::MonotonicInstant,
};
pub(super) use std::{num::NonZeroU64, time::Duration};
pub(super) fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}

pub(super) fn at(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(n))
}
pub(super) fn operation(n: u8) -> TaskOperationId {
    TaskOperationId::try_from_bytes(bytes(n)).unwrap()
}
pub(super) fn node_execution() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(7101, 7102), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
pub(super) fn task(n: u32) -> TaskIdentity {
    let c = node_execution();
    TaskIdentity::new(
        c.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        c.worker_process_id(),
    )
}
pub(super) fn cost() -> CreationCost {
    CreationCost {
        input_retained_bytes: 3,
        ingress_retained_bytes: 4,
        structural_bytes: 7,
    }
}
pub(super) fn semantics() -> novarocks_worker_decisions::control::HeaderFacts {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    novarocks_worker_decisions::control::HeaderFacts {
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
pub(super) fn proposal(conclusion: TaskConclusion) -> Proposal {
    Proposal {
        conclusion,
        evidence: None,
        source: None,
        diagnostic: None,
        cleanup: false,
    }
}
pub(super) fn completion_failure(source: u64) -> Proposal {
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
        cleanup: false,
    }
}

pub(super) fn typed_resource_refusal() -> AdmissionRefusal {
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

pub(super) fn refusal() -> Box<DomainRefusal> {
    let AdmissionRefusal::Domain(outcome, failure) = typed_resource_refusal() else {
        unreachable!()
    };
    Box::new(DomainRefusal { outcome, failure })
}

pub(super) const ELECTED_WALL: UnixMillis = UnixMillis(1_000_000);
pub(super) fn retention(seconds: u64) -> ProtocolRetention {
    ProtocolRetention::new(Duration::from_secs(seconds)).unwrap()
}

pub(super) struct Model {
    pub core: NodeExecutionCore,
    pub now: MonotonicInstant,
    token: u64,
}
impl Model {
    pub fn establishing() -> Self {
        let core = NodeExecutionCore::new(
            node_execution(),
            NonZeroU64::MIN,
            HeaderClaim {
                operation: operation(2),
                payload: PayloadId(1),
                semantics: semantics(),
                elected_at: at(0),
                elected_wall: ELECTED_WALL,
                timing: NodeExecutionTiming {
                    protocol_retention: retention(120),
                    task_info_update_interval: Duration::from_secs(3),
                },
            },
            NodeExecutionConfig {
                client_timeout: Duration::from_secs(30),
                metric_publish_interval: Duration::from_millis(100),
                info_max_age: Duration::ZERO,
            },
        )
        .unwrap();
        Self {
            core,
            now: at(0),
            token: 0,
        }
    }
    pub fn active() -> Self {
        let mut model = Self::establishing();
        model.send(materialized());
        model.send(Input::MaterializationExited);
        model
    }
    pub fn running() -> Self {
        let mut model = Self::active();
        model.command(create(1));
        model.send(install(1));
        model.send(Input::ReadyToRun { task: task(1) });
        model
    }
    pub fn send(&mut self, input: Input) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.core.handle(self.now, input, &mut effects).unwrap();
        effects
    }
    pub fn reject(&mut self, input: Input) {
        let error = self
            .core
            .handle(self.now, input, &mut Vec::new())
            .unwrap_err();
        assert_eq!(error, CoreError::IllegalFact);
    }
    pub fn rpc(&mut self, wire: u8, deadline: u64, command: Command) -> Vec<Effect> {
        self.token += 1;
        self.send(Input::Request {
            request: RequestReplyTag {
                token: NonZeroU64::new(self.token).unwrap(),
                operation: operation(wire),
                deadline: at(deadline),
            },
            command,
        })
    }
    pub fn command(&mut self, command: Command) -> Vec<Effect> {
        self.rpc((self.token + 10).try_into().unwrap(), 500, command)
    }
    pub fn state(&self, n: u32) -> TaskState {
        self.core.status(task(n)).unwrap().state()
    }
    pub fn due(&mut self, now: u64, access: u64, check_abandonment: bool) -> Vec<Effect> {
        self.now = at(now);
        self.send(Input::Due {
            last_access: at(access),
            check_abandonment,
        })
    }
    pub fn finish(&mut self, success: bool) -> Vec<Effect> {
        self.send(Input::DriversStopped { task: task(1) });
        self.send(outcome(success))
    }
}

pub(super) fn materialized() -> Input {
    Input::Materialized {
        result: Ok(NodeExecutionMaterialized {
            initial_credential_resource: 101,
        }),
    }
}
pub(super) fn create(n: u32) -> Command {
    Command::Create {
        task: task(n),
        payload: PayloadId(n.into()),
        cost: cost(),
        shape: Default::default(),
        must_drain: false,
    }
}
pub(super) fn install(n: u32) -> Input {
    Input::Installed {
        task: task(n),
        split_progress: Default::default(),
        withdrawable_edges: Default::default(),
    }
}
pub(super) fn outcome(success: bool) -> Input {
    Input::ExecutionOutcome {
        task: task(1),
        outcome: Box::new(ExecutionOutcome {
            intent: if success {
                TerminalIntent::SuccessfulProduction {
                    completed_output: TaskOutputFacts::new(true),
                }
            } else {
                TerminalIntent::FinishExistingTermination { output: None }
            },
            final_statistics: None,
            final_split_progress: Default::default(),
            counters: None,
            final_memory: None,
        }),
    }
}
pub(super) fn exited(n: u32) -> Input {
    Input::ExecutionExited {
        task: task(n),
        counters: None,
    }
}
pub(super) fn cancel() -> Command {
    Command::Cancel {
        task: task(1),
        reason: CancelReason::UpstreamNoLongerNeeded,
    }
}
pub(super) fn abort() -> Command {
    Command::Abort {
        cause: AbortCause::QueryFailed,
        retention: retention(120),
    }
}
pub(super) fn release() -> Command {
    Command::Release {
        retention: retention(120),
    }
}
pub(super) fn propose(proposals: impl IntoIterator<Item = Proposal>) -> Input {
    let mut batch = ProposalSummary::default();
    for proposal in proposals {
        batch.push(proposal);
    }
    Input::Proposals {
        task: task(1),
        batch: Box::new(batch),
    }
}
pub(super) fn replies(effects: &[Effect]) -> impl Iterator<Item = &NodeExecutionRequestSettlement> {
    effects.iter().filter_map(|effect| match effect {
        Effect::Reply(reply) => Some(reply),
        _ => None,
    })
}
pub(super) fn reply(effects: &[Effect]) -> &NodeExecutionRequestSettlement {
    let mut iter = replies(effects);
    let reply = iter.next().expect("one request settlement");
    assert!(iter.next().is_none());
    assert!(reply.body.matches(reply.result));
    reply
}
pub(super) fn expect(effects: &[Effect], outcome: OperationOutcome) {
    assert_eq!(reply(effects).result, RequestResult::Outcome(outcome));
}
pub(super) fn retirement(effects: &[Effect]) -> Option<TaskIngressRetirement> {
    effects.iter().find_map(|effect| match effect {
        Effect::PermitRetirement { mode, .. } => Some(*mode),
        _ => None,
    })
}
