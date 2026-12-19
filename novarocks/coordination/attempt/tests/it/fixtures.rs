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

//! Public serial actor with explicit publication replies and one strict input.

use novarocks_attempt::{
    AttemptCore, AttemptStep, Core, config::FrozenTransportLimits, effect::*, input::*,
    port_output::AttemptToLogicalBody as Output, start::*,
};
use novarocks_cluster_types::{CoordinatorProcessId, UniqueId, WorkerProcessId};
use novarocks_coordination_types::{
    AttemptActionId as Action, AttemptActivationIdentity, MonotonicInstant as Time,
};
use novarocks_execution_types::{
    AttemptId, CreateTaskReceipt, ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef,
    OperationOutcome, OperationWaitCaps, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    TaskStatus, descriptor::FragmentNodeId,
};
use std::{collections::BTreeMap, num::NonZeroU64, time::Duration};

use novarocks_attempt::ids::IdSeed;
use novarocks_coordination_types::{
    AttemptActivation, AttemptCompletionPolicy, AttemptLifecyclePolicy,
};
use novarocks_execution_types::{
    NodeExecutionReceipt, NodeExecutionState, operation::OperationResult,
};
pub(super) fn id(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

pub(super) fn start() -> AttemptStart {
    let (graph, identity) = strict_graph();
    let mut headers = BTreeMap::new();
    for (index, task) in graph.tasks.values().enumerate() {
        headers.insert(
            task.node_execution,
            FrozenHeader {
                material: PayloadRef(id(index as u64 + 20)),
                has_runtime_filter: false,
                size: OperationSize {
                    request: 256,
                    reply: 256,
                },
            },
        );
    }
    AttemptStart {
        activation: AttemptActivation {
            identity,
            policy: AttemptLifecyclePolicy {
                completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: true,
                observe_task_summaries: false,
            },
        },
        plan: FrozenAttemptPlan {
            graph,
            writers: Default::default(),
            summary_sources: Default::default(),
            headers,
            wait_caps: OperationWaitCaps::DEFAULT,
            max_error_duration: Duration::from_secs(20),
            statement_deadline: None,
            coordination: novarocks_attempt::config::CoordinationBudgets::DEFAULT,
            transport: FrozenTransportLimits {
                ordinary_request_max_bytes: 1048576,
                ordinary_response_max_bytes: 1048576,
                control_request_max_bytes: 1048576,
                control_response_max_bytes: 1048576,
                ordinary_response_limit_field_bytes: 5,
                control_response_limit_field_bytes: 5,
            },
            retry: Default::default(),
            pumps: Box::new([]),
            require_split_completion: false,
            require_all_task_terminals: false,
        },
        ids: IdSeed::new(1, 100),
        initial_now: Time::from_origin(Duration::from_secs(2)),
        observe_dev_root: false,
        observe_lifecycle_diagnostics: false,
        sources: AttemptSources {
            actor: AttemptSourceId(id(3)),
            owner: AttemptSourceId(id(3)),
            publication: AttemptSourceId(id(4)),
            process: AttemptSourceId(id(6)),
            backend_source: AttemptSourceId(id(7)),
            observation: AttemptSourceId(id(8)),
            membership: AttemptSourceId(id(10)),
            subscription: AttemptSourceId(id(11)),
            transport: AttemptSourceId(id(12)),
            mailbox: [4; 4],
        },
    }
}

pub(super) fn claim(source: AttemptSourceId) -> AttemptInputClaim {
    AttemptInputClaim {
        source,
        input: AttemptInputId(id(1)),
        backend_cut: None,
        selected_cut: None,
    }
}
pub(super) fn worker(
    op: &OperationIntent,
    outcome: OperationOutcome,
    ack: AckPayload,
) -> OperationReply {
    OperationReply {
        operation_id: op.operation_id(),
        kind: op.kind(),
        result: OperationReplyResult::Worker(OperationResult::Verdict {
            outcome,
            detail: None,
            acknowledgement: Some(ack),
        }),
    }
}
pub(super) fn confirmed(op: &OperationIntent) -> OperationReply {
    let OperationIntent::CreationHeader { node_execution, .. } = op else {
        panic!("expected header")
    };
    worker(
        op,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(
            *node_execution,
            NodeExecutionState::Active,
        )),
    )
}
pub(super) fn lost(op: &OperationIntent) -> OperationReply {
    OperationReply {
        operation_id: op.operation_id(),
        kind: op.kind(),
        result: OperationReplyResult::Local {
            result: LocalDispatchResult::TransportUnknown,
            failure: None,
            protocol_failure: None,
            detail: None,
        },
    }
}
fn backend(index: u64) -> WorkerProcessId {
    let raw = (7u128 << 76) | (2u128 << 62) | u128::from(index);
    WorkerProcessId::try_from_bytes(raw.to_be_bytes()).unwrap()
}
fn strict_graph() -> (FrozenTaskGraph, AttemptActivationIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(71, 72), AttemptId::new(1).unwrap()).unwrap();
    let coordinator = CoordinatorProcessId::try_from_bytes(backend(700).to_bytes()).unwrap();
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::new();
    let mut identities = Vec::new();
    for index in 1..=3 {
        let id = TaskId::new(index).unwrap();
        let stage = StageId::new(index).unwrap();
        let backend = backend(u64::from(index));
        let identity = TaskIdentity::new(execution, stage, id, backend);
        identities.push(identity);
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(execution, coordinator, backend),
                task_key: UniqueId::new(i64::from(index), 1),
                fragment_id: index,
                initial_splits: Box::new([]),
                split_plan_nodes: Box::new([]),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(index)).unwrap()),
                    size: OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            },
        );
        stages.insert(stage, Box::from([identity]));
    }
    let mut edges = BTreeMap::new();
    for (n, producer, destination, delivery) in [
        (
            1,
            identities[1],
            identities[0],
            ExchangeDeliveryRequirement::DemandDriven,
        ),
        (
            2,
            identities[2],
            identities[1],
            ExchangeDeliveryRequirement::MustDrain,
        ),
    ] {
        let edge = ExchangeEdgeId::new(n).unwrap();
        edges.insert(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: producer.stage_id(),
                consumer_stage: destination.stage_id(),
                destination_node: FragmentNodeId::new(n as i32),
                delivery,
                producers: Box::from([producer]),
                destinations: Box::from([destination]),
            },
        );
    }
    let graph = FrozenTaskGraph {
        root: identities[0],
        tasks,
        stages,
        edges,
    };
    (
        graph,
        AttemptActivationIdentity::from_parts(1, execution, 1),
    )
}

pub(super) struct Run {
    pub core: Core,
    pub sources: AttemptSources,
    pub activation: AttemptActivationIdentity,
    pub now: Time,
    pub first: Vec<(Action, DispatchBatch)>,
    pub next: u64,
}
impl Run {
    pub fn start() -> Self {
        let input = start();
        let now = input.initial_now;
        let sources = input.sources;
        let activation = input.activation.identity;
        let mut run = Self {
            core: Core::new(input).unwrap(),
            sources,
            activation,
            now,
            first: Vec::new(),
            next: 0,
        };
        let step = run.turn(sources.actor, AttemptInput::StartProtocol);
        let effects = run.apply(step);
        run.first = effects
            .iter()
            .filter_map(|e| match &e.body {
                EffectBody::SendBatch { batch } => Some((e.id, batch.clone())),
                _ => None,
            })
            .collect();
        run.first.sort_by_key(|(_, batch)| match batch.items()[0] {
            OperationIntent::CreateTask { identity, .. } => identity.task_id(),
            _ => unreachable!(),
        });
        assert_eq!(run.first.len(), 3);
        run
    }
    pub fn turn(&mut self, source: AttemptSourceId, input: AttemptInput) -> AttemptStep {
        self.next += 1;
        let mut original = claim(source);
        original.input = AttemptInputId(id(self.next));
        self.core.handle(self.now, original, input).unwrap()
    }
    pub fn apply(&mut self, mut step: AttemptStep) -> Vec<AttemptEffect> {
        let mut effects = Vec::new();
        loop {
            let pending = step.effects.iter().find_map(|e| match &e.body {
                EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                    Some((e.id, PublicationApplied::ProtocolBatch { published: true }))
                }
                EffectBody::Port(m) => match m.body {
                    Output::RootStatus(_) => Some((e.id, PublicationApplied::RootStatus)),
                    Output::SealResult { .. } => Some((e.id, PublicationApplied::SealResult)),
                    _ => None,
                },
                _ => None,
            });
            effects.append(&mut step.effects);
            let Some((effect, result)) = pending else {
                return effects;
            };
            step = self.turn(
                self.sources.publication,
                AttemptInput::Executor(ExecutorFact::PublicationApplied {
                    effect,
                    result: Ok(result),
                }),
            );
        }
    }
    pub fn send(&mut self, generation: Action, reply: OperationReply) -> Vec<AttemptEffect> {
        let step = self.turn(
            self.sources.backend_source,
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                reply_contract_violation: false,
                generation,
                reply,
            })),
        );
        self.apply(step)
    }
    pub fn confirm(&mut self, n: usize) -> Vec<AttemptEffect> {
        let (send, batch) = self.first[n].clone();
        self.send(send, confirmed(batch.header().unwrap()))
    }
    pub fn task(&self, n: usize) -> TaskIdentity {
        let OperationIntent::CreateTask { identity, .. } = self.first[n].1.items()[0] else {
            unreachable!()
        };
        identity
    }
    pub fn create(&mut self, n: usize, status: TaskStatus) -> Vec<AttemptEffect> {
        let (send, batch) = self.first[n].clone();
        let ack = worker(
            &batch.items()[0],
            OperationOutcome::Accepted,
            AckPayload::Create(Box::new(CreateTaskReceipt::new(
                self.task(n),
                vec![],
                status,
            ))),
        );
        self.send(send, ack)
    }
}
