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

//! Run the public protocol with explicit publication replies.

use novarocks_attempt::{
    AttemptCore, AttemptStep, Core, config::FrozenTransportLimits, effect::*, input::*, start::*,
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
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

/// Three Stages of one Task: the Root reads the second over an ordinary edge,
/// and the second must drain the third.
pub(super) fn start() -> AttemptStart {
    use ExchangeDeliveryRequirement::{DemandDriven, MustDrain};
    start_graph(
        &[(1, 1), (2, 2), (3, 3)],
        &[(DemandDriven, &[1], &[0]), (MustDrain, &[2], &[1])],
    )
}

/// Tasks are `(stage, worker)` and the first one is the Root. Edges name Tasks
/// by position, and their ids follow the listed order from one.
pub(super) fn start_graph(
    tasks: &[(u32, u64)],
    edges: &[(ExchangeDeliveryRequirement, &[usize], &[usize])],
) -> AttemptStart {
    let (graph, identity) = graph(tasks, edges);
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
            transport: FrozenTransportLimits {
                ordinary_request_max_bytes: 1048576,
                ordinary_response_max_bytes: 1048576,
                control_request_max_bytes: 1048576,
                control_response_max_bytes: 1048576,
                ordinary_response_limit_field_bytes: 5,
                control_response_limit_field_bytes: 5,
            },
            retry: Default::default(),
            split_profile: None,
            dynamic_filters: None,
            require_all_task_terminals: false,
        },
        ids: IdSeed::new(1, 100),
        initial_now: Time::from_origin(Duration::from_secs(2)),
        observe_dev_root: false,
        observe_lifecycle_diagnostics: false,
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
fn graph(
    shape: &[(u32, u64)],
    links: &[(ExchangeDeliveryRequirement, &[usize], &[usize])],
) -> (FrozenTaskGraph, AttemptActivationIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(71, 72), AttemptId::new(1).unwrap()).unwrap();
    let coordinator = CoordinatorProcessId::try_from_bytes(backend(700).to_bytes()).unwrap();
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::<StageId, Vec<TaskIdentity>>::new();
    let mut identities = Vec::new();
    for (index, &(stage, worker)) in (1u32..).zip(shape) {
        let id = TaskId::new(index).unwrap();
        let backend = backend(worker);
        let identity = TaskIdentity::new(execution, StageId::new(stage).unwrap(), id, backend);
        identities.push(identity);
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(execution, coordinator, backend),
                fragment_id: stage,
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
        stages
            .entry(identity.stage_id())
            .or_default()
            .push(identity);
    }
    let edges = (1u32..)
        .zip(links)
        .map(|(n, &(delivery, producers, destinations))| {
            let edge = ExchangeEdgeId::new(n).unwrap();
            let members = |tasks: &[usize]| tasks.iter().map(|&task| identities[task]).collect();
            let row = FrozenExchangeEdge {
                edge,
                producer_stage: identities[producers[0]].stage_id(),
                consumer_stage: identities[destinations[0]].stage_id(),
                destination_node: FragmentNodeId::new(n as i32),
                delivery,
                producers: members(producers),
                destinations: members(destinations),
            };
            (edge, row)
        })
        .collect();
    let graph = FrozenTaskGraph {
        root: identities[0],
        tasks,
        stages: stages
            .into_iter()
            .map(|(stage, tasks)| (stage, tasks.into_boxed_slice()))
            .collect(),
        edges,
    };
    (
        graph,
        AttemptActivationIdentity::from_parts(1, execution, 1),
    )
}

pub(super) struct Run {
    pub core: Core,
    pub activation: AttemptActivationIdentity,
    pub now: Time,
    pub first: Vec<(Action, DispatchBatch)>,
    tasks: Vec<TaskIdentity>,
}
impl Run {
    pub fn start() -> Self {
        Self::from_start(start())
    }
    pub fn from_start(input: AttemptStart) -> Self {
        let now = input.initial_now;
        let activation = input.activation.identity;
        let mut run = Self {
            tasks: input
                .plan
                .graph
                .tasks
                .values()
                .map(|t| t.identity)
                .collect(),
            core: Core::new(input, |_| {
                Ok(novarocks_attempt::start::OperationSize {
                    request: 256,
                    reply: 256,
                })
            })
            .unwrap(),
            activation,
            now,
            first: Vec::new(),
        };
        let step = run.turn(AttemptInput::StartProtocol);
        let effects = run.apply(step);
        run.first = effects
            .iter()
            .filter_map(|e| match &e.body {
                EffectBody::SendBatch { batch } => Some((e.id, batch.clone())),
                _ => None,
            })
            .collect();
        run.first.sort_by_key(|(_, batch)| batch.backend);
        assert_eq!(run.first.len(), 3);
        run
    }
    pub fn turn(&mut self, input: AttemptInput) -> AttemptStep {
        self.core.apply(self.now, input).unwrap();
        self.core.drive(self.now).unwrap()
    }
    pub fn apply(&mut self, mut step: AttemptStep) -> Vec<AttemptEffect> {
        let mut effects = Vec::new();
        loop {
            let pending = step.effects.iter().find_map(|e| match &e.body {
                EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                    Some((e.id, PublicationApplied::ProtocolBatch { published: true }))
                }
                _ => None,
            });
            effects.append(&mut step.effects);
            let Some((effect, result)) = pending else {
                return effects;
            };
            step = self.turn(AttemptInput::Executor(ExecutorFact::PublicationApplied {
                effect,
                result: Ok(result),
            }));
        }
    }
    pub fn send(&mut self, generation: Action, reply: OperationReply) -> Vec<AttemptEffect> {
        let step = self.turn(AttemptInput::Executor(ExecutorFact::Operation(
            OperationObservation {
                reply_contract_violation: false,
                generation,
                reply,
            },
        )));
        self.apply(step)
    }
    pub fn confirm(&mut self, n: usize) -> Vec<AttemptEffect> {
        let (send, batch) = self.first[n].clone();
        self.send(send, confirmed(batch.header().unwrap()))
    }
    pub fn task(&self, n: usize) -> TaskIdentity {
        self.tasks[n]
    }
    pub fn create(&mut self, n: usize, status: TaskStatus) -> Vec<AttemptEffect> {
        let (send, batch) = self.first[n].clone();
        let ack = worker(
            &batch.items()[0],
            OperationOutcome::Accepted,
            AckPayload::Create(Box::new(CreateTaskReceipt::new(self.task(n), status))),
        );
        self.send(send, ack)
    }
}
