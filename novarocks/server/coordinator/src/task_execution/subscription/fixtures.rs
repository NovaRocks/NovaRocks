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

//! Capture exactly what the reader enqueues, independently of the writer.

use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use novarocks_attempt::{
    AttemptCore, Core,
    config::FrozenTransportLimits,
    effect::{AttemptEffect, EffectBody, Publication},
    failure::AttemptFailure,
    ids::IdSeed,
    input::{
        AckPayload, AttemptInput, ExecutorFact, ObservationEvent, OperationObservation,
        OperationReply, OperationReplyResult, PublicationApplied, ReceivedObservation,
    },
    observation::{
        SubscriptionRequest,
        controller::{CoveredSubscription, SubscriptionDirective},
    },
    start::{
        AttemptStart, FrozenAttemptPlan, FrozenCreation, FrozenHeader, FrozenTask, FrozenTaskGraph,
        OperationSize, PayloadRef,
    },
};
use novarocks_coordination::subscription::{
    failure::OriginalSubscriptionFailure,
    read_record::{FrameContent, ReaderExit, StreamKey, SubscriptionEvent},
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivation, AttemptActivationIdentity, AttemptCompletionPolicy,
    AttemptLifecyclePolicy, MonotonicInstant,
};
use novarocks_coordinator_rpc::transport::Client;
use novarocks_execution_types::{
    NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationOutcome,
    OperationWaitCaps, operation::OperationResult,
};
use novarocks_proto::novarocks::TaskStatusStreamEvent;
use novarocks_rpc_codec::{
    TransportBudget,
    operation::{CoveredStatusStreamEvent, CoveredStatusStreamFact, encode_revision_status_event},
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, time::timeout};

use novarocks_coordination::subscription::testing::Capture;
pub(super) use novarocks_coordination::subscription::testing::{id, node, request, task};
pub(super) fn wire(
    fact: CoveredStatusStreamFact,
    source_revision: Option<u64>,
) -> TaskStatusStreamEvent {
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact,
        source_revision,
    })
    .unwrap()
}

pub(super) fn policy(key: StreamKey) -> CoveredSubscription {
    let mut policy = CoveredSubscription::new(
        key.node_execution,
        IdSeed::new(35, 1),
        Duration::from_secs(60),
    );
    policy.activate();
    assert_eq!(
        policy
            .drive(MonotonicInstant::ORIGIN, key.generation)
            .unwrap(),
        Some(SubscriptionDirective::Open {
            generation: key.generation
        })
    );
    policy
}

pub(super) struct Backend {
    pub peer: Loopback,
    pub runtime: CoordinatorDataRuntime,
    pub client: Client,
    pub node: NodeExecutionRef,
    pub capture: Capture,
    disconnected: bool,
}

impl Backend {
    pub async fn start(node: NodeExecutionRef, budget: TransportBudget) -> Self {
        let peer = Loopback::start().await;
        let runtime = CoordinatorDataRuntime::new_with_task_budget(Handle::current(), budget);
        let client = Client::for_backend(
            peer.descriptor(node.worker_process_id()),
            runtime.calls.clone(),
        );
        Self {
            node,
            peer,
            runtime,
            client,
            capture: Capture::new(),
            disconnected: false,
        }
    }

    pub fn prepare(
        &self,
        request: &SubscriptionRequest,
    ) -> (StreamKey, impl Future<Output = ()> + Send + use<>) {
        let reader = self.capture.prepare(request);
        (
            reader.key(),
            novarocks_coordinator_rpc::subscription::reader::run(reader, self.client.clone()),
        )
    }

    pub async fn failed(
        &mut self,
        generation: u64,
    ) -> (ReceivedObservation, Box<OriginalSubscriptionFailure>) {
        self.failed_open(
            AttemptActionId::new(id(generation)),
            &request(self.node, generation),
        )
        .await
    }

    pub async fn failed_open(
        &mut self,
        effect: AttemptActionId,
        request: &SubscriptionRequest,
    ) -> (ReceivedObservation, Box<OriginalSubscriptionFailure>) {
        let reader = self.capture.reception.prepare(effect, request);
        let key = reader.key();
        let run = novarocks_coordinator_rpc::subscription::reader::run(reader, self.client.clone());
        timeout(Duration::from_secs(8), run).await.unwrap();
        let mut saw_start = false;
        let mut saw_position = false;
        while let Ok(event) = self.capture.events.try_recv() {
            match event {
                SubscriptionEvent::Progress(phase) => {
                    assert_eq!(phase.generation, key.generation);
                    saw_start = true;
                }
                SubscriptionEvent::Position(k) => {
                    assert_eq!(k, key);
                    assert!(!saw_position);
                    saw_position = true;
                }
                SubscriptionEvent::Content(content) => {
                    assert!(saw_start && saw_position);
                    assert_eq!(content.key(), key);
                    let FrameContent::Observation {
                        observation,
                        original: Some(original),
                        permit: None,
                    } = *content
                    else {
                        panic!("missing typed failure")
                    };
                    let ObservationEvent::Failed(failure) = observation.event else {
                        panic!("expected an observation failure")
                    };
                    assert_eq!(failure.cause.original, original.reference());
                    assert!(self.capture.events.is_empty());
                    self.exit(key);
                    return (observation, original);
                }
                SubscriptionEvent::RootControl(_) => panic!("unexpected control"),
            }
        }
        panic!("missing failure")
    }

    pub fn exit(&self, key: StreamKey) {
        let r = &self.capture.reception;
        assert_eq!(r.settle(key, false), ReaderExit::Ready);
        let ExecutorFact::SubscriptionExited {
            node_execution,
            generation,
            ..
        } = r.exit_fact(key)
        else {
            panic!("expected the original reader exit")
        };
        assert_eq!(node_execution, key.node_execution);
        assert_eq!(generation, key.generation);
        r.retire(key);
    }

    pub async fn disconnect(&mut self) {
        assert!(self.peer.settle().await);
        self.disconnected = true;
    }

    pub async fn finish(mut self) {
        assert!(self.peer.applied_requests().is_empty() && self.peer.control_requests() == 0);
        self.peer.close_held_subscriptions();
        drop(self.client);
        let deadline = Instant::now() + Duration::from_secs(3);
        self.runtime
            .drain_original_apply_until(deadline)
            .await
            .unwrap();
        self.runtime
            .drain_original_rpc_until(deadline)
            .await
            .unwrap();
        if !self.disconnected {
            assert!(self.peer.settle().await);
        }
    }
}

/// Let the real core allocate the generation and the original Open effect.
pub(super) fn activated(
    node: NodeExecutionRef,
) -> (Core, AttemptActionId, Arc<SubscriptionRequest>) {
    let root = task(node);
    let size = OperationSize {
        request: 256,
        reply: 256,
    };
    let task = FrozenTask {
        identity: root,
        node_execution: node,
        fragment_id: 1,
        split_plan_nodes: Box::new([]),
        creation: FrozenCreation {
            resource: PayloadRef(id(1)),
            size,
        },
    };
    let header = FrozenHeader {
        material: PayloadRef(id(2)),
        has_runtime_filter: false,
        size,
    };
    let limits = TransportBudget::DEFAULT.message_limits();
    let response_field = |control| {
        let method = novarocks_coordinator_rpc::wire::apply_method(control);
        novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
            novarocks_coordinator_rpc::transport::apply_response_limit(limits, method),
        )
    };
    let start = AttemptStart {
        activation: AttemptActivation {
            identity: AttemptActivationIdentity::from_parts(91, node.query_execution_id(), 1),
            policy: AttemptLifecyclePolicy {
                completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: false,
                observe_task_summaries: false,
            },
        },
        plan: FrozenAttemptPlan {
            graph: FrozenTaskGraph {
                root,
                tasks: [(root.task_id(), task)].into(),
                stages: [(root.stage_id(), Box::<[_]>::from([root]))].into(),
                edges: Default::default(),
            },
            headers: [(node, header)].into(),
            writers: Default::default(),
            summary_sources: Default::default(),
            wait_caps: OperationWaitCaps::DEFAULT,
            max_error_duration: Duration::from_secs(20),
            statement_deadline: None,
            transport: FrozenTransportLimits {
                ordinary_request_max_bytes: limits.request_max_bytes(false),
                ordinary_response_max_bytes: limits.response_max_bytes(false),
                control_request_max_bytes: limits.request_max_bytes(true),
                control_response_max_bytes: limits.response_max_bytes(true),
                ordinary_response_limit_field_bytes: response_field(false),
                control_response_limit_field_bytes: response_field(true),
            },
            retry: Default::default(),
            dynamic_filters: None,
            require_all_task_terminals: false,
        },
        ids: IdSeed::new(1, 100),
        initial_now: MonotonicInstant::ORIGIN,
        observe_dev_root: false,
        observe_lifecycle_diagnostics: false,
    };
    let mut core = Core::new(start, novarocks_coordinator_rpc::pricing::price_task).unwrap();
    let (initial, failures) = drive(&mut core, AttemptInput::StartProtocol);
    assert!(failures.is_empty());
    let confirmation = initial
        .iter()
        .find_map(|effect| {
            let EffectBody::SendBatch { batch } = &effect.body else {
                return None;
            };
            let operation = batch.header().unwrap();
            Some(ExecutorFact::Operation(OperationObservation {
                generation: effect.id,
                reply_contract_violation: false,
                reply: OperationReply {
                    operation_id: operation.operation_id(),
                    kind: operation.kind(),
                    result: OperationReplyResult::Worker(OperationResult::Verdict {
                        outcome: OperationOutcome::Accepted,
                        detail: None,
                        acknowledgement: Some(AckPayload::NodeExecution(
                            NodeExecutionReceipt::new(node, NodeExecutionState::Active),
                        )),
                    }),
                },
            }))
        })
        .unwrap();
    let (confirmed, failures) = drive(&mut core, AttemptInput::Executor(confirmation));
    assert!(failures.is_empty());
    let (effect, request) = confirmed
        .into_iter()
        .find_map(|effect| {
            if let EffectBody::OpenSubscription(request) = effect.body {
                Some((effect.id, request))
            } else {
                None
            }
        })
        .expect("the acknowledged header opens one stream");
    (core, effect, request)
}

pub(super) fn drive(
    core: &mut Core,
    mut input: AttemptInput,
) -> (Vec<AttemptEffect>, Vec<AttemptFailure>) {
    let now = MonotonicInstant::ORIGIN;
    let mut effects = Vec::new();
    let mut failures = Vec::new();
    loop {
        core.apply(now, input).unwrap();
        let step = core.drive(now).unwrap();
        if let Some(Err(cause)) = step.round_result {
            failures.push(cause);
        }
        let ack = step.effects.iter().find_map(|effect| {
            let applied = match &effect.body {
                EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                    PublicationApplied::ProtocolBatch { published: true }
                }
                _ => return None,
            };
            Some(ExecutorFact::PublicationApplied {
                effect: effect.id,
                result: Ok(applied),
            })
        });
        effects.extend(step.effects);
        let Some(ack) = ack else {
            return (effects, failures);
        };
        input = AttemptInput::Executor(ack);
    }
}
