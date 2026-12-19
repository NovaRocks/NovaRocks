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

//! These fixtures retain the source identities and dispatch generations owned by the core.

use super::*;
use crate::ids::IdSeed;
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
    let (graph, identity) = crate::test_support::frozen_graph_with_strict_input(false);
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
            coordination: crate::config::CoordinationBudgets::DEFAULT,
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
pub(super) fn boot(start: AttemptStart) -> (Core, AttemptStep) {
    let mut core = Core::new(start).unwrap();
    let step = core
        .handle(
            core.now,
            claim(core.sources.actor),
            AttemptInput::StartProtocol,
        )
        .unwrap();
    assert_eq!(
        step.selection,
        InputSelection::Prefer(core.sources.publication)
    );
    assert_eq!(step.effects.len(), 1);
    let step = core
        .handle(
            core.now,
            claim(core.sources.publication),
            AttemptInput::Executor(ExecutorFact::PublicationApplied {
                effect: step.effects[0].id,
                result: Ok(PublicationApplied::ProtocolBatch { published: true }),
            }),
        )
        .unwrap();
    (core, step)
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
pub(super) fn batches(step: &AttemptStep) -> impl Iterator<Item = (Action, &DispatchBatch)> {
    step.effects.iter().filter_map(|effect| {
        if let EffectBody::SendBatch { batch } = &effect.body {
            Some((effect.id, batch))
        } else {
            None
        }
    })
}
pub(super) fn submit(core: &mut Core, generation: Action, reply: OperationReply) -> AttemptStep {
    core.handle(
        core.now,
        claim(core.sources.backend_source),
        AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
            reply_contract_violation: false,
            generation,
            reply,
        })),
    )
    .unwrap()
}
