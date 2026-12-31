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

//! Exercise private request binding, send progress and failure projection.

use super::*;
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use crate::task_execution::tests::start;
use novarocks_attempt::{
    AttemptCore, AttemptStep, Core,
    effect::{DispatchBatch, EffectBody, OperationIntent as ProtocolIntent, Publication},
    input::{AttemptInput, ExecutorFact, PublicationApplied},
    start::{AttemptStart, FrozenCreation, FrozenTask, FrozenTaskGraph, PayloadRef},
};
use novarocks_coordination::closing::ClosingRoster;
use novarocks_coordination::header::CreationHeaderMaterialPreparation;
use novarocks_coordination::intent::{AckPayload, OperationAcknowledgement};
use novarocks_coordination::send::{
    FrozenSendRequests, PreparedSendBatch, SendPayloads, job::SendJob, report,
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, MonotonicClock, MonotonicInstant,
};
use novarocks_coordinator_rpc::creation_header::AttemptCreationHeaderFacts;
use novarocks_coordinator_rpc::transport::Client;
use novarocks_execution_types::{
    MaxWait, NodeExecutionRef, OperationEnvelope, OperationKind, OperationWaitCaps,
};
use report::{SendFailures, SendOutcome, SendReport, SendState};
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};
use tokio::sync::mpsc;

mod binding;
mod creation_header;
mod outcome;
mod withdrawal;

fn positive(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

pub(crate) fn action(n: u64) -> AttemptActionId {
    AttemptActionId::new(positive(n))
}

pub(crate) fn env(
    peer: &Loopback,
    node: NodeExecutionRef,
    runtime: &CoordinatorDataRuntime,
) -> SendEnv {
    SendEnv {
        client: Client::for_backend(
            peer.descriptor(node.worker_process_id()),
            runtime.calls.clone(),
        ),
        apply: runtime.apply_send_port().clone(),
        transport: runtime.transport_budget(),
        clock: Arc::new(crate::task_execution::clock::ProcessMonotonicClock::new()),
    }
}

pub(crate) fn bind(
    batch: PreparedSendBatch,
    roster: &mut ClosingRoster,
    env: SendEnv,
) -> (
    SendState,
    SendJob<SendEnv>,
    mpsc::UnboundedReceiver<SendReport>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (state, job) = SendJob::new(batch, roster, env, move |report| tx.send(report).unwrap());
    (state, job, rx)
}

pub(crate) fn roster(node: NodeExecutionRef, clock: Arc<dyn MonotonicClock>) -> ClosingRoster {
    ClosingRoster::freeze(
        [node],
        Duration::from_secs(20),
        Default::default(),
        OperationWaitCaps::DEFAULT,
        clock,
    )
}

pub(crate) fn batch(operations: Vec<ProtocolIntent>) -> DispatchBatch {
    let first = &operations[0];
    DispatchBatch {
        backend: first.worker_process_id(),
        lane: first.lane(),
        control_progress: first.requires_control_progress(),
        operations: operations.into_boxed_slice(),
        deadline: MonotonicInstant::from_origin(Duration::from_secs(20)),
    }
}

// Start a real attempt on the same priced task and header material that
// the job will later bind. Nothing has been encoded by the transport yet.
pub(crate) fn creation() -> (
    Core,
    AttemptActionId,
    DispatchBatch,
    FrozenSendRequests,
    SendPayloads,
) {
    use crate::task_execution::creation::tests::original_creation_seed;
    use novarocks_coordination::creation::PricedTaskCreation;
    let mut start = start();
    let seed = original_creation_seed();
    let task = seed.identity();
    let node = seed.node_execution();
    let payload = PayloadRef(positive(1));
    let (size, seed) = PricedTaskCreation::quote(
        seed,
        payload,
        MaxWait::default_for(OperationKind::CreateTask),
    )
    .unwrap();
    let (headers, material) = header_material(node);
    start.plan.headers = headers;
    start.activation.identity =
        AttemptActivationIdentity::from_parts(92, task.query_execution_id(), 1);
    start.plan.graph = FrozenTaskGraph {
        root: task,
        tasks: [(
            task.task_id(),
            FrozenTask {
                identity: task,
                node_execution: node,
                fragment_id: 1,
                split_plan_nodes: Box::new([]),
                creation: size,
            },
        )]
        .into(),
        stages: [(task.stage_id(), Box::<[_]>::from([task]))].into(),
        edges: Default::default(),
    };
    let (core, step) = boot(start);
    let (effect, batch) = step
        .effects
        .into_iter()
        .find_map(|effect| match effect.body {
            EffectBody::SendBatch { batch } => Some((effect.id, batch)),
            _ => None,
        })
        .unwrap();
    (
        core,
        effect,
        batch,
        material,
        SendPayloads::new([(payload, seed)].into()),
    )
}

pub(crate) fn boot(start: AttemptStart) -> (Core, AttemptStep) {
    let mut core = Core::new(start, novarocks_coordinator_rpc::pricing::price_task).unwrap();
    let now = MonotonicInstant::ORIGIN;
    core.apply(now, AttemptInput::StartProtocol).unwrap();
    let initial = core.drive(now).unwrap();
    assert!(
        !initial
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    let effect = initial
        .effects
        .iter()
        .find(|e| matches!(e.body, EffectBody::Publish(Publication::ProtocolBatch(_))))
        .unwrap()
        .id;
    core.apply(
        now,
        AttemptInput::Executor(ExecutorFact::PublicationApplied {
            effect,
            result: Ok(PublicationApplied::ProtocolBatch { published: true }),
        }),
    )
    .unwrap();
    let step = core.drive(now).unwrap();
    (core, step)
}

pub(crate) async fn shutdown(peer: &mut Loopback, runtime: &mut CoordinatorDataRuntime) {
    let end = std::time::Instant::now() + Duration::from_secs(5);
    runtime.drain_original_apply_until(end).await.unwrap();
    runtime.drain_original_rpc_until(end).await.unwrap();
    assert!(peer.settle().await);
}

pub(crate) fn closing_ack(
    target: NodeExecutionRef,
    operation: novarocks_execution_types::TaskOperationId,
    generation: AttemptActionId,
    end: MonotonicInstant,
    roster: &mut ClosingRoster,
    emit: impl Fn(SendReport) + Send + Sync + 'static,
) -> (SendState, Box<dyn FnOnce()>) {
    use novarocks_coordination::closing::CleanupRequest;
    use novarocks_execution_types::{
        AbortCause, AbortNodeExecution, NodeExecutionReceipt, NodeExecutionState, OperationOutcome,
    };
    let request = CleanupRequest::Abort(AbortNodeExecution::new(
        operation,
        target,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
    ));
    let batch = PreparedSendBatch::cleanup(request, generation, end);
    let record = roster.bind_close(request, end, generation);
    let state = SendState::new(&batch, Arc::default(), Some(record.clone()));
    let mut reporter = report::Reporter::new(generation, Some(record), emit);
    reporter.begin();
    (
        state,
        Box::new(move || {
            reporter.result(SendOutcome::Operation {
                acknowledgement: OperationAcknowledgement::worker_receipt(
                    operation,
                    OperationKind::AbortNodeExecution,
                    OperationOutcome::Accepted,
                    AckPayload::NodeExecution(
                        NodeExecutionReceipt::new(target, NodeExecutionState::Aborting)
                            .with_termination_cause(Some(AbortCause::QueryFailed)),
                    ),
                ),
                violation: false,
            })
        }),
    )
}

pub(crate) fn record_header(roster: &mut ClosingRoster, node: NodeExecutionRef) {
    roster.dispatch_header(node);
}

fn header_material(
    node: NodeExecutionRef,
) -> (
    BTreeMap<NodeExecutionRef, novarocks_attempt::start::FrozenHeader>,
    FrozenSendRequests,
) {
    let source = AttemptCreationHeaderFacts::freeze(
        Default::default(),
        [(node.worker_process_id(), Default::default())],
        Default::default(),
    )
    .unwrap();
    let mut header =
        CreationHeaderMaterialPreparation::new(novarocks_coordinator_rpc::pricing::price_header);
    header
        .freeze(
            &source,
            [node],
            MaxWait::default_for(OperationKind::CreationHeader),
        )
        .unwrap();
    let (headers, material) = header.take_material(&mut positive(2)).unwrap();
    (
        headers,
        FrozenSendRequests::with_creation_header(Arc::new(material)),
    )
}
