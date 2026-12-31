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

//! Node records and supervised replay use the same injected timeline.
//! No application host or asynchronous transport is required for these races.

use super::*;
use crate::intent::{AckPayload, OperationAcknowledgement};
use novarocks_coordination_types::OperationDispatchResult;
use novarocks_coordination_types::{
    AttemptActionId, MonotonicClock, MonotonicInstant, logical_port::WorkerClosure,
};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, NodeExecutionReceipt, NodeExecutionRef,
    NodeExecutionState, OperationKind, OperationOutcome, OperationWaitCaps, QueryExecutionId,
    QueryId, ReleaseNodeExecution, testkit::task_operation_id,
};
use std::{future::ready, num::NonZeroU64, sync::Arc, time::Duration};
use tokio::time::Instant;

mod resend;
mod roster;

#[derive(Debug)]
struct Clock(Instant);

impl MonotonicClock for Clock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(self.0.elapsed())
    }
}

fn action(n: u64) -> AttemptActionId {
    AttemptActionId::new(NonZeroU64::new(n).unwrap())
}

fn ms(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(n))
}

fn node() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(11, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn sibling(node: NodeExecutionRef) -> NodeExecutionRef {
    NodeExecutionRef::new(
        node.query_execution_id(),
        node.coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn freeze(nodes: impl IntoIterator<Item = NodeExecutionRef>, budget: u64) -> ClosingRoster {
    ClosingRoster::freeze(
        nodes,
        Duration::from_millis(budget),
        Default::default(),
        OperationWaitCaps::DEFAULT,
        Arc::new(Clock(Instant::now())),
    )
}
fn release(node: NodeExecutionRef) -> CleanupRequest {
    CleanupRequest::Release(ReleaseNodeExecution::new(
        task_operation_id(),
        node,
        novarocks_execution_types::testkit::protocol_retention(),
    ))
}
fn abort(node: NodeExecutionRef) -> CleanupRequest {
    CleanupRequest::Abort(AbortNodeExecution::new(
        task_operation_id(),
        node,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
    ))
}
fn report(record: &CloseRecord, generation: AttemptActionId) -> Delivery {
    let mut result = None;
    record.publish(generation, |delivery| result = Some(delivery));
    result.unwrap()
}
fn acknowledgement(
    request: CleanupRequest,
    node: NodeExecutionRef,
    outcome: OperationOutcome,
    state: NodeExecutionState,
) -> OperationAcknowledgement {
    OperationAcknowledgement::worker_receipt(
        request.envelope().operation_id(),
        request.envelope().kind(),
        outcome,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(node, state)),
    )
}
fn settle(
    record: &CloseRecord,
    generation: AttemptActionId,
    request: CleanupRequest,
    ack: &OperationAcknowledgement,
    delivery: Delivery,
) -> bool {
    record.settle(generation, Some(delivery), disposition(request, ack, false))
}
