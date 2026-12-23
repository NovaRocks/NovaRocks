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

//! Frozen Abort choices and actual dispatch history survive loss of the writer.

use super::CloseRecord;
use novarocks_attempt::{config::TaskUpdateRetryPolicy, port_projection::AbortReceiptFact};
use novarocks_coordination_types::{AttemptActionId, MonotonicClock, MonotonicInstant};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef, OperationEnvelope, OperationKind,
    OperationWaitCaps, ReleaseNodeExecution, TaskOperationId,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug)]
pub(crate) enum CleanupRequest {
    Abort(AbortNodeExecution),
    Release(ReleaseNodeExecution),
}

impl CleanupRequest {
    pub(crate) fn node_execution(self) -> NodeExecutionRef {
        match self {
            Self::Abort(r) => r.node_execution(),
            Self::Release(r) => r.node_execution(),
        }
    }

    pub(crate) fn envelope(self) -> OperationEnvelope {
        match self {
            Self::Abort(r) => r.envelope(),
            Self::Release(r) => r.envelope(),
        }
    }
}

struct Member {
    abort: AbortNodeExecution,
    dispatched: bool,
    selected: Option<NodeCleanup>,
}

pub(crate) struct NodeCleanup {
    pub(crate) request: CleanupRequest,
    pub(super) record: Arc<CloseRecord>,
    pub(super) generation: u64,
    pub(super) retry: TaskUpdateRetryPolicy,
}

pub(crate) struct ClosingRoster {
    members: BTreeMap<NodeExecutionRef, Member>,
    budget: Duration,
    retry: TaskUpdateRetryPolicy,
    clock: Arc<dyn MonotonicClock>,
    cutoff: Option<MonotonicInstant>,
}

impl ClosingRoster {
    pub(crate) fn freeze(
        nodes: impl IntoIterator<Item = NodeExecutionRef>,
        budget: Duration,
        retry: TaskUpdateRetryPolicy,
        caps: OperationWaitCaps,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        let mut members = BTreeMap::new();
        for node in nodes {
            let id = TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid TaskOperationId");
            let abort = AbortNodeExecution::new(id, node, AbortCause::QueryFailed)
                .with_max_wait(caps.for_kind(OperationKind::AbortNodeExecution));
            let member = Member {
                abort,
                dispatched: false,
                selected: None,
            };
            assert!(
                members.insert(node, member).is_none(),
                "duplicate frozen node"
            );
        }
        Self {
            members,
            budget,
            retry,
            clock,
            cutoff: None,
        }
    }

    pub(in crate::task_execution) fn dispatch_header(&mut self, node: NodeExecutionRef) {
        self.members
            .get_mut(&node)
            .expect("frozen header target")
            .dispatched = true;
    }

    pub(in crate::task_execution) fn bind_close(
        &mut self,
        request: CleanupRequest,
        deadline: MonotonicInstant,
        generation: AttemptActionId,
    ) -> Arc<CloseRecord> {
        let node = request.node_execution();
        let member = self.members.get_mut(&node).expect("frozen close target");
        let deadline = self.cutoff.map_or(deadline, |end| deadline.min(end));
        let selected = member.selected.get_or_insert_with(|| NodeCleanup {
            request,
            record: Arc::new(CloseRecord::new(node, deadline, self.clock.clone())),
            retry: self.retry,
            generation: 0,
        });
        // Independent attempts at early Abort and logical cancellation may
        // both be in flight. A selected Release remains exclusive.
        if matches!(selected.request, CleanupRequest::Release(_)) {
            assert_eq!(
                selected.request.envelope().operation_id(),
                request.envelope().operation_id()
            );
        } else {
            selected.request = request;
        }
        selected.record.shorten(deadline);
        selected.record.register(generation);
        selected.generation = generation.get();
        selected.record.clone()
    }

    /// Called when RecordTerminalCut is emitted, even before the first close.
    pub(crate) fn tighten(&mut self, end: MonotonicInstant) {
        if self.cutoff.is_some_and(|cut| cut <= end) {
            return;
        }
        self.cutoff = Some(end);
        for row in self.members.values().filter_map(|m| m.selected.as_ref()) {
            row.record.shorten(end);
        }
    }

    /// Visit every due node before the writer snapshots the additional queue prefix.
    pub(crate) fn collect_due(&self, now: MonotonicInstant) -> bool {
        let mut due = false;
        for row in self.members.values().filter_map(|m| m.selected.as_ref()) {
            due |= row.record.collect_due(now);
        }
        due
    }

    pub(crate) fn abort_receipt(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        generation: AttemptActionId,
    ) -> Option<AbortReceiptFact> {
        self.members
            .get(&node)?
            .selected
            .as_ref()?
            .record
            .abort_receipt(operation, generation)
    }

    pub(crate) fn transfer(self) -> Vec<NodeCleanup> {
        let fallback = self.clock.now().saturating_add(self.budget);
        let end = self.cutoff.map_or(fallback, |cut| cut.min(fallback));
        self.members
            .into_iter()
            .filter_map(|(node, member)| {
                if let Some(selected) = member.selected {
                    return selected.record.confirmed().is_none().then_some(selected);
                }
                member.dispatched.then(|| NodeCleanup {
                    request: CleanupRequest::Abort(member.abort),
                    record: Arc::new(CloseRecord::new(node, end, self.clock.clone())),
                    generation: 0,
                    retry: self.retry,
                })
            })
            .collect()
    }
}
