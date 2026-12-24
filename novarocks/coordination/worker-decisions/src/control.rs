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

//! Process decisions for directory misses and instance lifetime. A published
//! address bypasses this core. The request itself stays with the caller.
use crate::{
    node_execution::DomainRefusal,
    node_execution::{
        CoreError, NodeExecutionAcknowledgement, NodeExecutionReplyBody, RequestResult,
    },
    retention::{MonotonicInstant, RetentionOrigin},
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{
    AbortCause, NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationOutcome,
    QueryExecutionId, TaskIdentity,
};
use novarocks_execution_types::{
    ContentFingerprint, CreationHeaderIdentity, CredentialDomainId, CredentialEpoch,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Instance {
    pub node: NodeExecutionRef,
    pub id: NonZeroU64,
}

#[derive(Clone, Copy, Debug)]
pub enum Request {
    Header,
    Create(TaskIdentity),
    Abort(AbortCause),
    Release,
}

#[derive(Clone, Copy, Debug)]
pub enum Report {
    HeaderDecided,
    WriterFailed,
    ResourcesRetired,
    RetentionExpired,
}

#[derive(Clone, Copy, Debug)]
pub enum Input {
    Miss {
        node: NodeExecutionRef,
        deadline: MonotonicInstant,
        request: Request,
    },
    Report(Instance, Report),
    Fence(CoordinatorProcessId),
    Drain,
    IngressClosed,
    Tick,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Effect {
    Establish(Instance),
    Forward(Instance),
    Reply(ControlReplyBody),
    Invalidate(Instance),
    Remove(Instance),
    OwnerFenced(Instance),
    PublishDrain,
    Drain(Instance),
    IngressClosed(Instance),
}

#[derive(Default)]
struct Hosted {
    header_decided: bool,
    resources_retired: bool,
    retention_expired: bool,
    failed: bool,
}

enum Record {
    EarlyAbort { cause: AbortCause },
    Hosted(Instance, Hosted),
}

struct Entry {
    node: NodeExecutionRef,
    record: Record,
}

pub struct ControlCore {
    worker: WorkerProcessId,
    info_max_age: Duration,
    now: MonotonicInstant,
    next_instance: Option<NonZeroU64>,
    entries: BTreeMap<QueryExecutionId, Entry>,
    early_deadlines: BTreeSet<(MonotonicInstant, QueryExecutionId)>,
    fenced: BTreeSet<CoordinatorProcessId>,
    draining: bool,
    ingress_closed: bool,
}

impl ControlCore {
    pub fn new(
        worker: WorkerProcessId,
        info_max_age: Duration,
        now: MonotonicInstant,
    ) -> Result<Self, CoreError> {
        if info_max_age.is_zero() {
            return Err(CoreError::InvalidConfiguration);
        }
        Ok(Self {
            worker,
            info_max_age,
            now,
            next_instance: Some(NonZeroU64::MIN),
            entries: BTreeMap::new(),
            early_deadlines: BTreeSet::new(),
            fenced: BTreeSet::new(),
            draining: false,
            ingress_closed: false,
        })
    }

    /// Estimate only the inline key and value bytes. Excludes backing
    /// allocations and allocator overhead.
    pub fn inventory(&self) -> crate::control::ControlRetentionInventory {
        let metadata_bytes_estimate = self
            .entries
            .len()
            .checked_mul(size_of::<(QueryExecutionId, Entry)>())
            .and_then(|bytes| {
                bytes.checked_add(
                    self.fenced
                        .len()
                        .checked_mul(size_of::<CoordinatorProcessId>())?,
                )
            });
        crate::control::ControlRetentionInventory {
            directory_records: self.entries.len(),
            coordinator_fences: self.fenced.len(),
            metadata_bytes_estimate,
        }
    }

    pub fn next_due(&self) -> Option<MonotonicInstant> {
        self.early_deadlines.first().map(|(at, _)| *at)
    }

    pub fn handle(
        &mut self,
        now: MonotonicInstant,
        input: Input,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if now < self.now {
            return Err(CoreError::TimeRegressed);
        }
        self.now = now;
        while self.next_due().is_some_and(|due| due <= now) {
            let (_, query) = self.early_deadlines.pop_first().expect("due early abort");
            self.entries.remove(&query);
        }
        match input {
            Input::Miss {
                node,
                deadline,
                request,
            } => {
                effects.push(self.route(node, deadline, request)?);
            }
            Input::Report(instance, report) => {
                let query = instance.node.query_execution_id();
                // A late notification cannot change a replacement incarnation.
                if let Some(Entry {
                    record: Record::Hosted(current, state),
                    ..
                }) = self.entries.get_mut(&query)
                    && *current == instance
                {
                    match report {
                        Report::HeaderDecided => state.header_decided = true,
                        Report::WriterFailed => {
                            if !state.failed {
                                state.failed = true;
                                effects.push(Effect::Invalidate(instance));
                            }
                        }
                        Report::ResourcesRetired => state.resources_retired = true,
                        Report::RetentionExpired => state.retention_expired = true,
                    }
                    if state.can_remove(self.ingress_closed) {
                        self.entries.remove(&query);
                        effects.push(Effect::Remove(instance));
                    }
                }
            }
            Input::Fence(owner) => {
                if self.fenced.insert(owner) {
                    for entry in self.entries.values() {
                        if let Record::Hosted(instance, _) = entry.record
                            && instance.node.coordinator_process_id() == owner
                        {
                            effects.push(Effect::OwnerFenced(instance));
                        }
                    }
                }
            }
            Input::Drain => {
                if !self.draining {
                    self.draining = true;
                    effects.push(Effect::PublishDrain);
                    for entry in self.entries.values() {
                        if let Record::Hosted(instance, _) = entry.record {
                            effects.push(Effect::Drain(instance));
                        }
                    }
                }
            }
            Input::IngressClosed => {
                if !self.draining {
                    return Err(CoreError::IllegalFact);
                }
                if !self.ingress_closed {
                    self.ingress_closed = true;
                    self.early_deadlines.clear();
                    self.entries.retain(|_, entry| {
                        let Record::Hosted(instance, state) = &entry.record else {
                            return false;
                        };
                        effects.push(Effect::IngressClosed(*instance));
                        if state.can_remove(true) {
                            effects.push(Effect::Remove(*instance));
                            return false;
                        }
                        true
                    });
                }
            }
            Input::Tick => {}
        }
        Ok(())
    }

    fn route(
        &mut self,
        node: NodeExecutionRef,
        deadline: MonotonicInstant,
        request: Request,
    ) -> Result<Effect, CoreError> {
        use OperationOutcome::{
            Gone, IdentityMismatch, NodeExecutionNotEstablished, NodeExecutionTerminalReceipt,
            OperationTimedOut,
        };
        let query = node.query_execution_id();
        let entry = self.entries.get(&query);
        let answer = |outcome| {
            let result = RequestResult::Outcome(outcome);
            Effect::Reply(if matches!(request, Request::Create(_)) {
                ControlReplyBody::CreateNodeExecution(Arc::new(NodeExecutionReplyBody::Verdict(
                    result,
                )))
            } else {
                ControlReplyBody::Verdict(result)
            })
        };
        if node.worker_process_id() != self.worker
            || entry.is_some_and(|entry| entry.node != node)
            || matches!(request, Request::Create(task) if task.verify_node_execution(node).is_err())
        {
            return Ok(answer(IdentityMismatch));
        }
        if self.fenced.contains(&node.coordinator_process_id())
            || self.ingress_closed
            || (self.draining && matches!(request, Request::Header))
        {
            return Ok(answer(Gone));
        }
        // A caller may have missed just before publication. The same instance
        // decides a replay, including late requests and a retained close.
        if let Some(Entry {
            record: Record::Hosted(instance, _),
            ..
        }) = entry
        {
            return Ok(Effect::Forward(*instance));
        }
        if self.now >= deadline {
            return Ok(answer(OperationTimedOut));
        }
        let early_ack = |cause, outcome| {
            Effect::Reply(ControlReplyBody::NodeExecution(
                NodeExecutionAcknowledgement {
                    outcome,
                    receipt: Arc::new(
                        NodeExecutionReceipt::new(node, NodeExecutionState::TerminalRetained)
                            .with_termination_cause(Some(cause)),
                    ),
                },
            ))
        };
        if let Some(Entry {
            record: Record::EarlyAbort { cause, .. },
            ..
        }) = entry
        {
            return Ok(if matches!(request, Request::Create(_)) {
                answer(NodeExecutionTerminalReceipt)
            } else {
                early_ack(*cause, NodeExecutionTerminalReceipt)
            });
        }
        match request {
            Request::Create(_) | Request::Release => Ok(answer(NodeExecutionNotEstablished)),
            Request::Abort(cause) => {
                let origin = RetentionOrigin::new(self.now, self.info_max_age);
                self.early_deadlines.insert((origin.expires_at(), query));
                self.entries.insert(
                    query,
                    Entry {
                        node,
                        record: Record::EarlyAbort { cause },
                    },
                );
                Ok(early_ack(cause, OperationOutcome::Accepted))
            }
            Request::Header => {
                let id = self.next_instance.ok_or(CoreError::VersionExhausted)?;
                self.next_instance = id.checked_add(1);
                let instance = Instance { node, id };
                self.entries.insert(
                    query,
                    Entry {
                        node,
                        record: Record::Hosted(instance, Hosted::default()),
                    },
                );
                Ok(Effect::Establish(instance))
            }
        }
    }
}

impl Hosted {
    fn can_remove(&self, ingress_closed: bool) -> bool {
        self.header_decided && self.resources_retired && (self.retention_expired || ingress_closed)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderFacts {
    pub catalog: ContentFingerprint,
    pub shared_filter: ContentFingerprint,
    pub query_options: ContentFingerprint,
    pub identity: ContentFingerprint,
    pub credential_domain_id: CredentialDomainId,
    pub credential_epoch: CredentialEpoch,
}
impl From<CreationHeaderIdentity> for HeaderFacts {
    fn from(identity: CreationHeaderIdentity) -> Self {
        Self {
            catalog: identity.catalog_binding(),
            shared_filter: identity.initial_runtime_filter(),
            query_options: identity.query_options(),
            identity: identity.identity(),
            credential_domain_id: identity.credential_domain_id(),
            credential_epoch: identity.credential_epoch(),
        }
    }
}

/// The immutable neutral decision travels with its exact request token. A
/// host must not reconstruct a receipt or a typed failure from an operation
/// cache after another request with that operation has already been decided.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlReplyBody {
    CreateNodeExecution(Arc<NodeExecutionReplyBody>),
    NodeExecution(NodeExecutionAcknowledgement),
    Domain(DomainRefusal),
    Verdict(RequestResult),
}
impl ControlReplyBody {
    pub fn matches(&self, result: RequestResult) -> bool {
        self.result() == result
    }
    fn result(&self) -> RequestResult {
        match self {
            Self::CreateNodeExecution(body) => body.result(),
            Self::NodeExecution(ack) => RequestResult::Outcome(ack.outcome),
            Self::Domain(refusal) => RequestResult::Outcome(refusal.outcome.outcome()),
            Self::Verdict(result) => *result,
        }
    }
}
/// Inline Control metadata estimate. Nested waiters, shared reply bodies,
/// tree nodes and allocator overhead remain unmeasured, not defaulted to zero.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ControlRetentionInventory {
    pub directory_records: usize,
    pub coordinator_fences: usize,
    pub metadata_bytes_estimate: Option<usize>,
}
