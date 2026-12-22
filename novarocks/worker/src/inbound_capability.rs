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

//! Worker-owned admission authority for task exchange destinations.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::{
    ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeSource, ExchangeStreamClose,
    ExchangeStreamIdentity, FragmentNodeId, NodeExecutionRef, TaskDescriptor, TaskIdentity,
};

use crate::HostRejection;

const CAPABILITY_LOCK: &str = "task inbound capability lock";

#[cfg(test)]
thread_local! {
    static STREAM_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Refusals protect exact protocol identities and receiver-authored facts.
#[derive(Debug)]
enum InboundCapabilityFailure {
    InvalidCloseFacts { task: TaskIdentity },
    ConflictingCloseFacts { task: TaskIdentity },
    NodeExecutionClosed { task: TaskIdentity },
    AlreadyClosed { task: TaskIdentity },
    AlreadyInstalled { task: TaskIdentity },
}
impl std::fmt::Display for InboundCapabilityFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidCloseFacts { task } => write!(
                f,
                "task {task} normal-close facts do not cover its exact frozen streams and delivery obligations"
            ),
            Self::ConflictingCloseFacts { task } => write!(
                f,
                "task {task} normal-close facts conflict with its retained original record"
            ),
            Self::NodeExecutionClosed { task } => write!(
                f,
                "task {task} cannot install inbound capability after its node execution closed"
            ),
            Self::AlreadyClosed { task } => {
                write!(f, "task {task} already closed its inbound capability")
            }
            Self::AlreadyInstalled { task } => {
                write!(f, "task {task} already installed its inbound capability")
            }
        }
    }
}
impl std::error::Error for InboundCapabilityFailure {}
impl novarocks_execution_types::failure::FailureProjection for InboundCapabilityFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        match self {
            Self::InvalidCloseFacts { .. } | Self::ConflictingCloseFacts { .. } => {
                FailureFact::new(FailureClass::Invariant, R::InboundCloseContract.reason())
            }
            Self::NodeExecutionClosed { .. } => {
                FailureFact::stop_observation(R::InboundNodeExecutionClosed.reason())
            }
            Self::AlreadyClosed { .. } => {
                FailureFact::stop_observation(R::InboundKeyClosed.reason())
            }
            Self::AlreadyInstalled { .. } => {
                FailureFact::new(FailureClass::Invariant, R::InboundKeyClaimed.reason())
            }
        }
    }
}
fn capability_rejection(source: InboundCapabilityFailure) -> HostRejection {
    let detail = novarocks_execution_types::SafeDetail::truncating_display(&source);
    HostRejection::from_domain_with_detail(
        novarocks_execution_types::TaskFailureCategory::Protocol,
        source,
        detail,
    )
}

/// Resolve the original destination before consulting its frozen roster.
#[derive(Debug, Default)]
struct TaskInboundCapabilityState {
    installed: HashMap<TaskIdentity, Arc<TaskDescriptor>>,
    /// A receiver-local gate keeps normal retirement ordered with in-flight
    /// delivery without serializing decode on unrelated destinations.
    delivery_gates: HashMap<TaskIdentity, Arc<RwLock<()>>>,
    retained: HashMap<TaskIdentity, RetainedInboundRecord>,
    // Observation of these same owned records, updated at their actual map
    // mutations. This grants no capacity and never controls retention.
    retained_bytes_estimate: Option<usize>,
    normal_closed_executions: HashSet<QueryExecutionId>,
    /// A descriptor carries no coordinator process identity. The worker context
    /// owner admits at most one context per execution, so the execution is
    /// the complete key this data-plane owner must fence.
    closed_executions: HashSet<QueryExecutionId>,
    aborted_executions: HashSet<QueryExecutionId>,
}

#[derive(Debug)]
pub struct TaskInboundCapabilities {
    state: Mutex<TaskInboundCapabilityState>,
}

use novarocks_worker_decisions::inbound_cost::RetainedInboundRecord;

/// Exact record count and documented structural estimate, never actual heap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InboundRetentionSnapshot {
    pub records: usize,
    pub metadata_bytes_estimate: Option<usize>,
}
fn retained_inbound_bytes_estimate(record: &RetainedInboundRecord) -> Option<usize> {
    std::mem::size_of::<(TaskIdentity, RetainedInboundRecord)>()
        .checked_add(record.inbound.metadata_bytes_estimate()?)?
        .checked_add(record.closes.as_deref().map_or(0, std::mem::size_of_val))
}
impl TaskInboundCapabilityState {
    fn retain_failure_stop(&mut self, key: TaskIdentity) {
        let Some(descriptor) = self.installed.get(&key) else {
            return;
        };
        if descriptor.topology().inbound().is_empty() || self.retained.contains_key(&key) {
            return;
        }
        self.insert_retained(
            key,
            RetainedInboundRecord {
                inbound: Arc::clone(descriptor.topology().inbound_index()),
                closes: None,
            },
        );
    }

    fn detach_installed(&mut self, key: TaskIdentity) {
        if self.aborted_executions.contains(&key.query_execution_id()) {
            self.retain_failure_stop(key);
        }
        self.installed.remove(&key);
    }

    fn insert_retained(&mut self, key: TaskIdentity, record: RetainedInboundRecord) {
        let bytes = retained_inbound_bytes_estimate(&record);
        let previous = if self.retained.is_empty() {
            Some(0)
        } else {
            self.retained_bytes_estimate
        };
        let old = self.retained.insert(key, record);
        self.retained_bytes_estimate = previous.zip(bytes).and_then(|(n, added)| {
            n.checked_sub(match old.as_ref() {
                Some(record) => retained_inbound_bytes_estimate(record)?,
                None => 0,
            })?
            .checked_add(added)
        });
    }
    fn revoke_normal_close(&mut self, execution: QueryExecutionId) {
        let mut bytes = self.retained_bytes_estimate;
        for (task, record) in &mut self.retained {
            if task.query_execution_id() == execution
                && let Some(closes) = record.closes.take()
            {
                bytes = bytes
                    .and_then(|bytes| bytes.checked_sub(std::mem::size_of_val(closes.as_ref())));
            }
        }
        self.retained_bytes_estimate = bytes;
    }

    fn forget_retained(&mut self, execution: QueryExecutionId) {
        let mut removed = Some(0usize);
        self.retained.retain(|task, record| {
            if task.query_execution_id() != execution {
                return true;
            }
            removed = removed
                .zip(retained_inbound_bytes_estimate(record))
                .and_then(|(n, size)| n.checked_add(size));
            false
        });
        self.retained_bytes_estimate = if self.retained.is_empty() {
            Some(0)
        } else {
            self.retained_bytes_estimate
                .zip(removed)
                .and_then(|(n, gone)| n.checked_sub(gone))
        };
    }
}

/// An exact normal-close answer to a frozen sender of one input occurrence.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct NormalClosedInbound {
    // The close fact is the sole author of the exact stream endpoints.
    sender_count: u32,
    close: ExchangeStreamClose,
}

impl NormalClosedInbound {
    pub const fn close(self) -> ExchangeStreamClose {
        self.close
    }

    pub const fn destination(self) -> TaskIdentity {
        self.close.stream.destination()
    }
    pub const fn destination_node_id(self) -> FragmentNodeId {
        self.close.stream.destination_node()
    }
    pub const fn source(self) -> ExchangeSource {
        self.close.stream.source()
    }
    pub const fn sender_count(self) -> u32 {
        self.sender_count
    }
}

/// The task and frozen source an admitted frame belongs to.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct InboundFrameAdmission {
    destination: TaskIdentity,
    source: ExchangeSource,
    sender_count: u32,
}

impl InboundFrameAdmission {
    pub const fn sender_count(self) -> u32 {
        self.sender_count
    }
    pub const fn destination(self) -> TaskIdentity {
        self.destination
    }

    pub const fn source(self) -> ExchangeSource {
        self.source
    }
}

/// Why the worker cannot deliver to the original exchange destination.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InboundFrameClaim {
    NotHeld,
    NormallyClosed(NormalClosedInbound),
    FailureStopped { sender_count: u32 },
    Refused(String),
}

impl TaskInboundCapabilities {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(TaskInboundCapabilityState::default()),
        })
    }

    /// Original record inventory, sampled without waiting for the owner lock.
    /// Estimate coverage matches inbound_retention. Allocator overhead,
    /// map spare capacity and Context fences are unmeasured.
    pub fn try_inbound_retention_snapshot(&self) -> Option<InboundRetentionSnapshot> {
        let state = self.state.try_lock().ok()?;
        Some(InboundRetentionSnapshot {
            records: state.retained.len(),
            metadata_bytes_estimate: if state.retained.is_empty() {
                Some(0)
            } else {
                state.retained_bytes_estimate
            },
        })
    }

    /// Existing estimate API. This is neither allocation/RSS nor a heap bound.
    /// Metrics use the nonblocking typed snapshot and preserve unknown values.
    pub fn inbound_retention(&self) -> (usize, usize) {
        let state = self.state.lock().expect(CAPABILITY_LOCK);
        let bytes = state.retained.values().fold(0usize, |total, record| {
            total.saturating_add(retained_inbound_bytes_estimate(record).unwrap_or(usize::MAX))
        });
        (state.retained.len(), bytes)
    }

    /// Resolve the complete source/destination identity from frozen facts.
    /// The sender count is authored by the descriptor, never by a request.
    pub fn claim_stream(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<InboundFrameAdmission, InboundFrameClaim> {
        Self::claim_stream_locked(&self.state.lock().expect(CAPABILITY_LOCK), stream)
    }

    /// Synchronously deliver only while the exact stream remains installed.
    /// The existing receiver-local read fence orders this callback with normal
    /// retirement; the process capability lock is released before the callback.
    /// The callback must not perform network I/O or wait for external capacity.
    pub fn with_claimed_stream<T, E>(
        &self,
        stream: ExchangeStreamIdentity,
        claim: impl FnOnce(InboundFrameAdmission) -> Result<T, E>,
    ) -> Result<Result<T, E>, InboundFrameClaim> {
        let gate = self
            .state
            .lock()
            .expect(CAPABILITY_LOCK)
            .delivery_gates
            .get(&stream.destination())
            .cloned();
        let _delivery = gate
            .as_ref()
            .map(|gate| gate.read().expect("task inbound delivery gate"));
        let admission =
            Self::claim_stream_locked(&self.state.lock().expect(CAPABILITY_LOCK), stream)?;
        Ok(claim(admission))
    }

    fn claim_stream_locked(
        state: &TaskInboundCapabilityState,
        stream: ExchangeStreamIdentity,
    ) -> Result<InboundFrameAdmission, InboundFrameClaim> {
        let destination = stream.destination();
        let retained = state.retained.get(&destination);
        let inbound = if let Some(closed) = retained {
            &closed.inbound
        } else if let Some(descriptor) = state.installed.get(&destination) {
            descriptor.topology().inbound_index()
        } else {
            return Err(InboundFrameClaim::NotHeld);
        };
        #[cfg(test)]
        STREAM_LOOKUPS.with(|count| count.set(count.get() + 1));
        let (node, first_close) = inbound.find(stream.destination_node()).ok_or_else(|| {
            InboundFrameClaim::Refused("exchange stream destination node was not frozen".into())
        })?;
        #[cfg(test)]
        STREAM_LOOKUPS.with(|count| count.set(count.get() + 1));
        let source = node.source_by_task(stream.source().task());
        if source != Some(stream.source()) {
            return Err(InboundFrameClaim::Refused(
                "exchange stream source Task or ordinal was not frozen".into(),
            ));
        }
        let sender_count = node.expected_sender_count().get();
        if let Some(closed) = retained {
            return Err(Self::claim_retained(
                closed,
                stream,
                first_close,
                sender_count,
            ));
        }
        if state
            .aborted_executions
            .contains(&destination.query_execution_id())
        {
            return Err(InboundFrameClaim::FailureStopped { sender_count });
        }
        Ok(InboundFrameAdmission {
            destination,
            source: stream.source(),
            sender_count,
        })
    }

    fn claim_retained(
        closed: &RetainedInboundRecord,
        stream: ExchangeStreamIdentity,
        first_close: usize,
        sender_count: u32,
    ) -> InboundFrameClaim {
        let Some(closes) = &closed.closes else {
            return InboundFrameClaim::FailureStopped { sender_count };
        };
        let index = first_close + stream.source().sender_ordinal() as usize;
        #[cfg(test)]
        STREAM_LOOKUPS.with(|count| count.set(count.get() + 1));
        let Some(&close) = closes.get(index).filter(|close| close.stream == stream) else {
            return InboundFrameClaim::Refused(
                "normally closed input omits its exact source close fact".into(),
            );
        };
        InboundFrameClaim::NormallyClosed(NormalClosedInbound {
            close,
            sender_count,
        })
    }

    pub fn len(&self) -> usize {
        self.state.lock().expect(CAPABILITY_LOCK).installed.len()
    }

    pub fn retains_normal_close(&self, node_execution: NodeExecutionRef) -> bool {
        self.state
            .lock()
            .expect(CAPABILITY_LOCK)
            .normal_closed_executions
            .contains(&node_execution.query_execution_id())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn install(&self, descriptor: Arc<TaskDescriptor>) -> Result<(), HostRejection> {
        let key = descriptor.identity();
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        if state
            .closed_executions
            .contains(&descriptor.identity().query_execution_id())
        {
            return Err(capability_rejection(
                InboundCapabilityFailure::NodeExecutionClosed {
                    task: descriptor.identity(),
                },
            ));
        }
        if state.retained.contains_key(&key) {
            return Err(capability_rejection(
                InboundCapabilityFailure::AlreadyClosed { task: key },
            ));
        }
        if state.installed.contains_key(&key) {
            return Err(capability_rejection(
                InboundCapabilityFailure::AlreadyInstalled { task: key },
            ));
        }
        if !descriptor.topology().inbound().is_empty() {
            descriptor.topology().inbound_index().prepare();
            state.delivery_gates.insert(key, Arc::new(RwLock::new(())));
        }
        state.installed.insert(key, descriptor);
        Ok(())
    }

    /// Normal closure fences new receiver installation, while an already
    /// installed exact stream keeps its DATA permission until actual retirement.
    /// Only abort revokes that existing data-plane permission.
    pub fn close_node_execution(&self, node_execution: NodeExecutionRef) {
        self.state
            .lock()
            .expect(CAPABILITY_LOCK)
            .closed_executions
            .insert(node_execution.query_execution_id());
    }

    /// A positive fact from the original NodeExecution abort owner. It fences every
    /// inbound route of this exact execution, including late installation.
    /// Absence, normal close and receiver destruction provide no such proof.
    /// This is admission revocation, never a decoder or request exit receipt.
    pub fn node_execution_admission_aborted(&self, execution: QueryExecutionId) -> bool {
        self.state
            .lock()
            .expect(CAPABILITY_LOCK)
            .aborted_executions
            .contains(&execution)
    }

    pub fn abort_node_execution(&self, node_execution: NodeExecutionRef) {
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        let execution = node_execution.query_execution_id();
        state.closed_executions.insert(execution);
        state.aborted_executions.insert(execution);
        state.normal_closed_executions.remove(&execution);
        state.revoke_normal_close(execution);
    }

    /// Seal the installed route upon the original Task's accepted failure.
    /// Already admitted callbacks keep their read fence and may finish.
    pub fn stop_failed_task(&self, descriptor: &TaskDescriptor) {
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        let key = descriptor.identity();
        if state.installed.contains_key(&key) {
            state.retain_failure_stop(key);
        }
    }

    /// Observe the same Task's fenced route before disposing its receiver.
    pub fn task_route_failure_stopped(&self, descriptor: &TaskDescriptor) -> bool {
        self.state
            .lock()
            .expect(CAPABILITY_LOCK)
            .retained
            .get(&descriptor.identity())
            .is_some_and(|stopped| stopped.closes.is_none())
    }

    /// The original Context owner calls this only at its request horizon, or
    /// after process ingress has closed and every installed receiver exited.
    /// Hot execution retirement alone never forgets retained close facts.
    pub fn forget_node_execution(&self, node_execution: NodeExecutionRef) {
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        let execution = node_execution.query_execution_id();
        assert!(
            state
                .installed
                .values()
                .all(|descriptor| { descriptor.identity().query_execution_id() != execution }),
            "Context forgetting requires every original receiver to exit"
        );
        state.closed_executions.remove(&execution);
        state.aborted_executions.remove(&execution);
        state.normal_closed_executions.remove(&execution);
        state.forget_retained(execution);
        let live_keys: HashSet<_> = state
            .installed
            .keys()
            .chain(state.retained.keys())
            .copied()
            .collect();
        state
            .delivery_gates
            .retain(|key, _| live_keys.contains(key));
    }

    /// Withdraws only the named task, including during installation rollback.
    pub fn remove(&self, descriptor: &TaskDescriptor) {
        self.remove_with_capture(descriptor, || ());
    }

    /// Move the original receiver capture while the same delivery writer
    /// fence excludes every already-claimed synchronous push. `detach` may
    /// only move ownership/metadata; callbacks, source destruction and actual
    /// receiver cleanup belong to the supervised host after this returns.
    /// No capability-state lock is held while moving the original capture.
    pub fn remove_with_capture<T>(
        &self,
        descriptor: &TaskDescriptor,
        detach: impl FnOnce() -> T,
    ) -> T {
        let key = descriptor.identity();
        let gate = self
            .state
            .lock()
            .expect(CAPABILITY_LOCK)
            .delivery_gates
            .get(&key)
            .cloned();
        let _retirement = gate
            .as_ref()
            .map(|gate| gate.write().expect("task inbound delivery gate"));
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        if state.installed.contains_key(&key) {
            state.detach_installed(key);
            state.delivery_gates.remove(&key);
        }
        drop(state);
        let captured = detach();
        drop(_retirement);
        captured
    }

    /// Existing DemandDriven retirement adapter. It records explicit withdrawal,
    /// never consumption. This void adapter is transitional: the strict host
    /// composition must replace it with receiver-authored facts and the checked
    /// API below, with its pre-success validation, before MustDrain is enabled.
    pub fn close_normally(&self, descriptor: &TaskDescriptor, retire_receiver: impl FnOnce()) {
        let closes = descriptor
            .topology()
            .inbound()
            .iter()
            .flat_map(|node| {
                node.sources()
                    .iter()
                    .map(move |source| ExchangeStreamClose {
                        stream: ExchangeStreamIdentity::try_new(
                            *source,
                            descriptor.identity(),
                            node.node_id(),
                        )
                        .expect("frozen inbound stream identity"),
                        disposition: ExchangeCloseDisposition::Withdrawn,
                    })
            })
            .collect::<Vec<_>>();
        self.close_normally_record(descriptor, closes, retire_receiver)
            .expect("the same legacy normal-close author repeats its original withdrawal facts");
    }

    /// Retain actual receiver-authored facts, covering every frozen stream once.
    /// Validation refuses strict withdrawal before invoking retirement. This is
    /// not the pre-success Task hook: the host must install that separately and
    /// propagate this Result rather than discarding a strict close violation.
    pub fn close_normally_with_facts(
        &self,
        descriptor: &TaskDescriptor,
        mut closes: Vec<ExchangeStreamClose>,
        retire_receiver: impl FnOnce(),
    ) -> Result<(), HostRejection> {
        closes.sort_unstable_by_key(|close| close.stream);
        Self::validate_normal_close_facts(descriptor, &closes)?;
        self.close_normally_record(descriptor, closes, retire_receiver)
    }

    /// Check the receiver author's exact, canonical facts before publishing
    /// successful Task completion. This grants no route or close authority;
    /// the later writer-fenced close records the same exact facts.
    pub fn validate_normal_close_facts(
        descriptor: &TaskDescriptor,
        closes: &[ExchangeStreamClose],
    ) -> Result<(), HostRejection> {
        let invalid = || {
            capability_rejection(InboundCapabilityFailure::InvalidCloseFacts {
                task: descriptor.identity(),
            })
        };
        let expected = descriptor
            .topology()
            .inbound()
            .iter()
            .try_fold(0usize, |count, node| {
                count.checked_add(node.sources().len())
            })
            .ok_or_else(invalid)?;
        if closes.len() != expected {
            return Err(invalid());
        }
        if closes
            .windows(2)
            .any(|pair| pair[0].stream >= pair[1].stream)
        {
            return Err(invalid());
        }
        for node in descriptor.topology().inbound() {
            for source in node.sources() {
                let stream =
                    ExchangeStreamIdentity::try_new(*source, descriptor.identity(), node.node_id())
                        .map_err(|_| invalid())?;
                let index = closes
                    .binary_search_by_key(&stream, |close| close.stream)
                    .map_err(|_| invalid())?;
                if node.delivery() == ExchangeDeliveryRequirement::MustDrain
                    && !matches!(
                        closes[index].disposition,
                        ExchangeCloseDisposition::Consumed { .. }
                    )
                {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }

    /// Atomically replaces the installed capability while holding the existing
    /// delivery writer fence. A pending synchronous delivery rechecks its claim.
    fn close_normally_record(
        &self,
        descriptor: &TaskDescriptor,
        mut closes: Vec<ExchangeStreamClose>,
        retire_receiver: impl FnOnce(),
    ) -> Result<(), HostRejection> {
        let key = descriptor.identity();
        let inbound = descriptor.topology().inbound_index();
        closes.sort_by_cached_key(|close| {
            let (_, first_close) = inbound
                .find(close.stream.destination_node())
                .expect("a validated close names a frozen node");
            first_close + close.stream.source().sender_ordinal() as usize
        });
        let closes = closes.into_boxed_slice();
        let gate = self
            .state
            .lock()
            .expect(CAPABILITY_LOCK)
            .delivery_gates
            .get(&key)
            .cloned();
        let _retirement = gate
            .as_ref()
            .map(|gate| gate.write().expect("task inbound delivery gate"));
        {
            let state = self.state.lock().expect(CAPABILITY_LOCK);
            if state
                .installed
                .get(&key)
                .is_some_and(|held| held.topology().inbound_index() != inbound)
            {
                return Err(capability_rejection(
                    InboundCapabilityFailure::InvalidCloseFacts {
                        task: descriptor.identity(),
                    },
                ));
            }
            if let Some(original) = state.retained.get(&key)
                && (&original.inbound != inbound
                    || original
                        .closes
                        .as_deref()
                        .is_some_and(|previous| previous != closes.as_ref()))
            {
                return Err(capability_rejection(
                    InboundCapabilityFailure::ConflictingCloseFacts {
                        task: descriptor.identity(),
                    },
                ));
            }
        }
        // No further push can begin for this destination while the receiver
        // route is removed; a pending delivery rechecks the final verdict.
        retire_receiver();
        let mut state = self.state.lock().expect(CAPABILITY_LOCK);
        let held = state.installed.contains_key(&key);
        if held
            && !state
                .aborted_executions
                .contains(&descriptor.identity().query_execution_id())
            && !state.retained.contains_key(&key)
        {
            let original = state
                .installed
                .remove(&key)
                .expect("checked installed task");
            if !original.topology().inbound().is_empty() {
                state.insert_retained(
                    key,
                    RetainedInboundRecord {
                        inbound: Arc::clone(original.topology().inbound_index()),
                        closes: Some(closes),
                    },
                );
                state
                    .normal_closed_executions
                    .insert(descriptor.identity().query_execution_id());
            }
        } else if held {
            state.detach_installed(key);
        }
        drop(state);
        drop(_retirement);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
