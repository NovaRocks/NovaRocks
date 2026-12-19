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

use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::{
    ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeSource, ExchangeStreamClose,
    ExchangeStreamIdentity, FragmentNodeId, NodeExecutionRef, TaskDescriptor, TaskIdentity,
};

use crate::{HostRejection, IngressRejection, authorize_inbound_frame};

const CAPABILITY_LOCK: &str = "task inbound capability lock";

#[cfg(test)]
thread_local! {
    static STREAM_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Refusals protect exact protocol identities and receiver-authored facts.
#[derive(Debug)]
enum InboundCapabilityFailure {
    InvalidCloseFacts {
        task: TaskIdentity,
    },
    ConflictingCloseFacts {
        task: TaskIdentity,
    },
    NodeExecutionClosed {
        task: TaskIdentity,
    },
    KeyClosed {
        task: TaskIdentity,
        key: UniqueId,
        holder: TaskIdentity,
    },
    KeyClaimed {
        task: TaskIdentity,
        key: UniqueId,
        holder: TaskIdentity,
    },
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
            Self::KeyClosed { task, key, .. } => write!(
                f,
                "task {task} cannot reuse a normally closed kernel key {key}"
            ),
            Self::KeyClaimed { task, key, holder } => write!(
                f,
                "task {task} cannot claim kernel key {key}, which task {holder} already holds"
            ),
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
            Self::KeyClosed { task, holder, .. } => {
                if task == holder {
                    FailureFact::stop_observation(R::InboundKeyClosed.reason())
                } else {
                    FailureFact::new(FailureClass::Invariant, R::InboundForeignClosedKey.reason())
                }
            }
            Self::KeyClaimed { .. } => {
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

/// Which task, if any, may receive one inbound exchange frame.
///
/// A descriptor already freezes its complete inbound topology, so the answer
/// is a single lookup on the kernel key the frame carries, followed by the
/// descriptor's own authorization. Installation is exclusive on that key:
/// two live tasks sharing one key would make a frame ambiguous.
#[derive(Debug, Default)]
struct TaskInboundCapabilityState {
    installed: HashMap<UniqueId, Arc<TaskDescriptor>>,
    /// A receiver-local gate keeps normal retirement ordered with in-flight
    /// delivery without serializing decode on unrelated destinations.
    delivery_gates: HashMap<UniqueId, Arc<RwLock<()>>>,
    retained: HashMap<UniqueId, RetainedInboundRecord>,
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
    std::mem::size_of::<RetainedInboundRecord>()
        .checked_add(record.inbound.metadata_bytes_estimate()?)?
        .checked_add(record.closes.as_deref().map_or(0, std::mem::size_of_val))
}
impl TaskInboundCapabilityState {
    fn retain_failure_stop(&mut self, key: UniqueId) {
        let Some(descriptor) = self.installed.get(&key) else {
            return;
        };
        if descriptor.topology().inbound().is_empty() || self.retained.contains_key(&key) {
            return;
        }
        self.insert_retained(
            key,
            RetainedInboundRecord {
                destination: descriptor.identity(),
                inbound: Arc::clone(descriptor.topology().inbound_index()),
                closes: None,
            },
        );
    }

    fn detach_installed(&mut self, key: UniqueId) {
        if self
            .aborted_executions
            .contains(&self.installed[&key].identity().query_execution_id())
        {
            self.retain_failure_stop(key);
        }
        self.installed.remove(&key);
    }

    fn insert_retained(&mut self, key: UniqueId, record: RetainedInboundRecord) {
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
        for record in self.retained.values_mut() {
            if record.destination.query_execution_id() == execution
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
        self.retained.retain(|_, record| {
            if record.destination.query_execution_id() != execution {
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
    pub const fn destination_kernel_key(self) -> UniqueId {
        self.close.stream.destination_task_key()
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

/// The worker's ownership verdict for an inbound exchange destination.
///
/// `NotHeld` is intentionally distinct from `Refused`: another independent
/// destination owner may hold the same kernel key in a composed data plane.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InboundFrameClaim {
    NotHeld,
    Authorized,
    NormallyClosed(NormalClosedInbound),
    FailureStopped { sender_count: u32 },
    Refused(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InboundFrameDelivery<E> {
    Claim(InboundFrameClaim),
    Receiver(E),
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

    /// Authorizes one frame from only frozen task facts.
    pub fn authorize_frame(
        &self,
        destination_kernel_key: UniqueId,
        destination_node_id: FragmentNodeId,
        source_kernel_key: UniqueId,
        sender_ordinal: u32,
        sender_count: u32,
    ) -> Result<InboundFrameAdmission, IngressRejection> {
        let descriptor = {
            let state = self.state.lock().expect(CAPABILITY_LOCK);
            let descriptor = state
                .installed
                .get(&destination_kernel_key)
                .map(Arc::clone)
                .ok_or(IngressRejection::UnknownDestinationTask)?;
            if state
                .aborted_executions
                .contains(&descriptor.identity().query_execution_id())
                || state.retained.contains_key(&destination_kernel_key)
            {
                return Err(IngressRejection::UnknownDestinationTask);
            }
            descriptor
        };
        let source = authorize_inbound_frame(
            &descriptor,
            destination_kernel_key,
            destination_node_id,
            source_kernel_key,
            sender_ordinal,
            sender_count,
        )?;
        Ok(InboundFrameAdmission {
            destination: descriptor.identity(),
            source,
            sender_count,
        })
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
            .get(&stream.destination_task_key())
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
        let key = stream.destination_task_key();
        let retained = state.retained.get(&key);
        let (destination, inbound) = if let Some(closed) = retained {
            (closed.destination, &closed.inbound)
        } else if let Some(descriptor) = state.installed.get(&key) {
            (descriptor.identity(), descriptor.topology().inbound_index())
        } else {
            return Err(InboundFrameClaim::NotHeld);
        };
        if destination != stream.destination() {
            return Err(InboundFrameClaim::Refused(
                "exchange stream names a different destination Task".into(),
            ));
        }
        #[cfg(test)]
        STREAM_LOOKUPS.with(|count| count.set(count.get() + 1));
        let (node, first_close) = inbound.find(stream.destination_node()).ok_or_else(|| {
            InboundFrameClaim::Refused("exchange stream destination node was not frozen".into())
        })?;
        #[cfg(test)]
        STREAM_LOOKUPS.with(|count| count.set(count.get() + 1));
        let source = node.source_by_kernel_key(stream.source().task_key());
        if source != Some(stream.source()) {
            return Err(InboundFrameClaim::Refused(
                "exchange stream source Task, kernel, or ordinal was not frozen".into(),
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

    /// States whether this worker owns a destination and, if it does, whether
    /// the frozen route is legal. The wire adapter composes this verdict with
    /// any other destination owners.
    pub fn claim_frame(
        &self,
        destination_kernel_key: UniqueId,
        destination_node_id: FragmentNodeId,
        source_kernel_key: UniqueId,
        sender_ordinal: u32,
        sender_count: u32,
    ) -> InboundFrameClaim {
        let state = self.state.lock().expect(CAPABILITY_LOCK);
        Self::claim_locked(
            &state,
            destination_kernel_key,
            destination_node_id,
            source_kernel_key,
            sender_ordinal,
            sender_count,
        )
    }

    /// Concurrent senders may decode under a shared receiver-local gate.
    /// Normal retirement takes its exclusive side before removing the route.
    pub fn deliver_frame(
        &self,
        destination_kernel_key: UniqueId,
        destination_node_id: FragmentNodeId,
        source_kernel_key: UniqueId,
        sender_ordinal: u32,
        sender_count: u32,
        deliver: impl FnOnce() -> Result<(), String>,
    ) -> InboundFrameClaim {
        match self.deliver_frame_with_receiver_error(
            destination_kernel_key,
            destination_node_id,
            source_kernel_key,
            sender_ordinal,
            sender_count,
            deliver,
        ) {
            InboundFrameDelivery::Claim(claim) => claim,
            InboundFrameDelivery::Receiver(error) => InboundFrameClaim::Refused(error),
        }
    }

    pub fn deliver_frame_with_receiver_error<E>(
        &self,
        destination_kernel_key: UniqueId,
        destination_node_id: FragmentNodeId,
        source_kernel_key: UniqueId,
        sender_ordinal: u32,
        sender_count: u32,
        deliver: impl FnOnce() -> Result<(), E>,
    ) -> InboundFrameDelivery<E> {
        let gate = self
            .state
            .lock()
            .expect(CAPABILITY_LOCK)
            .delivery_gates
            .get(&destination_kernel_key)
            .cloned();
        let Some(gate) = gate else {
            return InboundFrameDelivery::Claim(self.claim_frame(
                destination_kernel_key,
                destination_node_id,
                source_kernel_key,
                sender_ordinal,
                sender_count,
            ));
        };
        let _delivery = gate.read().expect("task inbound delivery gate");
        let claim = Self::claim_locked(
            &self.state.lock().expect(CAPABILITY_LOCK),
            destination_kernel_key,
            destination_node_id,
            source_kernel_key,
            sender_ordinal,
            sender_count,
        );
        if claim != InboundFrameClaim::Authorized {
            return InboundFrameDelivery::Claim(claim);
        }
        match deliver() {
            Ok(()) => InboundFrameDelivery::Claim(InboundFrameClaim::Authorized),
            Err(error) => InboundFrameDelivery::Receiver(error),
        }
    }

    fn claim_locked(
        state: &TaskInboundCapabilityState,
        destination_kernel_key: UniqueId,
        destination_node_id: FragmentNodeId,
        source_kernel_key: UniqueId,
        sender_ordinal: u32,
        sender_count: u32,
    ) -> InboundFrameClaim {
        if let Some(closed) = state.retained.get(&destination_kernel_key) {
            let Some((node, first_close)) = closed.inbound.find(destination_node_id) else {
                return InboundFrameClaim::Refused(format!(
                    "retired task {} has no input node {:?}",
                    closed.destination, destination_node_id
                ));
            };
            let Some(source) = node.source_by_kernel_key(source_kernel_key) else {
                return InboundFrameClaim::Refused(format!(
                    "retired task {} did not freeze this sender",
                    closed.destination
                ));
            };
            let expected = node.expected_sender_count().get();
            if sender_count != expected || sender_ordinal != source.sender_ordinal() {
                return InboundFrameClaim::Refused(format!(
                    "retired task {} received a sender ordinal/count mismatch",
                    closed.destination
                ));
            }
            let stream = ExchangeStreamIdentity::try_new(
                source,
                closed.destination,
                destination_kernel_key,
                destination_node_id,
            )
            .expect("frozen inbound stream identity");
            return Self::claim_retained(closed, stream, first_close, expected);
        }
        let Some(descriptor) = state.installed.get(&destination_kernel_key) else {
            return InboundFrameClaim::NotHeld;
        };
        match authorize_inbound_frame(
            descriptor,
            destination_kernel_key,
            destination_node_id,
            source_kernel_key,
            sender_ordinal,
            sender_count,
        ) {
            Ok(_)
                if state
                    .aborted_executions
                    .contains(&descriptor.identity().query_execution_id()) =>
            {
                InboundFrameClaim::FailureStopped { sender_count }
            }
            Ok(_) => InboundFrameClaim::Authorized,
            Err(rejection) => InboundFrameClaim::Refused(format!(
                "task {} froze this destination but {rejection}",
                descriptor.identity()
            )),
        }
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
        let key = descriptor.task_key();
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
        if let Some(closed) = state.retained.get(&key) {
            return Err(capability_rejection(InboundCapabilityFailure::KeyClosed {
                task: descriptor.identity(),
                key,
                holder: closed.destination,
            }));
        }
        if let Some(existing) = state.installed.get(&key) {
            return Err(capability_rejection(InboundCapabilityFailure::KeyClaimed {
                task: descriptor.identity(),
                key,
                holder: existing.identity(),
            }));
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
        let key = descriptor.task_key();
        if state
            .installed
            .get(&key)
            .is_some_and(|held| held.identity() == descriptor.identity())
        {
            state.retain_failure_stop(key);
        }
    }

    /// Observe the same Task's fenced route before disposing its receiver.
    pub fn task_route_failure_stopped(&self, descriptor: &TaskDescriptor) -> bool {
        self.state
            .lock()
            .expect(CAPABILITY_LOCK)
            .retained
            .get(&descriptor.task_key())
            .is_some_and(|stopped| {
                stopped.destination == descriptor.identity() && stopped.closes.is_none()
            })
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

    /// Withdraws exactly this task's capability. Identity is re-checked so a
    /// stale rollback cannot evict a newer owner of the same kernel key.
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
        let key = descriptor.task_key();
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
        if state
            .installed
            .get(&key)
            .is_some_and(|held| held.identity() == descriptor.identity())
        {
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
                            descriptor.task_key(),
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
                let stream = ExchangeStreamIdentity::try_new(
                    *source,
                    descriptor.identity(),
                    descriptor.task_key(),
                    node.node_id(),
                )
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
        let key = descriptor.task_key();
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
            if state.installed.get(&key).is_some_and(|held| {
                held.identity() == descriptor.identity()
                    && held.topology().inbound_index() != inbound
            }) {
                return Err(capability_rejection(
                    InboundCapabilityFailure::InvalidCloseFacts {
                        task: descriptor.identity(),
                    },
                ));
            }
            if let Some(original) = state.retained.get(&key)
                && (original.destination != descriptor.identity()
                    || &original.inbound != inbound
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
        let held = state
            .installed
            .get(&key)
            .is_some_and(|held| held.identity() == descriptor.identity());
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
                        destination: descriptor.identity(),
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
mod tests {
    use std::{
        num::NonZeroUsize,
        sync::{Arc, mpsc},
        time::Duration,
    };

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        ExchangeInbound, ExchangeSource, ExchangeTopology, FragmentNodeId, NodeExecutionRef,
        TaskDescriptor, TaskIdentity,
    };

    use super::{InboundFrameClaim, InboundRetentionSnapshot, TaskInboundCapabilities};

    fn descriptor(query: i64, kernel: UniqueId) -> (TaskDescriptor, UniqueId) {
        let execution =
            QueryExecutionId::new(QueryId::new(query, query + 1), AttemptId::new(1).unwrap())
                .unwrap();
        let destination = TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let source = TaskIdentity::new(
            execution,
            StageId::new(2).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let source_kernel = UniqueId::new(query + 10, query + 11);
        let topology = ExchangeTopology::try_new(
            Vec::new(),
            vec![
                ExchangeInbound::try_new(
                    FragmentNodeId::new(7),
                    vec![ExchangeSource::new(source, source_kernel, 0)],
                    novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                )
                .unwrap(),
            ],
        )
        .unwrap();
        (
            TaskDescriptor::try_new(
                destination,
                kernel,
                NonZeroUsize::new(1).unwrap(),
                Vec::new(),
                topology,
            )
            .unwrap(),
            source_kernel,
        )
    }

    fn claim(
        capabilities: &TaskInboundCapabilities,
        kernel: UniqueId,
        source: UniqueId,
        ordinal: u32,
        count: u32,
    ) -> InboundFrameClaim {
        capabilities.claim_frame(kernel, FragmentNodeId::new(7), source, ordinal, count)
    }

    #[test]
    fn retained_normal_close_does_not_block_new_destination_installation() {
        use novarocks_execution_types::failure::FailureProjection;
        let capabilities = TaskInboundCapabilities::new();
        let (first, source) = descriptor(101, UniqueId::new(1, 2));
        let (second, second_source) = descriptor(201, UniqueId::new(3, 4));
        capabilities.install(Arc::new(first.clone())).unwrap();
        assert_eq!(capabilities.inbound_retention(), (0, 0));
        capabilities.close_normally(&first, || {});
        let retained = capabilities.inbound_retention();
        assert_eq!(retained.0, 1);
        assert!(retained.1 > 0);
        let closed = capabilities.install(Arc::new(first.clone())).unwrap_err();
        assert_eq!(
            closed.failure_fact().evidence(),
            novarocks_execution_types::failure::FailureEvidence::StopObservation
        );
        capabilities.install(Arc::new(second.clone())).unwrap();
        assert_eq!(capabilities.inbound_retention(), retained);
        assert!(matches!(
            claim(&capabilities, first.task_key(), source, 0, 1),
            InboundFrameClaim::NormallyClosed(_)
        ));
        assert_eq!(
            claim(&capabilities, second.task_key(), second_source, 0, 1),
            InboundFrameClaim::Authorized
        );
        let node_execution = NodeExecutionRef::new(
            first.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            first.identity().worker_process_id(),
        );
        capabilities.forget_node_execution(node_execution);
        assert_eq!(capabilities.inbound_retention(), (0, 0));
        assert_eq!(
            claim(&capabilities, first.task_key(), source, 0, 1),
            InboundFrameClaim::NotHeld
        );
        assert_eq!(
            claim(&capabilities, second.task_key(), second_source, 0, 1),
            InboundFrameClaim::Authorized
        );
        capabilities.remove(&second);
    }

    #[test]
    fn retained_normal_close_keeps_original_facts_across_replay_and_late_removal() {
        use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeFrameSequence};
        use std::cell::Cell;
        let owner = TaskInboundCapabilities::new();
        let (first, source) = descriptor(111, UniqueId::new(11, 12));
        let (second, _) = descriptor(211, UniqueId::new(13, 14));
        owner.install(Arc::new(first.clone())).unwrap();
        let callbacks = Cell::new(0);
        owner.close_normally(&first, || callbacks.set(callbacks.get() + 1));
        let InboundFrameClaim::NormallyClosed(original) =
            claim(&owner, first.task_key(), source, 0, 1)
        else {
            panic!("the original exact normal-close record remains visible");
        };
        let original = original.close();
        let retention = owner.inbound_retention();
        assert_eq!(retention.0, 1);
        assert!(retention.1 > 0);
        owner.install(Arc::new(second.clone())).unwrap();
        owner
            .close_normally_with_facts(&first, vec![original], || {
                callbacks.set(callbacks.get() + 1);
            })
            .unwrap();
        assert_eq!(callbacks.get(), 2);
        assert_eq!(owner.inbound_retention(), retention);

        owner.remove(&first);
        assert_eq!(owner.inbound_retention(), retention);
        let mut conflicting = original;
        conflicting.disposition = ExchangeCloseDisposition::Consumed {
            final_sequence: ExchangeFrameSequence::FIRST,
        };
        assert!(
            owner
                .close_normally_with_facts(&first, vec![conflicting], || {
                    callbacks.set(callbacks.get() + 1);
                })
                .is_err(),
            "a replay cannot replace the original receiver-authored close fact"
        );
        assert_eq!(callbacks.get(), 2, "refusal precedes metadata detachment");
        let InboundFrameClaim::NormallyClosed(retained) =
            claim(&owner, first.task_key(), source, 0, 1)
        else {
            panic!("a conflicting replay cannot erase the original record");
        };
        assert_eq!(retained.close(), original);
        assert_eq!(owner.inbound_retention(), retention);

        owner.forget_node_execution(NodeExecutionRef::new(
            first.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            first.identity().worker_process_id(),
        ));
        assert_eq!(owner.inbound_retention(), (0, 0));
        owner.remove(&second);
    }

    #[test]
    fn normal_close_metadata_grows_with_actual_records_until_each_node_execution_forgets() {
        let (first, first_source) = descriptor(102, UniqueId::new(101, 102));
        let (second, second_source) = descriptor(202, UniqueId::new(201, 202));
        let (third, _) = descriptor(302, UniqueId::new(301, 302));
        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::new(first.clone())).unwrap();
        capabilities.close_normally(&first, || {});
        let first_retained = capabilities.inbound_retention();
        assert_eq!(first_retained.0, 1);
        assert!(first_retained.1 > 0);
        capabilities.install(Arc::new(second.clone())).unwrap();
        capabilities.install(Arc::new(third.clone())).unwrap();
        assert_eq!(capabilities.inbound_retention(), first_retained);
        capabilities.close_normally(&second, || {});
        let both_retained = capabilities.inbound_retention();
        assert_eq!(both_retained.0, 2);
        assert_eq!(
            capabilities.try_inbound_retention_snapshot(),
            Some(InboundRetentionSnapshot {
                records: both_retained.0,
                metadata_bytes_estimate: Some(both_retained.1),
            })
        );
        {
            let _original_lock = capabilities.state.lock().unwrap();
            assert!(capabilities.try_inbound_retention_snapshot().is_none());
        }
        assert!(both_retained.1 > first_retained.1);
        assert!(matches!(
            claim(&capabilities, first.task_key(), first_source, 0, 1),
            InboundFrameClaim::NormallyClosed(_)
        ));
        assert!(matches!(
            claim(&capabilities, second.task_key(), second_source, 0, 1),
            InboundFrameClaim::NormallyClosed(_)
        ));
        capabilities.remove(&third);
        assert_eq!(capabilities.inbound_retention(), both_retained);
        capabilities.forget_node_execution(NodeExecutionRef::new(
            first.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            first.identity().worker_process_id(),
        ));
        assert_eq!(
            claim(&capabilities, first.task_key(), first_source, 0, 1),
            InboundFrameClaim::NotHeld
        );
        assert_eq!(capabilities.inbound_retention().0, 1);
        let remaining = capabilities.inbound_retention();
        assert_eq!(
            capabilities.try_inbound_retention_snapshot(),
            Some(InboundRetentionSnapshot {
                records: remaining.0,
                metadata_bytes_estimate: Some(remaining.1),
            })
        );
        assert!(matches!(
            claim(&capabilities, second.task_key(), second_source, 0, 1),
            InboundFrameClaim::NormallyClosed(_)
        ));
        capabilities.forget_node_execution(NodeExecutionRef::new(
            second.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            second.identity().worker_process_id(),
        ));
        assert_eq!(
            claim(&capabilities, second.task_key(), second_source, 0, 1),
            InboundFrameClaim::NotHeld
        );
        assert_eq!(capabilities.inbound_retention(), (0, 0));
        assert_eq!(
            capabilities.try_inbound_retention_snapshot(),
            Some(InboundRetentionSnapshot {
                records: 0,
                metadata_bytes_estimate: Some(0),
            })
        );
        assert!(capabilities.state.lock().unwrap().retained.is_empty());
    }

    #[test]
    fn only_exact_frozen_input_receives_normal_close() {
        let capabilities = TaskInboundCapabilities::new();
        let kernel = UniqueId::new(5, 6);
        let (descriptor, source) = descriptor(301, kernel);
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        let mut delivered = false;
        assert_eq!(
            capabilities.deliver_frame(kernel, FragmentNodeId::new(7), source, 0, 1, || {
                delivered = true;
                Ok(())
            }),
            InboundFrameClaim::Authorized
        );
        assert!(delivered);
        capabilities.close_normally(&descriptor, || {});
        let mut delivered_after_close = false;
        let exact =
            capabilities.deliver_frame(kernel, FragmentNodeId::new(7), source, 0, 1, || {
                delivered_after_close = true;
                Ok(())
            });
        let InboundFrameClaim::NormallyClosed(proof) = exact else {
            panic!("exact frozen route must receive normal-close proof")
        };
        assert_eq!(proof.destination(), descriptor.identity());
        assert!(!delivered_after_close);
        for mismatch in [
            claim(&capabilities, kernel, UniqueId::new(99, 99), 0, 1),
            claim(&capabilities, kernel, source, 1, 1),
            claim(&capabilities, kernel, source, 0, 2),
        ] {
            assert!(matches!(mismatch, InboundFrameClaim::Refused(_)));
        }
    }

    #[test]
    fn abort_revokes_prior_normal_close_evidence() {
        let capabilities = TaskInboundCapabilities::new();
        let kernel = UniqueId::new(8, 9);
        let (descriptor, source) = descriptor(401, kernel);
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        let node_execution = NodeExecutionRef::new(
            descriptor.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            descriptor.identity().worker_process_id(),
        );
        capabilities.close_node_execution(node_execution);
        assert_eq!(
            claim(&capabilities, kernel, source, 0, 1),
            InboundFrameClaim::Authorized,
            "normal closure preserves this already installed exact stream"
        );
        capabilities
            .authorize_frame(kernel, FragmentNodeId::new(7), source, 0, 1)
            .expect("the same installed DATA admission remains valid");
        let later = TaskDescriptor::try_new(
            TaskIdentity::new(
                node_execution.query_execution_id(),
                descriptor.identity().stage_id(),
                TaskId::new(2).unwrap(),
                node_execution.worker_process_id(),
            ),
            UniqueId::new(10, 11),
            descriptor.pipeline_dop(),
            Vec::new(),
            descriptor.topology().clone(),
        )
        .unwrap();
        assert!(
            capabilities.install(Arc::new(later)).is_err(),
            "the same normal closure still fences a new destination"
        );
        capabilities.close_normally(&descriptor, || {});
        capabilities.abort_node_execution(node_execution);
        assert_eq!(
            claim(&capabilities, kernel, source, 0, 1),
            InboundFrameClaim::FailureStopped { sender_count: 1 }
        );
    }

    #[test]
    fn failure_stop_preserves_exact_installed_route_through_detach_and_request_horizon() {
        for abort in [false, true] {
            let (descriptor, source) = descriptor(408, UniqueId::new(17, 19));
            let owner = TaskInboundCapabilities::new();
            let task = descriptor.identity();
            let key = descriptor.task_key();
            let node_execution = NodeExecutionRef::new(
                task.query_execution_id(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                task.worker_process_id(),
            );
            owner.stop_failed_task(&descriptor);
            assert_eq!(claim(&owner, key, source, 0, 1), InboundFrameClaim::NotHeld);
            owner.install(Arc::new(descriptor.clone())).unwrap();
            let input = &descriptor.topology().inbound()[0];
            let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
                input.sources()[0],
                task,
                key,
                input.node_id(),
            )
            .unwrap();
            // The receiver claimed the callback before the failure fenced new work.
            assert_eq!(
                owner.with_claimed_stream(stream, |_| {
                    if abort {
                        owner.abort_node_execution(node_execution);
                    } else {
                        owner.stop_failed_task(&descriptor);
                    }
                    Ok::<_, ()>("original callback")
                }),
                Ok(Ok("original callback")),
            );
            let stopped = InboundFrameClaim::FailureStopped { sender_count: 1 };
            assert_eq!(owner.claim_stream(stream), Err(stopped.clone()));
            owner.remove(&descriptor);
            assert_eq!(owner.claim_stream(stream), Err(stopped));
            let retained = owner.try_inbound_retention_snapshot().unwrap();
            assert_eq!(retained.records, 1);
            assert!(retained.metadata_bytes_estimate.unwrap() > 0);
            let input_source = input.sources()[0];
            let wrong_source = ExchangeSource::new(
                TaskIdentity::new(
                    task.query_execution_id(),
                    input_source.task().stage_id(),
                    input_source.task().task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                source,
                input_source.sender_ordinal(),
            );
            let wrong_stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
                wrong_source,
                task,
                key,
                input.node_id(),
            )
            .unwrap();
            assert!(matches!(
                owner.claim_stream(wrong_stream),
                Err(InboundFrameClaim::Refused(_))
            ));
            assert!(matches!(
                claim(&owner, key, source, 0, 2),
                InboundFrameClaim::Refused(_)
            ));
            owner.forget_node_execution(node_execution);
            assert_eq!(owner.claim_stream(stream), Err(InboundFrameClaim::NotHeld));
            assert_eq!(owner.inbound_retention(), (0, 0));
        }
    }

    #[test]
    fn normal_close_waits_for_its_receiver_without_blocking_other_destinations() {
        let capabilities = TaskInboundCapabilities::new();
        let first_key = UniqueId::new(31, 32);
        let second_key = UniqueId::new(41, 42);
        let (first, first_source) = descriptor(501, first_key);
        let (second, second_source) = descriptor(601, second_key);
        capabilities.install(Arc::new(first.clone())).unwrap();
        capabilities.install(Arc::new(second)).unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let delivering = Arc::clone(&capabilities);
        let first_push = std::thread::spawn(move || {
            delivering.deliver_frame(
                first_key,
                FragmentNodeId::new(7),
                first_source,
                0,
                1,
                || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                },
            )
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (closed_tx, closed_rx) = mpsc::channel();
        let closing = Arc::clone(&capabilities);
        let close = std::thread::spawn(move || {
            closing.close_normally(&first, || {
                closed_tx.send(()).unwrap();
            })
        });
        assert_eq!(
            capabilities.deliver_frame(
                second_key,
                FragmentNodeId::new(7),
                second_source,
                0,
                1,
                || Ok(())
            ),
            InboundFrameClaim::Authorized
        );
        assert!(
            closed_rx.recv_timeout(Duration::from_millis(20)).is_err(),
            "retirement must wait for accepted delivery"
        );
        release_tx.send(()).unwrap();
        assert_eq!(first_push.join().unwrap(), InboundFrameClaim::Authorized);
        close.join().unwrap();
        assert!(matches!(
            claim(&capabilities, first_key, first_source, 0, 1),
            InboundFrameClaim::NormallyClosed(_)
        ));
        assert!(matches!(
            claim(&capabilities, second_key, second_source, 0, 1),
            InboundFrameClaim::Authorized
        ));
    }
    #[test]
    fn exact_stream_claim_uses_frozen_tasks_and_count() {
        use novarocks_execution_types::{ExchangeSource, ExchangeStreamIdentity};
        let capabilities = TaskInboundCapabilities::new();
        let (descriptor, _) = descriptor(501, UniqueId::new(51, 52));
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        let node = &descriptor.topology().inbound()[0];
        let source = node.sources()[0];
        let stream = ExchangeStreamIdentity::try_new(
            source,
            descriptor.identity(),
            descriptor.task_key(),
            node.node_id(),
        )
        .unwrap();
        assert_eq!(capabilities.claim_stream(stream).unwrap().sender_count(), 1);
        let forged = TaskIdentity::new(
            source.task().query_execution_id(),
            source.task().stage_id(),
            source.task().task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let forged_stream = ExchangeStreamIdentity::try_new(
            ExchangeSource::new(forged, source.task_key(), source.sender_ordinal()),
            descriptor.identity(),
            descriptor.task_key(),
            node.node_id(),
        )
        .unwrap();
        assert!(matches!(
            capabilities.claim_stream(forged_stream),
            Err(InboundFrameClaim::Refused(_))
        ));
        let claimed = capabilities
            .with_claimed_stream(stream, |admission| Ok::<_, ()>(admission.sender_count()));
        assert_eq!(claimed, Ok(Ok(1)));
    }

    #[test]
    fn wide_inbound_uses_the_same_index_and_exact_routes_after_normal_close() {
        use super::STREAM_LOOKUPS;
        use novarocks_execution_types::{
            ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
            ExchangeStreamClose, ExchangeStreamIdentity,
        };
        use std::cell::Cell;

        for width in [4_097, 8_194] {
            let (base, _) = descriptor(502, UniqueId::new(51, 52));
            let destination = base.identity();
            let kernel = base.task_key();
            let node = FragmentNodeId::new(7);
            let source_worker = novarocks_cluster_types::testkit::worker_process_id();
            let source = |ordinal| {
                ExchangeSource::new(
                    TaskIdentity::new(
                        destination.query_execution_id(),
                        StageId::new(2).unwrap(),
                        TaskId::new(ordinal + 1).unwrap(),
                        source_worker,
                    ),
                    UniqueId::new(42, i64::from(ordinal)),
                    ordinal,
                )
            };
            let strict = ExchangeInbound::try_new(
                node,
                (0..width).rev().map(source).collect(),
                ExchangeDeliveryRequirement::MustDrain,
            )
            .unwrap();
            let other_node = FragmentNodeId::new(93);
            let other_input = ExchangeInbound::try_new(
                other_node,
                vec![source(0)],
                ExchangeDeliveryRequirement::DemandDriven,
            )
            .unwrap();
            let descriptor = Arc::new(
                TaskDescriptor::try_new(
                    destination,
                    kernel,
                    NonZeroUsize::new(1).unwrap(),
                    Vec::new(),
                    ExchangeTopology::try_new(Vec::new(), vec![other_input, strict]).unwrap(),
                )
                .unwrap(),
            );
            let stream = |sender, target| {
                ExchangeStreamIdentity::try_new(sender, destination, kernel, target).unwrap()
            };
            let exact_source = source(0);
            let exact = stream(exact_source, node);
            let exact_close = ExchangeStreamClose {
                stream: exact,
                disposition: ExchangeCloseDisposition::Consumed {
                    final_sequence: ExchangeFrameSequence::FIRST,
                },
            };

            let capabilities = TaskInboundCapabilities::new();
            capabilities.install(Arc::clone(&descriptor)).unwrap();
            let installed_index = Arc::clone(descriptor.topology().inbound_index());

            let check_refusals = || {
                let foreign_task = TaskIdentity::new(
                    exact_source.task().query_execution_id(),
                    exact_source.task().stage_id(),
                    exact_source.task().task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                );
                let foreign_destination = TaskIdentity::new(
                    destination.query_execution_id(),
                    destination.stage_id(),
                    destination.task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                );
                for wrong in [
                    ExchangeStreamIdentity::try_new(
                        exact_source,
                        foreign_destination,
                        kernel,
                        node,
                    )
                    .unwrap(),
                    stream(
                        ExchangeSource::new(foreign_task, exact_source.task_key(), 0),
                        node,
                    ),
                    stream(
                        ExchangeSource::new(exact_source.task(), UniqueId::new(77, 0), 0),
                        node,
                    ),
                    stream(
                        ExchangeSource::new(exact_source.task(), exact_source.task_key(), 1),
                        node,
                    ),
                    stream(exact_source, FragmentNodeId::new(8)),
                ] {
                    assert!(matches!(
                        capabilities.claim_stream(wrong),
                        Err(InboundFrameClaim::Refused(_))
                    ));
                }
                assert!(matches!(
                    capabilities.claim_frame(kernel, node, exact_source.task_key(), 0, width + 1),
                    InboundFrameClaim::Refused(_)
                ));
            };

            // Observe the actual node and source lookups on the synchronous
            // delivery route. The retained route adds one indexed close read.
            let before = STREAM_LOOKUPS.with(Cell::get);
            let open = capabilities.with_claimed_stream(exact, Ok::<_, ()>);
            let admission = open.unwrap().unwrap();
            assert_eq!(admission.source(), exact_source);
            assert_eq!(admission.sender_count(), width);
            assert_eq!(STREAM_LOOKUPS.with(Cell::get) - before, 2);
            check_refusals();

            let mut closes = (0..width)
                .rev()
                .map(|ordinal| ExchangeStreamClose {
                    stream: stream(source(ordinal), node),
                    disposition: ExchangeCloseDisposition::Consumed {
                        final_sequence: ExchangeFrameSequence::try_new(u64::from(ordinal) + 1)
                            .unwrap(),
                    },
                })
                .collect::<Vec<_>>();
            closes.push(ExchangeStreamClose {
                stream: stream(source(0), other_node),
                disposition: ExchangeCloseDisposition::Withdrawn,
            });
            capabilities
                .close_normally_with_facts(&descriptor, closes, || {})
                .unwrap();
            {
                let state = capabilities.state.lock().unwrap();
                assert!(Arc::ptr_eq(
                    &installed_index,
                    &state.retained[&kernel].inbound
                ));
            }
            let before = STREAM_LOOKUPS.with(Cell::get);
            let claim: Result<Result<(), ()>, _> = capabilities.with_claimed_stream(exact, |_| {
                panic!("a normally closed stream cannot invoke its receiver")
            });
            let Err(InboundFrameClaim::NormallyClosed(closed)) = claim else {
                panic!("the exact original close remains available")
            };
            assert_eq!(closed.close(), exact_close);
            assert_eq!(closed.sender_count(), width);
            assert_eq!(STREAM_LOOKUPS.with(Cell::get) - before, 3);
            let Err(InboundFrameClaim::NormallyClosed(last)) =
                capabilities.claim_stream(stream(source(width - 1), node))
            else {
                panic!("the final ordinal has its own close fact")
            };
            assert_eq!(
                last.close().disposition,
                ExchangeCloseDisposition::Consumed {
                    final_sequence: ExchangeFrameSequence::try_new(u64::from(width)).unwrap()
                }
            );
            assert!(matches!(
                capabilities.claim_stream(stream(source(0), other_node)),
                Err(InboundFrameClaim::NormallyClosed(closed))
                    if closed.close().disposition == ExchangeCloseDisposition::Withdrawn
            ));
            check_refusals();
        }
    }

    #[test]
    fn strict_normal_retirement_requires_exact_receiver_consumption_facts() {
        use novarocks_execution_types::{
            ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
            ExchangeStreamClose, ExchangeStreamIdentity,
        };
        let (base, _) = descriptor(601, UniqueId::new(61, 62));
        let node = &base.topology().inbound()[0];
        let strict = TaskDescriptor::try_new(
            base.identity(),
            base.task_key(),
            NonZeroUsize::new(1).unwrap(),
            Vec::new(),
            ExchangeTopology::try_new(
                Vec::new(),
                vec![
                    ExchangeInbound::try_new(
                        node.node_id(),
                        node.sources().to_vec(),
                        ExchangeDeliveryRequirement::MustDrain,
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
        )
        .unwrap();
        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::new(strict.clone())).unwrap();
        let retired = std::sync::atomic::AtomicBool::new(false);
        let stream = ExchangeStreamIdentity::try_new(
            node.sources()[0],
            strict.identity(),
            strict.task_key(),
            node.node_id(),
        )
        .unwrap();
        assert!(
            capabilities
                .close_normally_with_facts(
                    &strict,
                    vec![ExchangeStreamClose {
                        stream,
                        disposition: ExchangeCloseDisposition::Withdrawn
                    }],
                    || retired.store(true, std::sync::atomic::Ordering::SeqCst)
                )
                .is_err()
        );
        assert!(!retired.load(std::sync::atomic::Ordering::SeqCst));
        let close = ExchangeStreamClose {
            stream,
            disposition: ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeFrameSequence::try_new(7).unwrap(),
            },
        };
        capabilities
            .close_normally_with_facts(&strict, vec![close], || {
                retired.store(true, std::sync::atomic::Ordering::SeqCst)
            })
            .unwrap();
        assert!(retired.load(std::sync::atomic::Ordering::SeqCst));
        let Err(InboundFrameClaim::NormallyClosed(proof)) = capabilities.claim_stream(stream)
        else {
            panic!("expected frozen per-source close")
        };
        assert_eq!(proof.close(), close);
        assert_eq!(proof.sender_count(), 1);
    }
    #[test]
    fn checked_close_rejects_missing_duplicate_foreign_and_strict_withdrawn_facts() {
        use novarocks_execution_types::{
            ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
            ExchangeStreamClose, ExchangeStreamIdentity,
        };
        let (base, _) = descriptor(701, UniqueId::new(71, 72));
        let source = base.topology().inbound()[0].sources()[0];
        let topology = ExchangeTopology::try_new(
            Vec::new(),
            vec![
                ExchangeInbound::try_new(
                    FragmentNodeId::new(7),
                    vec![source],
                    ExchangeDeliveryRequirement::MustDrain,
                )
                .unwrap(),
                ExchangeInbound::try_new(
                    FragmentNodeId::new(8),
                    vec![source],
                    ExchangeDeliveryRequirement::DemandDriven,
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let descriptor = TaskDescriptor::try_new(
            base.identity(),
            base.task_key(),
            NonZeroUsize::new(1).unwrap(),
            Vec::new(),
            topology,
        )
        .unwrap();
        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        let stream = |node| {
            ExchangeStreamIdentity::try_new(
                source,
                descriptor.identity(),
                descriptor.task_key(),
                FragmentNodeId::new(node),
            )
            .unwrap()
        };
        let first = ExchangeStreamClose {
            stream: stream(7),
            disposition: ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeFrameSequence::try_new(17).unwrap(),
            },
        };
        let second = ExchangeStreamClose {
            stream: stream(8),
            disposition: ExchangeCloseDisposition::Withdrawn,
        };
        let invalids = [
            vec![],
            vec![first],
            vec![first, first],
            vec![
                first,
                ExchangeStreamClose {
                    stream: stream(99),
                    ..second
                },
            ],
            vec![
                ExchangeStreamClose {
                    disposition: ExchangeCloseDisposition::Withdrawn,
                    ..first
                },
                second,
            ],
        ];
        for closes in invalids {
            let retired = std::sync::atomic::AtomicBool::new(false);
            assert!(
                capabilities
                    .close_normally_with_facts(&descriptor, closes, || {
                        retired.store(true, std::sync::atomic::Ordering::SeqCst);
                    })
                    .is_err()
            );
            assert!(!retired.load(std::sync::atomic::Ordering::SeqCst));
            assert!(capabilities.claim_stream(first.stream).is_ok());
        }
        capabilities
            .close_normally_with_facts(&descriptor, vec![second, first], || {})
            .unwrap();
        for expected in [first, second] {
            let Err(InboundFrameClaim::NormallyClosed(proof)) =
                capabilities.claim_stream(expected.stream)
            else {
                panic!("expected exact per-input close fact");
            };
            assert_eq!(proof.close(), expected);
        }
    }

    #[test]
    fn legacy_void_retirement_records_withdrawal_and_never_forges_consumption() {
        use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeStreamIdentity};
        let (descriptor, _) = descriptor(801, UniqueId::new(81, 82));
        let input = &descriptor.topology().inbound()[0];
        let stream = ExchangeStreamIdentity::try_new(
            input.sources()[0],
            descriptor.identity(),
            descriptor.task_key(),
            input.node_id(),
        )
        .unwrap();
        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        capabilities.close_normally(&descriptor, || {});
        let Err(InboundFrameClaim::NormallyClosed(proof)) = capabilities.claim_stream(stream)
        else {
            panic!("expected original DemandDriven normal close");
        };
        assert_eq!(
            proof.close().disposition,
            ExchangeCloseDisposition::Withdrawn
        );
        let forged = TaskIdentity::new(
            stream.source().task().query_execution_id(),
            stream.source().task().stage_id(),
            stream.source().task().task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let forged = ExchangeStreamIdentity::try_new(
            ExchangeSource::new(
                forged,
                stream.source().task_key(),
                stream.source().sender_ordinal(),
            ),
            descriptor.identity(),
            descriptor.task_key(),
            input.node_id(),
        )
        .unwrap();
        assert!(matches!(
            capabilities.claim_stream(forged),
            Err(InboundFrameClaim::Refused(_))
        ));
        let mut delivered = false;
        assert!(
            capabilities
                .with_claimed_stream(stream, |_| {
                    delivered = true;
                    Ok::<_, ()>(())
                })
                .is_err()
        );
        assert!(!delivered);
    }

    #[test]
    fn abnormal_retirement_moves_the_original_capture_and_destroys_it_after_both_fences() {
        use std::sync::{
            RwLock,
            atomic::{AtomicUsize, Ordering},
        };
        struct Capture {
            owner: Arc<TaskInboundCapabilities>,
            gate: Arc<RwLock<()>>,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for Capture {
            fn drop(&mut self) {
                assert!(self.gate.try_write().is_ok(), "delivery writer exited");
                assert!(
                    self.owner.state.try_lock().is_ok(),
                    "capability lock exited"
                );
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        let (descriptor, _) = descriptor(911, UniqueId::new(93, 94));
        let owner = TaskInboundCapabilities::new();
        owner.install(Arc::new(descriptor.clone())).unwrap();
        let gate = owner.state.lock().unwrap().delivery_gates[&descriptor.task_key()].clone();
        let drops = Arc::new(AtomicUsize::new(0));
        let original = Box::new(Capture {
            owner: owner.clone(),
            gate: gate.clone(),
            drops: drops.clone(),
        });
        let identity = std::ptr::from_ref(original.as_ref());
        let detached = owner.remove_with_capture(&descriptor, || {
            assert!(
                gate.try_write().is_err(),
                "same writer fence orders the move"
            );
            assert_eq!(owner.len(), 0, "no process lock encloses the move");
            original
        });
        assert_eq!(std::ptr::from_ref(detached.as_ref()), identity);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(owner.inbound_retention(), (0, 0));
        drop(detached);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn exact_stream_delivery_releases_process_lock_and_retirement_waits_for_callback() {
        use novarocks_execution_types::ExchangeStreamIdentity;
        let (descriptor, _) = descriptor(901, UniqueId::new(91, 92));
        let node = &descriptor.topology().inbound()[0];
        let stream = ExchangeStreamIdentity::try_new(
            node.sources()[0],
            descriptor.identity(),
            descriptor.task_key(),
            node.node_id(),
        )
        .unwrap();
        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::new(descriptor.clone())).unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let delivery_owner = Arc::clone(&capabilities);
        let delivery = std::thread::spawn(move || {
            delivery_owner.with_claimed_stream(stream, |_| {
                assert_eq!(
                    delivery_owner.len(),
                    1,
                    "callback does not hold process lock"
                );
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok::<_, ()>(())
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (closed_tx, closed_rx) = mpsc::channel();
        let close_owner = Arc::clone(&capabilities);
        let close = std::thread::spawn(move || {
            close_owner.close_normally(&descriptor, || closed_tx.send(()).unwrap())
        });
        assert!(closed_rx.recv_timeout(Duration::from_millis(20)).is_err());
        release_tx.send(()).unwrap();
        assert_eq!(delivery.join().unwrap(), Ok(Ok(())));
        close.join().unwrap();
        closed_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(matches!(
            capabilities.claim_stream(stream),
            Err(InboundFrameClaim::NormallyClosed(_))
        ));
    }
}
