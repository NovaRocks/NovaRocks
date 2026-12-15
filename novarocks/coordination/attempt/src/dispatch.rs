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

//! Bounded, fair per-backend dispatch.
//!
//! Every backend keeps four queues, one per [`DispatchLane`]. A weighted round
//! robin releases ordinary work; cancellation has its own control lane and is
//! selected first without debiting ordinary credits. An ordinary lane's weight is its
//! permit count from [`DispatchBudget`], and that lane may never have more
//! operations in flight than it has permits, so a large create burst can
//! neither exhaust the lifecycle permits nor take more than its share of a
//! rotation. That is the whole content of "every task is created
//! concurrently": no plan-depth serial chain, and no unbounded fan-out either.
//!
//! An abort may be pushed to the front of its lane. It never revokes an
//! operation that has already been released: an immutable request that is
//! already on its way keeps its position and converges on its own receipt.

mod batch_pass;
mod emitted;
pub(crate) use batch_pass::{BatchDispatch, BatchDispatchPass};
pub(crate) use emitted::{EmittedMember, PriorReplyRoute};

mod expiry;
pub(crate) use expiry::{ExpiryProgress, QueueExpiryCursor};

use std::collections::{BTreeMap, BTreeSet};

use crate::config::FrozenTransportLimits as TransportBudget;
use crate::config::{DispatchBudget, DispatchLane};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::{OperationKind, OperationShape, TaskOperationId};

use super::error::{CapacityBound, TaskExecutionError};
use crate::effect::{AttemptEffectId, DispatchBatch, OperationIntent};
use crate::input::{QueuedInputGrantRef, SendGeneration};
use crate::intent::TaskOperationQueueRequest;

/// Every lane, in rotation order.
const LANES: [DispatchLane; 4] = [
    DispatchLane::Create,
    DispatchLane::Update,
    DispatchLane::Lifecycle,
    DispatchLane::Control,
];

const fn lane_index(lane: DispatchLane) -> usize {
    match lane {
        DispatchLane::Create => 0,
        DispatchLane::Update => 1,
        DispatchLane::Lifecycle => 2,
        DispatchLane::Control => 3,
    }
}

/// One intent waiting in a bounded queue.
#[derive(Debug)]
struct QueuedOperation {
    intent: OperationIntent,
    queue_permit: QueuedInputGrantRef,
    queued_at: MonotonicInstant,
    queued_bytes: usize,
}

/// One operation that waited past the coordinator queue-residence bound.
///
/// It is reported rather than sent late: the backend would time it out on its
/// own deadline anyway, and failing closed locally keeps the coordinator's own
/// error budget honest.
#[derive(Debug)]
pub struct ExpiredOperation {
    intent: OperationIntent,
    waited: std::time::Duration,
    /// The process reservation remains live until the serial owner consumes
    /// this local failure receipt and rolls back the unsent owner marker.
    _queue_permit: QueuedInputGrantRef,
}

impl ExpiredOperation {
    pub fn operation_id(&self) -> TaskOperationId {
        self.intent.operation_id()
    }

    pub fn kind(&self) -> novarocks_execution_types::OperationKind {
        self.intent.kind()
    }

    pub const fn waited(&self) -> std::time::Duration {
        self.waited
    }

    /// The core must explicitly return the original host grant after its local
    /// expiry verdict. Dropping this passive reference cannot release capacity.
    pub fn into_parts(self) -> (OperationIntent, std::time::Duration, QueuedInputGrantRef) {
        (self.intent, self.waited, self._queue_permit)
    }
}

/// The exact original same-method FIFO prefix selected for one physical send.
struct BatchPrefix {
    items: usize,
    bytes: usize,
    queued_at: MonotonicInstant,
    control_progress: bool,
}

/// An indexed FIFO with original Abort priority. Exact cancellation never
/// scans unrelated retained operations.
#[derive(Debug, Default)]
struct OrderedQueue {
    entries: BTreeMap<i128, QueuedOperation>,
    positions: BTreeMap<TaskOperationId, i128>,
    first: i128,
    last: i128,
}
impl OrderedQueue {
    fn new() -> Self {
        Self::default()
    }
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn len(&self) -> usize {
        self.entries.len()
    }
    fn front(&self) -> Option<&QueuedOperation> {
        self.entries.first_key_value().map(|(_, value)| value)
    }
    fn batch_prefix(
        &self,
        allowance: usize,
        batch_target: usize,
        request_max: usize,
    ) -> Option<BatchPrefix> {
        let head = self.front()?;
        let run = head.intent.backend_run_key();
        let mut prefix = BatchPrefix {
            items: 0,
            bytes: 0,
            queued_at: head.queued_at,
            control_progress: run.0,
        };
        let mut encoded_bytes = 0_usize;
        for entry in self.entries.values().take(allowance) {
            if entry.intent.backend_run_key() != run {
                break;
            }
            let Some(bytes) = prefix.bytes.checked_add(entry.queued_bytes) else {
                break;
            };
            let Some(encoded) = encoded_bytes.checked_add(entry.queue_permit.encoded_bytes())
            else {
                break;
            };
            // A legal head can exceed the grouping target. Subsequent items
            // obey the target and the original method's exact wire limit.
            if prefix.items > 0 && (bytes > batch_target.min(request_max) || encoded > request_max)
            {
                break;
            }
            encoded_bytes = encoded;
            prefix.items += 1;
            prefix.bytes = bytes;
            prefix.queued_at = prefix.queued_at.min(entry.queued_at);
        }
        (prefix.items != 0).then_some(prefix)
    }

    fn get(&self, id: TaskOperationId) -> Option<&QueuedOperation> {
        self.entries.get(self.positions.get(&id)?)
    }
    fn push_front(&mut self, entry: QueuedOperation) {
        self.first = self
            .first
            .checked_sub(1)
            .expect("queue front ordinal exhausted");
        self.insert(self.first, entry);
    }
    fn push_back(&mut self, entry: QueuedOperation) {
        self.last = self
            .last
            .checked_add(1)
            .expect("queue back ordinal exhausted");
        self.insert(self.last, entry);
    }
    fn insert(&mut self, ordinal: i128, entry: QueuedOperation) {
        assert!(
            self.positions
                .insert(entry.intent.operation_id(), ordinal)
                .is_none(),
            "one original queued operation"
        );
        assert!(
            self.entries.insert(ordinal, entry).is_none(),
            "unique queue ordinal"
        );
    }
    fn remove(&mut self, id: TaskOperationId) -> Option<QueuedOperation> {
        self.entries.remove(&self.positions.remove(&id)?)
    }
    fn pop_front(&mut self) -> Option<QueuedOperation> {
        let (_, entry) = self.entries.pop_first()?;
        self.positions
            .remove(&entry.intent.operation_id())
            .expect("original queue position");
        Some(entry)
    }
}

#[derive(Debug)]
struct BackendQueues {
    lanes: [OrderedQueue; 4],
    in_flight: [usize; 4],
    credits: [usize; 4],
    cursor: usize,
    queued_items: usize,
    queued_bytes: usize,
    blocked_dispatch_pass: u64,
}

impl BackendQueues {
    fn new(budget: DispatchBudget) -> Self {
        Self {
            lanes: [
                OrderedQueue::new(),
                OrderedQueue::new(),
                OrderedQueue::new(),
                OrderedQueue::new(),
            ],
            in_flight: [0; 4],
            credits: [
                budget.permits_for(DispatchLane::Create),
                budget.permits_for(DispatchLane::Update),
                budget.permits_for(DispatchLane::Lifecycle),
                budget.permits_for(DispatchLane::Control),
            ],
            cursor: 0,
            queued_items: 0,
            queued_bytes: 0,
            blocked_dispatch_pass: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.lanes.iter().all(OrderedQueue::is_empty)
    }
}

/// Where one released operation went, so its acknowledgement can free its
/// permit again.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct InFlightSlot {
    backend: WorkerProcessId,
    lane: DispatchLane,
    input: QueuedInputGrantRef,
    shape: OperationShape,
    batch: Option<AttemptEffectId>,
    logical_pending: bool,
}

fn batch_allowance(
    queues: &BackendQueues,
    lane: usize,
    budget: DispatchBudget,
    max_items: usize,
) -> usize {
    if LANES[lane] == DispatchLane::Control {
        return max_items;
    }
    budget
        .permits_for(LANES[lane])
        .saturating_sub(queues.in_flight[lane])
        .min(queues.credits[lane])
        .min(max_items)
}

/// Exact carrier ownership for one operation inside the attempt dispatcher.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum DispatchOperationState {
    Queued,
    InFlight,
    Absent,
}

/// Whether one request fits an attempt's own queue bounds.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum LocalQueueCapacity {
    Fits,
    /// This attempt's queue for the request's backend is full.
    TargetFull,
    /// This attempt's total across every backend is full.
    AttemptFull,
}

/// The per-attempt operation send queue.
///
/// It is scoped to one query execution, so its per-backend queues are exactly
/// the protocol's per-query-per-backend queues. Its local bounds protect one
/// attempt. Every ordinary production enqueue also carries a reservation from the
/// process transport supervisor, which is the authority across attempts.
#[derive(Debug)]
pub struct OperationSendQueue {
    budget: DispatchBudget,
    transport: TransportBudget,
    backends: BTreeMap<WorkerProcessId, BackendQueues>,
    rotation: Vec<WorkerProcessId>,
    rotation_cursor: usize,
    dispatch_pass_serial: u64,
    queued_items: usize,
    queued_bytes: usize,
    in_flight: BTreeMap<TaskOperationId, InFlightSlot>,
    emitted: BTreeMap<AttemptEffectId, emitted::EmittedBatch>,
    released_grants: Vec<QueuedInputGrantRef>,
    queued_routes: BTreeMap<TaskOperationId, (WorkerProcessId, usize, MonotonicInstant)>,
    queued_times: BTreeSet<(MonotonicInstant, TaskOperationId)>,
}

impl OperationSendQueue {
    pub fn new(budget: DispatchBudget, transport: TransportBudget) -> Self {
        Self {
            budget,
            transport,
            backends: BTreeMap::new(),
            rotation: Vec::new(),
            rotation_cursor: 0,
            dispatch_pass_serial: 0,
            queued_items: 0,
            queued_bytes: 0,
            in_flight: BTreeMap::new(),
            emitted: BTreeMap::new(),
            released_grants: Vec::new(),
            queued_routes: BTreeMap::new(),
            queued_times: BTreeSet::new(),
        }
    }

    pub(super) fn enqueue_reserved(
        &mut self,
        intent: OperationIntent,
        now: MonotonicInstant,
        queue_permit: QueuedInputGrantRef,
    ) -> Result<(), TaskExecutionError> {
        self.admit(intent, now, false, queue_permit)
    }

    /// Queues one intent ahead of everything waiting on its lane.
    ///
    /// Only a forced stand-down uses this. It reorders the queue; it never
    /// preempts an operation that was already released.
    pub(super) fn enqueue_priority_reserved(
        &mut self,
        intent: OperationIntent,
        now: MonotonicInstant,
        queue_permit: QueuedInputGrantRef,
    ) -> Result<(), TaskExecutionError> {
        self.admit(intent, now, true, queue_permit)
    }

    fn admit(
        &mut self,
        intent: OperationIntent,
        now: MonotonicInstant,
        front: bool,
        queue_permit: QueuedInputGrantRef,
    ) -> Result<(), TaskExecutionError> {
        self.validate_operation_carrier(&intent)?;
        let encoded_limit = self
            .transport
            .request_max_bytes(intent.requires_control_progress());
        if queue_permit.encoded_bytes() > encoded_limit {
            return Err(CapacityBound::OperationBytes {
                limit: encoded_limit,
                actual: queue_permit.encoded_bytes(),
            }
            .into());
        }
        let operation_id = intent.operation_id();
        if self.operation_state(operation_id)? != DispatchOperationState::Absent {
            return Err(TaskExecutionError::Schedule(
                "one operation identity has multiple dispatcher owners".into(),
            ));
        }
        let queued_bytes = intent.queued_bytes();
        let backend = intent.worker_process_id();
        let lane = lane_index(intent.lane());

        let ordinary = !intent.requires_control_progress();
        let per_backend_items = self.transport.max_query_backend_queued_operations();
        let per_backend_bytes = self.transport.max_query_backend_queued_bytes();
        let total_items = self.transport.max_backend_queued_operations();
        let total_bytes = self.transport.max_backend_queued_bytes();
        if ordinary && self.queued_items >= total_items {
            return Err(CapacityBound::BackendOperations { limit: total_items }.into());
        }
        if ordinary && queued_bytes > total_bytes - self.queued_bytes {
            return Err(CapacityBound::BackendBytes { limit: total_bytes }.into());
        }

        let queues = self.backend_entry(backend);
        if ordinary && queues.queued_items >= per_backend_items {
            return Err(CapacityBound::QueryBackendOperations {
                limit: per_backend_items,
            }
            .into());
        }
        if ordinary && queued_bytes > per_backend_bytes - queues.queued_bytes {
            return Err(CapacityBound::QueryBackendBytes {
                limit: per_backend_bytes,
            }
            .into());
        }
        let entry = QueuedOperation {
            intent,
            queue_permit,
            queued_at: now,
            queued_bytes,
        };
        if front {
            queues.lanes[lane].push_front(entry);
        } else {
            queues.lanes[lane].push_back(entry);
        }
        if ordinary {
            queues.queued_items += 1;
            queues.queued_bytes += queued_bytes;
            self.queued_items += 1;
            self.queued_bytes += queued_bytes;
        }
        self.queued_routes
            .insert(operation_id, (backend, lane, now));
        self.queued_times.insert((now, operation_id));
        Ok(())
    }

    /// Validates the one-operation carrier before process admission.
    ///
    /// Production callers use this before asking the shared supervisor for a
    /// reservation; `admit` repeats the same authority check so test and
    /// alternate in-crate callers cannot bypass it.
    pub(super) fn validate_operation_carrier(
        &self,
        intent: &OperationIntent,
    ) -> Result<(), TaskExecutionError> {
        self.validate_queue_request(intent.queue_request())?;
        Ok(())
    }

    /// Whether one request fits this attempt's own queue bounds right now.
    ///
    /// The same bounds `admit` enforces, asked before anything is reserved
    /// or taken. A full per-backend queue refuses only that target; a full
    /// attempt total refuses every target of this attempt alike.
    pub(super) fn local_capacity(&self, request: TaskOperationQueueRequest) -> LocalQueueCapacity {
        if request.requires_control_progress() {
            return LocalQueueCapacity::Fits;
        }
        let queued_bytes = request.queued_bytes();
        if self.queued_items + 1 > self.transport.max_backend_queued_operations()
            || self.queued_bytes + queued_bytes > self.transport.max_backend_queued_bytes()
        {
            return LocalQueueCapacity::AttemptFull;
        }
        let (items, bytes) = self
            .backends
            .get(&request.worker_process_id())
            .map_or((0, 0), |queues| (queues.queued_items, queues.queued_bytes));
        if items + 1 > self.transport.max_query_backend_queued_operations()
            || bytes + queued_bytes > self.transport.max_query_backend_queued_bytes()
        {
            return LocalQueueCapacity::TargetFull;
        }
        LocalQueueCapacity::Fits
    }

    /// Validates a bounded reservation request before an owner retains the
    /// corresponding operation payload.
    pub(super) fn validate_queue_request(
        &self,
        request: TaskOperationQueueRequest,
    ) -> Result<(), TaskExecutionError> {
        if request.requires_control_progress() {
            return Ok(());
        }
        let queued_bytes = request.queued_bytes();
        let operation_limit = self.transport.ordinary_queued_max_bytes;
        if queued_bytes > operation_limit {
            return Err(CapacityBound::OperationBytes {
                limit: operation_limit,
                actual: queued_bytes,
            }
            .into());
        }
        Ok(())
    }

    /// Reports whether an exact operation is still locally queued or has
    /// crossed the process-transport acceptance boundary.
    pub(super) fn operation_state(
        &self,
        operation_id: TaskOperationId,
    ) -> Result<DispatchOperationState, TaskExecutionError> {
        let queued = usize::from(self.queued_routes.contains_key(&operation_id));
        let in_flight = usize::from(self.in_flight.contains_key(&operation_id));
        match queued + in_flight {
            0 => Ok(DispatchOperationState::Absent),
            1 if queued == 1 => Ok(DispatchOperationState::Queued),
            1 => Ok(DispatchOperationState::InFlight),
            _ => Err(TaskExecutionError::Schedule(
                "one operation identity has multiple dispatcher owners".to_owned(),
            )),
        }
    }

    pub(super) fn queued_operation_kind(
        &self,
        operation_id: TaskOperationId,
    ) -> Option<OperationKind> {
        self.queued_entry(operation_id)
            .map(|entry| entry.intent.kind())
    }
    fn queued_entry(&self, operation_id: TaskOperationId) -> Option<&QueuedOperation> {
        let &(backend, lane, _) = self.queued_routes.get(&operation_id)?;
        self.backends.get(&backend)?.lanes[lane].get(operation_id)
    }

    /// Normal drain preserves only the exact close control carried by an
    /// UpdateTask; all ordinary input updates are withdrawn.
    pub(super) fn queued_destination_close(&self, operation_id: TaskOperationId) -> bool {
        self.queued_entry(operation_id)
            .is_some_and(|entry| match &entry.intent {
                OperationIntent::UpdateTask { domains, .. } => domains.iter().all(|domain| {
                    matches!(
                        domain,
                        crate::effect::TaskDomainIntent::CloseExchangeDestination { .. }
                    )
                }),
                _ => false,
            })
    }

    /// Removes one exact operation that has not crossed process transport.
    /// Dropping its queue permit here returns process capacity before the
    /// application effect is resolved by an older generation's receipt.
    pub(super) fn cancel_queued(
        &mut self,
        operation_id: TaskOperationId,
    ) -> Result<OperationIntent, TaskExecutionError> {
        if self.operation_state(operation_id)? != DispatchOperationState::Queued {
            return Err(TaskExecutionError::UnknownOperation);
        }
        let QueuedOperation {
            intent,
            queue_permit,
            ..
        } = self.remove_queued(operation_id)?;
        self.released_grants.push(queue_permit);
        Ok(intent)
    }

    pub(crate) fn has_released_grant(&self) -> bool {
        !self.released_grants.is_empty()
    }

    pub(crate) fn take_released_grant(&mut self) -> Option<QueuedInputGrantRef> {
        self.released_grants.pop()
    }

    fn backend_entry(&mut self, backend: WorkerProcessId) -> &mut BackendQueues {
        if !self.backends.contains_key(&backend) {
            self.backends
                .insert(backend, BackendQueues::new(self.budget));
            self.rotation.push(backend);
        }
        self.backends
            .get_mut(&backend)
            .expect("the backend entry was just inserted")
    }

    /// Removes and reports every operation that waited past the queue
    /// residence bound.
    fn remove_queued(
        &mut self,
        operation_id: TaskOperationId,
    ) -> Result<QueuedOperation, TaskExecutionError> {
        let (backend, lane, at) = self
            .queued_routes
            .remove(&operation_id)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let queues = self
            .backends
            .get_mut(&backend)
            .expect("indexed original backend");
        let entry = queues.lanes[lane]
            .remove(operation_id)
            .expect("indexed original queue entry");
        self.queued_times.remove(&(at, operation_id));
        if !entry.intent.requires_control_progress() {
            queues.queued_items -= 1;
            queues.queued_bytes -= entry.queued_bytes;
            self.queued_items -= 1;
            self.queued_bytes -= entry.queued_bytes;
        }
        Ok(entry)
    }
    pub(crate) fn queue_deadline(&self) -> Option<MonotonicInstant> {
        self.queued_times
            .first()
            .map(|&(at, _)| at.saturating_add(self.transport.coordinator_queue_residence()))
    }
    /// Releases one bounded batch, rotating fairly across backends and lanes.
    pub fn take_batch(&mut self) -> Option<DispatchBatch> {
        if self.rotation.is_empty() {
            return None;
        }
        // Scan control first across the whole attempt. Backend rotation still
        // decides among cancellations, but ordinary work on another backend
        // cannot hide a cancellation from the process control reserve.
        for offset in 0..self.rotation.len() {
            let index = (self.rotation_cursor + offset) % self.rotation.len();
            let backend = self.rotation[index];
            if let Some(batch) = self.take_backend_control_batch(backend) {
                self.rotation_cursor = (index + 1) % self.rotation.len();
                return Some(batch);
            }
        }
        for offset in 0..self.rotation.len() {
            let index = (self.rotation_cursor + offset) % self.rotation.len();
            let backend = self.rotation[index];
            if let Some(batch) = self.take_backend_batch(backend) {
                self.rotation_cursor = (index + 1) % self.rotation.len();
                return Some(batch);
            }
        }
        None
    }

    fn take_backend_batch(&mut self, backend: WorkerProcessId) -> Option<DispatchBatch> {
        let lane = {
            let queues = self.backends.get_mut(&backend)?;
            if queues.is_empty() {
                return None;
            }
            Self::pick_lane(queues, self.budget)?
        };
        self.take_backend_lane_batch(backend, lane)
    }

    fn take_backend_control_batch(&mut self, backend: WorkerProcessId) -> Option<DispatchBatch> {
        self.take_backend_lane_batch(backend, lane_index(DispatchLane::Control))
    }

    fn take_backend_lane_batch(
        &mut self,
        backend: WorkerProcessId,
        lane: usize,
    ) -> Option<DispatchBatch> {
        let queues = self.backends.get(&backend)?;
        let allowance =
            batch_allowance(queues, lane, self.budget, self.transport.max_batch_items());
        let prefix = queues.lanes[lane].batch_prefix(
            allowance,
            self.transport.batch_target_encoded_bytes(),
            self.transport.request_max_bytes(
                queues.lanes[lane]
                    .front()?
                    .intent
                    .requires_control_progress(),
            ),
        )?;
        Some(self.take_batch_prefix(backend, lane, prefix))
    }

    fn take_batch_prefix(
        &mut self,
        backend: WorkerProcessId,
        lane: usize,
        prefix: BatchPrefix,
    ) -> DispatchBatch {
        let queues = self
            .backends
            .get_mut(&backend)
            .expect("same quoted backend");
        let mut operations = Vec::with_capacity(prefix.items);
        let mut queue_permits = Vec::with_capacity(prefix.items);
        for _ in 0..prefix.items {
            let entry = queues.lanes[lane]
                .pop_front()
                .expect("same quoted lane prefix");
            let operation = entry.intent.operation_id();
            self.queued_routes
                .remove(&operation)
                .expect("original queue route");
            self.queued_times.remove(&(entry.queued_at, operation));
            operations.push(entry.intent);
            queue_permits.push(entry.queue_permit);
        }
        if !prefix.control_progress {
            queues.queued_items -= prefix.items;
            queues.queued_bytes -= prefix.bytes;
            self.queued_items -= prefix.items;
            self.queued_bytes -= prefix.bytes;
        }
        queues.cursor = (lane + 1) % LANES.len();
        DispatchBatch::with_queued_at(
            backend,
            LANES[lane],
            operations,
            queue_permits,
            prefix.bytes,
            prefix.queued_at,
        )
    }

    /// Records the exact grant generation beside each occupied lane credit.
    /// Only the receipt or withdrawal of that generation can free it.
    #[cfg(test)]
    pub(crate) fn accept(&mut self, batch: &DispatchBatch) -> Result<(), TaskExecutionError> {
        self.accept_batch(batch, None)
    }

    fn accept_batch(
        &mut self,
        batch: &DispatchBatch,
        effect: Option<AttemptEffectId>,
    ) -> Result<(), TaskExecutionError> {
        let backend = batch.backend();
        let lane = lane_index(batch.lane());
        let queues = self
            .backends
            .get_mut(&backend)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let count = batch.operations.len();
        if count == 0
            || count != batch.queued_inputs.len()
            || batch.control_progress != (batch.lane() == DispatchLane::Control)
            || count > batch_allowance(queues, lane, self.budget, self.transport.max_batch_items())
            || batch.operations.iter().any(|intent| {
                let operation = intent.operation_id();
                self.in_flight.contains_key(&operation)
                    || self.queued_routes.contains_key(&operation)
            })
        {
            return Err(TaskExecutionError::Schedule(
                "transport accepted a batch outside its dispatcher reservation".to_owned(),
            ));
        }
        if !batch.control_progress {
            queues.credits[lane] -= count;
        }
        queues.in_flight[lane] += count;
        for (intent, grant) in batch.operations.iter().zip(&batch.queued_inputs) {
            self.in_flight.insert(
                intent.operation_id(),
                InFlightSlot {
                    backend,
                    lane: batch.lane(),
                    input: *grant,
                    shape: intent.shape(),
                    batch: effect,
                    logical_pending: true,
                },
            );
        }
        Ok(())
    }

    /// Restores an unaccepted batch at the head of its original lane.
    ///
    /// No dispatch permit was consumed, so this is a pure ownership return.
    /// The oldest residence timestamp is retained for every restored item to
    /// prevent repeated process-level backpressure from extending deadlines.
    #[cfg(test)]
    pub(super) fn restore_backpressured(&mut self, batch: DispatchBatch) {
        let backend = batch.backend();
        let lane = lane_index(batch.lane());
        let queued_at = batch.queued_at();
        let batch_queued_bytes = batch.queued_bytes();
        let ordinary = !batch.control_progress;
        let (operations, queue_permits) = batch.into_queue_parts();
        let item_count = operations.len();
        let recomputed_bytes = operations
            .iter()
            .map(OperationIntent::queued_bytes)
            .sum::<usize>();
        assert_eq!(
            batch_queued_bytes, recomputed_bytes,
            "a refused batch must retain its exact queued-byte ownership"
        );
        {
            let queues = self
                .backends
                .get_mut(&backend)
                .expect("restored original backend");
            for (intent, queue_permit) in operations.into_iter().zip(queue_permits).rev() {
                let queued_bytes = intent.queued_bytes();
                let operation_id = intent.operation_id();
                self.queued_routes
                    .insert(operation_id, (backend, lane, queued_at));
                self.queued_times.insert((queued_at, operation_id));
                let entry = QueuedOperation {
                    intent,
                    queue_permit,
                    queued_at,
                    queued_bytes,
                };
                queues.lanes[lane].push_front(entry);
                if ordinary {
                    queues.queued_items += 1;
                    queues.queued_bytes += queued_bytes;
                }
            }
        }
        if ordinary {
            self.queued_items += item_count;
            self.queued_bytes += batch_queued_bytes;
        }
    }

    /// Picks the next lane in weighted rotation.
    ///
    /// A lane is eligible when it has work, has an unused permit, and has a
    /// credit left in this cycle. When every eligible lane has spent its
    /// credits the whole cycle refills, so each lane gets at most its weight
    /// per cycle and every non-empty lane gets at least one.
    fn pick_lane(queues: &mut BackendQueues, budget: DispatchBudget) -> Option<usize> {
        for refill in 0..2 {
            for offset in 0..LANES.len() {
                let lane = (queues.cursor + offset) % LANES.len();
                if queues.lanes[lane].is_empty() {
                    continue;
                }
                if LANES[lane] == DispatchLane::Control {
                    return Some(lane);
                }
                if queues.in_flight[lane] >= budget.permits_for(LANES[lane]) {
                    continue;
                }
                if queues.credits[lane] == 0 {
                    continue;
                }
                return Some(lane);
            }
            if refill == 0 {
                for (index, lane) in LANES.iter().enumerate() {
                    queues.credits[index] = budget.permits_for(*lane);
                }
            }
        }
        None
    }

    /// Retires the dispatcher credit of this physical send. The independent
    /// WC grant and physical reservations remain with the original Source.
    #[cfg(test)]
    pub(crate) fn settle_generation(
        &mut self,
        operation: TaskOperationId,
        generation: SendGeneration,
    ) -> Result<bool, TaskExecutionError> {
        Ok(self
            .retire_generation(operation, generation, None)?
            .is_some())
    }

    /// Returns the original row's logical ownership flag only after releasing
    /// its own credit. Physical exits are independently retained by Source.
    pub(super) fn retire_generation(
        &mut self,
        operation: TaskOperationId,
        generation: SendGeneration,
        kind: Option<OperationKind>,
    ) -> Result<Option<bool>, TaskExecutionError> {
        let Some(slot) = self.in_flight.get(&operation).copied() else {
            return Ok(None);
        };
        if slot.input.generation() != generation {
            return Ok(None);
        }
        if kind.is_some_and(|kind| kind != slot.shape.kind()) {
            return Err(TaskExecutionError::Schedule(
                "reply kind differs from its original dispatch".into(),
            ));
        }
        let queues = self
            .backends
            .get_mut(&slot.backend)
            .expect("original in-flight backend");
        let lane = lane_index(slot.lane);
        queues.in_flight[lane] = queues.in_flight[lane]
            .checked_sub(1)
            .expect("the original in-flight row owns its lane credit");
        self.in_flight.remove(&operation);
        if let Some(effect) = slot.batch {
            self.retire_emitted_member(effect);
        }
        Ok(Some(slot.logical_pending))
    }

    #[cfg(test)]
    pub(super) fn in_flight_generation(
        &self,
        operation: TaskOperationId,
    ) -> Option<SendGeneration> {
        self.in_flight
            .get(&operation)
            .map(|slot| slot.input.generation())
    }

    pub(super) fn tracks_input(
        &self,
        operation: TaskOperationId,
        input: QueuedInputGrantRef,
    ) -> bool {
        self.queued_entry(operation)
            .is_some_and(|row| row.queue_permit == input)
            || self
                .in_flight
                .get(&operation)
                .is_some_and(|row| row.input == input)
    }

    #[cfg(test)]
    pub fn queued_items(&self) -> usize {
        self.queued_routes.len()
    }

    #[cfg(test)]
    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes
            + self
                .backends
                .values()
                .map(|queues| {
                    queues.lanes[lane_index(DispatchLane::Control)]
                        .entries
                        .values()
                        .map(|entry| entry.queued_bytes)
                        .sum::<usize>()
                })
                .sum::<usize>()
    }

    #[cfg(test)]
    pub fn in_flight_operations(&self) -> usize {
        self.in_flight.len()
    }

    #[cfg(test)]
    pub fn lane_in_flight(&self, backend: WorkerProcessId, lane: DispatchLane) -> usize {
        self.backends
            .get(&backend)
            .map_or(0, |queues| queues.in_flight[lane_index(lane)])
    }

    #[cfg(test)]
    pub fn lane_queued(&self, backend: WorkerProcessId, lane: DispatchLane) -> usize {
        self.backends
            .get(&backend)
            .map_or(0, |queues| queues.lanes[lane_index(lane)].len())
    }

    #[cfg(test)]
    pub fn backends(&self) -> impl ExactSizeIterator<Item = WorkerProcessId> + '_ {
        self.rotation.iter().copied()
    }
}

#[cfg(test)]
mod indexed_queue_tests {
    use super::*;
    use crate::{
        ids::{IdSeed, OperationIds},
        start::PayloadRef,
    };
    use novarocks_execution_types::OperationEnvelope;
    use std::{num::NonZeroU64, time::Duration};
    fn limits() -> TransportBudget {
        TransportBudget {
            max_batch_items: 4,
            batch_target_encoded_bytes: 4096,
            ordinary_request_max_bytes: 1_048_576,
            control_request_max_bytes: 1_048_576,
            ordinary_queued_max_bytes: 1_048_576,
            max_query_backend_queued_operations: 1024,
            max_query_backend_queued_bytes: 1_048_576,
            max_backend_queued_operations: 4096,
            max_backend_queued_bytes: 4_194_304,
            coordinator_queue_residence: Duration::from_secs(5),
        }
    }
    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn grant(value: u64) -> QueuedInputGrantRef {
        QueuedInputGrantRef::new(
            NonZeroU64::new(value).unwrap(),
            crate::input::SendGeneration::new(novarocks_coordination_types::AttemptActionId::new(
                NonZeroU64::new(value).unwrap(),
            )),
            64,
        )
    }
    fn operation(value: u64) -> OperationIntent {
        let task = crate::test_support::remote(1);
        let mut ids = OperationIds::new(IdSeed::new(u128::from(value), 1));
        OperationIntent::CreateTask {
            envelope: OperationEnvelope::with_default_wait(ids.issue(), OperationKind::CreateTask),
            identity: task.identity(),
            creation: PayloadRef(NonZeroU64::new(value).unwrap()),
            queued_bytes: 256,
        }
    }
    struct ExpiryBudget(usize);
    impl crate::capacity::StepContext for ExpiryBudget {
        fn charge(&mut self, units: usize) -> bool {
            if units > self.0 {
                false
            } else {
                self.0 -= units;
                true
            }
        }
        fn reserve_queue_stage(
            &mut self,
            _: DispatchLane,
            _: bool,
            _: WorkerProcessId,
            _: usize,
            _: usize,
        ) -> crate::capacity::QueueStage {
            panic!("expiry cannot grant transport capacity")
        }
    }
    #[test]
    fn oversized_operation_is_refused_before_it_enters_the_queue() {
        let transport = TransportBudget {
            ordinary_queued_max_bytes: 255,
            ..limits()
        };
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, transport);
        let oversized = operation(1);
        let id = oversized.operation_id();
        assert_eq!(
            dispatcher.enqueue_reserved(oversized, at(0), grant(1)),
            Err(TaskExecutionError::Capacity(
                CapacityBound::OperationBytes {
                    limit: 255,
                    actual: 256,
                }
            ))
        );
        assert_eq!(
            dispatcher.operation_state(id).unwrap(),
            DispatchOperationState::Absent
        );
        assert_eq!(dispatcher.queued_items(), 0);
        assert_eq!(dispatcher.queue_deadline(), None);
        assert_eq!(dispatcher.take_released_grant(), None);
    }

    #[test]
    fn legal_head_above_the_grouping_target_is_dispatched() {
        let mut dispatcher = OperationSendQueue::new(
            DispatchBudget::DEFAULT,
            TransportBudget {
                batch_target_encoded_bytes: 128,
                ..limits()
            },
        );
        let original = operation(1);
        let id = original.operation_id();
        dispatcher
            .enqueue_reserved(original, at(0), grant(1))
            .unwrap();
        let batch = dispatcher
            .take_batch()
            .expect("legal oversized head progresses");
        assert_eq!(batch.operations().len(), 1);
        assert_eq!(batch.operations()[0].operation_id(), id);
        assert_eq!(batch.queued_bytes(), 256);
    }

    #[test]
    fn batching_obeys_exact_method_bytes_independently_of_queue_bytes() {
        let mut dispatcher = OperationSendQueue::new(
            DispatchBudget::DEFAULT,
            TransportBudget {
                ordinary_request_max_bytes: 600,
                batch_target_encoded_bytes: 4096,
                ..limits()
            },
        );
        for sequence in 1..=2 {
            let input = QueuedInputGrantRef::new(
                NonZeroU64::new(sequence).unwrap(),
                grant(sequence).generation(),
                400,
            );
            dispatcher
                .enqueue_reserved(operation(sequence), at(0), input)
                .unwrap();
        }
        let batch = dispatcher.take_batch().unwrap();
        assert_eq!(
            batch.operations().len(),
            1,
            "two 400-byte wire items exceed 600 despite a 512-byte queue shape"
        );
        assert_eq!(batch.queued_bytes(), 256);
        assert_eq!(dispatcher.queued_items(), 1);
    }

    #[test]
    fn exact_method_overflow_cannot_enter_the_dispatcher() {
        let mut dispatcher = OperationSendQueue::new(
            DispatchBudget::DEFAULT,
            TransportBudget {
                ordinary_request_max_bytes: 300,
                ..limits()
            },
        );
        let input = QueuedInputGrantRef::new(NonZeroU64::MIN, grant(1).generation(), 301);
        assert_eq!(
            dispatcher.enqueue_reserved(operation(1), at(0), input),
            Err(TaskExecutionError::Capacity(
                CapacityBound::OperationBytes {
                    limit: 300,
                    actual: 301
                }
            )),
        );
        assert_eq!(dispatcher.queued_items(), 0);
    }

    #[test]
    fn task_cancel_leaves_update_backlog_first_and_reaches_control_capacity() {
        use crate::effect::TaskDomainIntent;
        use novarocks_execution_types::{CancelReason, CancelTask, ExchangeEdgeId};
        let identity = crate::test_support::remote(1).identity();
        let backend = identity.worker_process_id();
        let mut ids = OperationIds::new(IdSeed::new(91, 1));
        let mut update = |version| OperationIntent::UpdateTask {
            envelope: OperationEnvelope::with_default_wait(ids.issue(), OperationKind::UpdateTask),
            identity,
            domains: std::sync::Arc::from([TaskDomainIntent::OpenExchangeEdges {
                version: novarocks_execution_types::EdgeOpenVersion::FIRST,
                edges: vec![ExchangeEdgeId::new(version).unwrap()],
            }]),
        };
        let first = update(1);
        let second = update(2);
        let cancel = OperationIntent::CancelTask(CancelTask::new(
            ids.issue(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let cancel_id = cancel.operation_id();
        let mut dispatcher =
            OperationSendQueue::new(DispatchBudget::new(1, 1, 1, 1).unwrap(), limits());
        dispatcher
            .enqueue_reserved(first, MonotonicInstant::ORIGIN, grant(1))
            .unwrap();
        let original = dispatcher.take_batch().unwrap();
        dispatcher.accept(&original).unwrap();
        assert_eq!(dispatcher.lane_in_flight(backend, DispatchLane::Update), 1);
        dispatcher
            .enqueue_reserved(second, MonotonicInstant::ORIGIN, grant(2))
            .unwrap();
        dispatcher
            .enqueue_reserved(cancel, MonotonicInstant::ORIGIN, grant(3))
            .unwrap();
        let control = dispatcher
            .take_batch()
            .expect("control precedes the Update backlog");
        assert_eq!(control.operations.len(), 1);
        assert_eq!(control.operations[0].operation_id(), cancel_id);
        assert_eq!(control.operations[0].kind(), OperationKind::CancelTask);
        assert_eq!(control.lane, DispatchLane::Control);
        assert!(control.control_progress);
        dispatcher.accept(&control).unwrap();
        assert_eq!(dispatcher.lane_in_flight(backend, DispatchLane::Control), 1);
        assert_eq!(dispatcher.lane_queued(backend, DispatchLane::Update), 1);
        assert!(
            dispatcher.take_batch().is_none(),
            "the queued Update remains blocked by its original saturated permit"
        );
        assert_eq!(control.queued_inputs.as_ref(), &[grant(3)]);
        assert_eq!(original.queued_inputs.as_ref(), &[grant(1)]);
    }

    #[test]
    fn pure_close_and_cancel_pass_full_ordinary_windows_but_mixed_input_stays_ordinary() {
        use crate::effect::TaskDomainIntent;
        use novarocks_execution_types::{
            CancelReason, CancelTask, DomainVersion, EdgeOpenVersion, ExchangeEdgeId,
        };
        let identity = crate::test_support::remote(1).identity();
        let edge = ExchangeEdgeId::new(1).unwrap();
        let close = TaskDomainIntent::CloseExchangeDestination {
            version: DomainVersion::FIRST,
            edge,
            destination: identity,
        };
        let open = TaskDomainIntent::OpenExchangeEdges {
            version: EdgeOpenVersion::FIRST,
            edges: vec![edge],
        };
        let mut ids = OperationIds::new(IdSeed::new(108, 1));
        let mut update = |domains| OperationIntent::UpdateTask {
            envelope: OperationEnvelope::with_default_wait(ids.issue(), OperationKind::UpdateTask),
            identity,
            domains,
        };
        let mixed = update(std::sync::Arc::from([close.clone(), open]));
        let pure = update(std::sync::Arc::from([close]));
        let cancel = OperationIntent::CancelTask(CancelTask::new(
            ids.issue(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        ));
        assert_eq!(mixed.lane(), DispatchLane::Update);
        assert_eq!(pure.lane(), DispatchLane::Control);
        for process in [false, true] {
            let mut transport = limits();
            transport.max_query_backend_queued_operations = 1;
            if process {
                transport.max_backend_queued_operations = 1;
            }
            let mut dispatcher =
                OperationSendQueue::new(DispatchBudget::new(1, 1, 1, 1).unwrap(), transport);
            dispatcher
                .enqueue_reserved(mixed.clone(), at(0), grant(1))
                .unwrap();
            assert_ne!(
                dispatcher.local_capacity(mixed.queue_request()),
                LocalQueueCapacity::Fits
            );
            for (n, intent) in [(2, &pure), (3, &cancel)] {
                assert_eq!(
                    dispatcher.local_capacity(intent.queue_request()),
                    LocalQueueCapacity::Fits
                );
                let input = QueuedInputGrantRef::control(grant(n).generation(), 64);
                dispatcher
                    .enqueue_reserved(intent.clone(), at(0), input)
                    .unwrap();
                let batch = dispatcher.take_batch().unwrap();
                assert!(batch.control_progress);
                assert_eq!(batch.operations[0].operation_id(), intent.operation_id());
                dispatcher.accept(&batch).unwrap();
            }
            let batch = dispatcher.take_batch().unwrap();
            assert!(!batch.control_progress);
            assert_eq!(batch.operations[0].operation_id(), mixed.operation_id());
        }
    }

    #[test]
    fn small_operations_keep_grouping_at_the_target_without_losing_the_next_head() {
        use novarocks_execution_types::{CancelReason, CancelTask};
        let identity = crate::test_support::remote(1).identity();
        let mut ids = OperationIds::new(IdSeed::new(92, 1));
        let operations = (0..3)
            .map(|_| {
                OperationIntent::CancelTask(CancelTask::new(
                    ids.issue(),
                    identity,
                    CancelReason::UpstreamNoLongerNeeded,
                ))
            })
            .collect::<Vec<_>>();
        let expected = operations
            .iter()
            .map(OperationIntent::operation_id)
            .collect::<Vec<_>>();
        let mut transport = limits();
        transport.batch_target_encoded_bytes = 2 * operations[0].queued_bytes();
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, transport);
        for (index, original) in operations.into_iter().enumerate() {
            dispatcher
                .enqueue_reserved(original, MonotonicInstant::ORIGIN, grant(index as u64 + 1))
                .unwrap();
        }
        let first = dispatcher.take_batch().unwrap();
        assert_eq!(
            first
                .operations
                .iter()
                .map(OperationIntent::operation_id)
                .collect::<Vec<_>>(),
            expected[..2]
        );
        assert_eq!(first.queued_inputs.as_ref(), &[grant(1), grant(2)]);
        let last = dispatcher.take_batch().unwrap();
        assert_eq!(last.operations[0].operation_id(), expected[2]);
        assert_eq!(last.queued_inputs.as_ref(), &[grant(3)]);
        assert!(dispatcher.take_batch().is_none());
    }

    use crate::capacity::{QueueStage, ReservationToken, StepContext};
    struct BatchTurn {
        left: usize,
        quote: Option<(DispatchLane, bool, WorkerProcessId, usize, usize)>,
    }

    impl StepContext for BatchTurn {
        fn charge(&mut self, units: usize) -> bool {
            let Some(left) = self.left.checked_sub(units) else {
                return false;
            };
            self.left = left;
            true
        }

        fn reserve_queue_stage(
            &mut self,
            lane: DispatchLane,
            control: bool,
            backend: WorkerProcessId,
            items: usize,
            bytes: usize,
        ) -> QueueStage {
            assert!(
                self.quote
                    .replace((lane, control, backend, items, bytes))
                    .is_none()
            );
            QueueStage::Granted(ReservationToken(NonZeroU64::MIN))
        }
    }

    #[test]
    fn cancelling_a_producer_does_not_release_its_update_permit_to_another_task() {
        use crate::effect::{EffectBody, TaskDomainIntent};
        use novarocks_execution_types::{
            CancelReason, CancelTask, EdgeOpenVersion, ExchangeEdgeId, TaskId,
        };

        let graph = crate::stage::demand::tests::graph();
        let a = graph.task(TaskId::new(4).unwrap()).unwrap().identity();
        let b = graph.task(TaskId::new(2).unwrap()).unwrap().identity();
        let backend = a.worker_process_id();
        assert_eq!(backend, b.worker_process_id());
        let mut ids = OperationIds::new(IdSeed::new(92, 1));
        let mut update = |identity, edge| OperationIntent::UpdateTask {
            envelope: OperationEnvelope::with_default_wait(ids.issue(), OperationKind::UpdateTask),
            identity,
            domains: std::sync::Arc::from([TaskDomainIntent::OpenExchangeEdges {
                version: EdgeOpenVersion::FIRST,
                edges: vec![ExchangeEdgeId::new(edge).unwrap()],
            }]),
        };
        let first = update(a, 4);
        let second = update(b, 2);
        let cancel = OperationIntent::CancelTask(CancelTask::new(
            ids.issue(),
            a,
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let mut queue = OperationSendQueue::new(DispatchBudget::new(1, 1, 1, 1).unwrap(), limits());
        let emit = |queue: &mut OperationSendQueue, sequence, expected: &OperationIntent| {
            let mut turn = BatchTurn {
                left: BatchDispatchPass::max_batch_units(4).unwrap(),
                quote: None,
            };
            let effect = grant(sequence).generation().admission_effect();
            let BatchDispatch::Ready(emitted) = BatchDispatchPass::new()
                .advance(queue, effect, &mut turn, |_| Ok(()))
                .unwrap()
            else {
                panic!("expected the next send")
            };
            let EffectBody::SendBatch { batch, reservation } = emitted.body else {
                panic!("expected SendBatch")
            };
            assert_eq!(batch.operations.len(), 1);
            assert_eq!(batch.operations[0].operation_id(), expected.operation_id());
            assert_eq!(
                reservation.is_some(),
                expected.lane() == DispatchLane::Update
            );
            assert_eq!(turn.quote.is_some(), reservation.is_some());
        };
        queue
            .enqueue_reserved(first.clone(), at(0), grant(1))
            .unwrap();
        emit(&mut queue, 11, &first);
        queue
            .enqueue_reserved(second.clone(), at(0), grant(2))
            .unwrap();
        queue
            .enqueue_reserved(
                cancel.clone(),
                at(0),
                QueuedInputGrantRef::control(grant(3).generation(), 64),
            )
            .unwrap();
        emit(&mut queue, 12, &cancel);
        assert_eq!(queue.lane_in_flight(backend, DispatchLane::Control), 1);
        assert_eq!(queue.lane_in_flight(backend, DispatchLane::Update), 1);
        assert_eq!(queue.lane_queued(backend, DispatchLane::Update), 1);
        assert!(
            queue
                .settle_generation(cancel.operation_id(), grant(3).generation())
                .unwrap()
        );
        assert_eq!(queue.lane_in_flight(backend, DispatchLane::Control), 0);
        assert!(queue.take_batch().is_none());
        assert!(
            queue
                .settle_generation(first.operation_id(), grant(1).generation())
                .unwrap()
        );
        emit(&mut queue, 13, &second);
    }

    #[test]
    fn bounded_dispatch_sends_a_whole_configured_control_batch() {
        use crate::effect::EffectBody;
        use novarocks_execution_types::{CancelReason, CancelTask};

        let count = 32;
        let mut dispatcher = OperationSendQueue::new(
            DispatchBudget::new(count, count, count, 1).unwrap(),
            TransportBudget {
                max_batch_items: count,
                batch_target_encoded_bytes: 32_768,
                ..limits()
            },
        );
        let identity = crate::test_support::remote(1).identity();
        let mut operations = Vec::new();
        let mut inputs = Vec::new();
        let mut bytes = 0;
        for index in 1..=count {
            let input = grant(index as u64);
            let mut ids = OperationIds::new(IdSeed::new(index as u128, 1));
            let cancel = OperationIntent::CancelTask(CancelTask::new(
                ids.issue(),
                novarocks_execution_types::TaskIdentity::new(
                    identity.query_execution_id(),
                    identity.stage_id(),
                    novarocks_execution_types::TaskId::new(index as u32).unwrap(),
                    identity.worker_process_id(),
                ),
                CancelReason::UpstreamNoLongerNeeded,
            ));
            bytes += cancel.queued_bytes();
            operations.push(cancel.operation_id());
            inputs.push(input);
            dispatcher.enqueue_reserved(cancel, at(0), input).unwrap();
        }
        let mut turn = BatchTurn {
            left: BatchDispatchPass::max_batch_units(count).unwrap(),
            quote: None,
        };
        let effect = grant(100).generation().admission_effect();
        let BatchDispatch::Ready(emitted) = BatchDispatchPass::new()
            .advance(&mut dispatcher, effect, &mut turn, |_| Ok(()))
            .unwrap()
        else {
            panic!("the configured atomic step must emit the whole backend batch");
        };
        let EffectBody::SendBatch { batch, reservation } = emitted.body else {
            panic!("expected the exact Send batch");
        };
        assert!(reservation.is_none());
        assert!(turn.quote.is_none());
        assert_eq!(batch.queued_bytes, bytes);
        assert_eq!(
            batch
                .operations
                .iter()
                .map(OperationIntent::operation_id)
                .collect::<Vec<_>>(),
            operations,
        );
        assert_eq!(batch.queued_inputs.as_ref(), inputs);
        assert_eq!(dispatcher.queued_items(), 0);
        assert_eq!(dispatcher.in_flight_operations(), count);
        assert_eq!(
            dispatcher.lane_in_flight(identity.worker_process_id(), DispatchLane::Control),
            count
        );
    }

    #[test]
    fn exact_cancellation_keeps_surrounding_fifo_and_returns_only_original_grant() {
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        for value in 1..=100 {
            dispatcher
                .enqueue_reserved(operation(value), at(0), grant(value))
                .unwrap();
        }
        assert_eq!(
            dispatcher
                .cancel_queued(operation(51).operation_id())
                .unwrap()
                .operation_id(),
            operation(51).operation_id()
        );
        assert_eq!(dispatcher.take_released_grant(), Some(grant(51)));
        assert_eq!(dispatcher.take_released_grant(), None);
        let mut expected = (1..=100).filter(|value| *value != 51);
        while let Some(batch) = dispatcher.take_batch() {
            dispatcher.accept(&batch).unwrap();
            for (intent, original_grant) in batch.operations.iter().zip(batch.queued_inputs.iter())
            {
                let next = expected.next().unwrap();
                assert_eq!(intent.operation_id(), operation(next).operation_id());
                assert_eq!(*original_grant, grant(next));
                assert!(
                    dispatcher
                        .settle_generation(intent.operation_id(), original_grant.generation())
                        .unwrap()
                );
            }
        }
        assert_eq!(expected.next(), None);
        assert_eq!(dispatcher.queued_items(), 0);
        assert_eq!(dispatcher.queue_deadline(), None);
    }
    #[test]
    fn oldest_expiry_is_not_hidden_by_new_priority_head() {
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        dispatcher
            .enqueue_reserved(operation(1), at(0), grant(1))
            .unwrap();
        dispatcher
            .enqueue_priority_reserved(operation(2), at(4), grant(2))
            .unwrap();
        assert_eq!(dispatcher.queue_deadline(), Some(at(5)));
        let mut cursor = QueueExpiryCursor::new(at(5));
        let ExpiryProgress::Expired(expired) =
            cursor.advance(&mut dispatcher, &mut ExpiryBudget(32))
        else {
            panic!("original expired tail behind a younger priority head")
        };
        let (intent, waited, original_grant) = expired.into_parts();
        assert_eq!(intent.operation_id(), operation(1).operation_id());
        assert_eq!(waited, Duration::from_secs(5));
        assert_eq!(original_grant, grant(1));
        assert!(matches!(
            cursor.advance(&mut dispatcher, &mut ExpiryBudget(32)),
            ExpiryProgress::Complete
        ));
        assert_eq!(dispatcher.queue_deadline(), Some(at(9)));
        let batch = dispatcher.take_batch().unwrap();
        assert_eq!(
            batch.operations[0].operation_id(),
            operation(2).operation_id()
        );
    }
    #[test]
    fn refused_batch_keeps_identity_and_original_residence_before_atomic_acceptance() {
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        for value in 1..=4 {
            dispatcher
                .enqueue_reserved(operation(value), at(value), grant(value))
                .unwrap();
        }
        let batch = dispatcher.take_batch().unwrap();
        assert_eq!(dispatcher.queue_deadline(), None);
        assert_eq!(dispatcher.in_flight_operations(), 0);
        dispatcher.restore_backpressured(batch);
        assert_eq!(dispatcher.queue_deadline(), Some(at(6)));
        let batch = dispatcher.take_batch().unwrap();
        dispatcher.accept(&batch).unwrap();
        assert_eq!(dispatcher.in_flight_operations(), 4);
        for (index, intent) in batch.operations.iter().enumerate() {
            assert_eq!(
                intent.operation_id(),
                operation(index as u64 + 1).operation_id()
            );
            assert_eq!(
                dispatcher.operation_state(intent.operation_id()).unwrap(),
                DispatchOperationState::InFlight
            );
            assert!(
                dispatcher
                    .settle_generation(
                        intent.operation_id(),
                        batch.queued_inputs[index].generation()
                    )
                    .unwrap()
            );
        }
        assert_eq!(dispatcher.in_flight_operations(), 0);
    }

    #[test]
    fn late_result_cannot_spend_the_replays_lane_credit() {
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        let request = operation(1);
        let id = request.operation_id();
        let backend = request.worker_process_id();
        let lane = request.lane();
        let first = grant(1);
        let replay = grant(2);
        dispatcher
            .enqueue_reserved(request.clone(), at(1), first)
            .unwrap();
        let batch = dispatcher.take_batch().unwrap();
        dispatcher.accept(&batch).unwrap();
        assert!(
            dispatcher
                .settle_generation(id, first.generation())
                .unwrap()
        );
        dispatcher.enqueue_reserved(request, at(2), replay).unwrap();

        // An older result owns neither the queued replay nor its later
        // in-flight credit, even though the operation identity is unchanged.
        assert!(
            !dispatcher
                .settle_generation(id, first.generation())
                .unwrap()
        );
        assert_eq!(
            dispatcher.operation_state(id).unwrap(),
            DispatchOperationState::Queued
        );
        let batch = dispatcher.take_batch().unwrap();
        assert_eq!(batch.queued_inputs.as_ref(), &[replay]);
        dispatcher.accept(&batch).unwrap();
        assert!(
            !dispatcher
                .settle_generation(id, first.generation())
                .unwrap()
        );
        assert_eq!(dispatcher.lane_in_flight(backend, lane), 1);
        assert!(
            dispatcher
                .settle_generation(id, replay.generation())
                .unwrap()
        );
        assert!(
            !dispatcher
                .settle_generation(id, replay.generation())
                .unwrap()
        );
        assert_eq!(dispatcher.lane_in_flight(backend, lane), 0);
    }

    #[test]
    fn dispatch_yield_and_capacity_refusal_keep_the_original_fifo_until_one_send() {
        struct Turn {
            left: usize,
            reservation: QueueStage,
            blocked: Option<WorkerProcessId>,
            requests: Vec<(DispatchLane, bool, WorkerProcessId, usize, usize)>,
        }
        impl StepContext for Turn {
            fn charge(&mut self, units: usize) -> bool {
                let Some(left) = self.left.checked_sub(units) else {
                    return false;
                };
                self.left = left;
                true
            }
            fn reserve_queue_stage(
                &mut self,
                lane: DispatchLane,
                control: bool,
                backend: WorkerProcessId,
                items: usize,
                bytes: usize,
            ) -> QueueStage {
                self.requests.push((lane, control, backend, items, bytes));
                if self.blocked == Some(backend) {
                    QueueStage::TargetFull(backend)
                } else {
                    self.reservation
                }
            }
        }

        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        let first = operation(1);
        let backend = first.worker_process_id();
        let first_id = first.operation_id();
        let second = operation(2);
        let second_id = second.operation_id();
        dispatcher.enqueue_reserved(first, at(1), grant(1)).unwrap();
        dispatcher
            .enqueue_reserved(second, at(2), grant(2))
            .unwrap();

        let mut pass = BatchDispatchPass::new();
        let mut turn = Turn {
            left: 2,
            reservation: QueueStage::TargetFull(backend),
            blocked: None,
            requests: Vec::new(),
        };
        assert!(matches!(
            pass.advance(
                &mut dispatcher,
                grant(17).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap(),
            BatchDispatch::Yield
        ));
        assert!(turn.requests.is_empty());
        assert_eq!(dispatcher.queued_items(), 2);

        turn.left = 14;
        assert!(matches!(
            pass.advance(
                &mut dispatcher,
                grant(17).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap(),
            BatchDispatch::Blocked
        ));
        assert_eq!(
            turn.requests,
            [(DispatchLane::Create, false, backend, 2, 512)]
        );
        assert_eq!(dispatcher.in_flight_operations(), 0);
        assert_eq!(dispatcher.queued_entry(first_id).unwrap().queued_at, at(1));
        assert_eq!(dispatcher.queued_entry(second_id).unwrap().queued_at, at(2));

        let token = ReservationToken(NonZeroU64::new(17).unwrap());
        turn.left = 16;
        turn.reservation = QueueStage::Granted(token);
        let BatchDispatch::Ready(effect) = pass
            .advance(
                &mut dispatcher,
                grant(17).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap()
        else {
            panic!("the original grant and exact FIFO should be released");
        };
        assert_eq!(effect.id, grant(17).generation().admission_effect());
        let crate::effect::EffectBody::SendBatch { batch, reservation } = effect.body else {
            panic!("the reserved batch must keep its original effect");
        };
        assert_eq!(reservation, Some(token));
        assert_eq!(batch.operations[0].operation_id(), first_id);
        assert_eq!(batch.operations[1].operation_id(), second_id);
        assert_eq!(batch.queued_inputs.as_ref(), &[grant(1), grant(2)]);
        assert_eq!(dispatcher.queued_items(), 0);
        assert_eq!(dispatcher.in_flight_operations(), 2);
        assert!(matches!(
            pass.advance(
                &mut dispatcher,
                grant(17).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap(),
            BatchDispatch::Empty
        ));
        assert_eq!(turn.requests.len(), 2);

        // A refused target stays parked through a successful batch for a
        // different target. It does not consume another reservation call.
        let mut dispatcher = OperationSendQueue::new(DispatchBudget::DEFAULT, limits());
        dispatcher
            .enqueue_reserved(operation(1), at(1), grant(1))
            .unwrap();
        let mut healthy = operation(2);
        let OperationIntent::CreateTask { identity, .. } = &mut healthy else {
            unreachable!()
        };
        *identity = crate::test_support::remote(2).identity();
        let healthy_backend = healthy.worker_process_id();
        dispatcher
            .enqueue_reserved(healthy, at(2), grant(2))
            .unwrap();
        turn.left = 32;
        turn.requests.clear();
        turn.blocked = Some(backend);
        let BatchDispatch::Ready(effect) = pass
            .advance(
                &mut dispatcher,
                grant(17).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap()
        else {
            panic!("the healthy target advances in the same pass");
        };
        let crate::effect::EffectBody::SendBatch { batch, .. } = effect.body else {
            unreachable!()
        };
        assert_eq!(batch.backend(), healthy_backend);
        assert!(matches!(
            pass.advance(
                &mut dispatcher,
                grant(18).generation().admission_effect(),
                &mut turn,
                |_| Ok(()),
            )
            .unwrap(),
            BatchDispatch::Blocked
        ));
        assert_eq!(
            turn.requests.iter().map(|r| r.2).collect::<Vec<_>>(),
            [backend, healthy_backend]
        );
        assert!(dispatcher.tracks_input(first_id, grant(1)));
    }

    mod original_pressure_tests;
}
