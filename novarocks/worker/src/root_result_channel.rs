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

//! One context-owned root stream. Task retirement does not close this owner.
//! ACKs retire queue capacity. Actual aliases retain their allocation and Task attribution.

// Design: ADR-0365 (docs/adr/ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md)
use bytes::Bytes;
use std::collections::VecDeque;
use std::num::NonZeroU64;
#[cfg(novarocks_dev_controls)]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

use novarocks_execution::runtime::observable::Observable;
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime::task::io::RootResultWriteSpec;
use novarocks_execution::runtime::task::io::buffer_pressure::BufferPressure;
use novarocks_execution_types::ordered_retained_stream::{
    OfferOutcome, OrderedRetainedStream, RetainedItemKind, RetainedStreamSnapshot, StreamError,
};
/// One read in flight plus the response still retained by the transport.
pub const ROOT_LIVE_SEND_HOLDERS: u64 = 2;
use novarocks_execution_types::root_lifetime::RootRetentionClose;
use novarocks_execution_types::root_result::{
    RootReadOutcome, RootResultData, RootResultEnd, RootResultRead, RootResultReply,
};
use novarocks_memory::MemoryTrackingContext;
use novarocks_result_types::{RootOutputKind, RootProfileV1};
use tokio::sync::Notify;

/// Root ownership at one moment, read under the channel lock. A response the
/// transport is still writing appears in `deliveries` only.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RootOwnershipSnapshot {
    pub channels: usize,
    pub terminal_task_records: usize,
    pub ends_published: usize,
    pub ends_acknowledged: usize,
    pub sealed: usize,
    pub data_positions: usize,
    pub payload_bytes: usize,
    pub segments: usize,
    pub deliveries: usize,
    pub queued_bytes: usize,
    pub watermark_bytes: usize,
    pub output_blocked: usize,
    pub pool_blocked: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootOwnershipSnapshotError {
    RegistryPoisoned,
    ChannelPoisoned,
}

impl std::fmt::Display for RootOwnershipSnapshotError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::RegistryPoisoned => "root ownership registry mutex poisoned",
            Self::ChannelPoisoned => "root ownership channel mutex poisoned",
        })
    }
}
impl std::error::Error for RootOwnershipSnapshotError {}

impl RootOwnershipSnapshot {
    pub(crate) fn try_add(&mut self, other: Self) -> Option<()> {
        self.channels = self.channels.checked_add(other.channels)?;
        self.terminal_task_records = self
            .terminal_task_records
            .checked_add(other.terminal_task_records)?;
        self.ends_published = self.ends_published.checked_add(other.ends_published)?;
        self.ends_acknowledged = self
            .ends_acknowledged
            .checked_add(other.ends_acknowledged)?;
        self.sealed = self.sealed.checked_add(other.sealed)?;
        self.data_positions = self.data_positions.checked_add(other.data_positions)?;
        self.payload_bytes = self.payload_bytes.checked_add(other.payload_bytes)?;
        self.segments = self.segments.checked_add(other.segments)?;
        self.deliveries = self.deliveries.checked_add(other.deliveries)?;
        self.queued_bytes = self.queued_bytes.checked_add(other.queued_bytes)?;
        self.watermark_bytes = self.watermark_bytes.checked_add(other.watermark_bytes)?;
        self.output_blocked = self.output_blocked.checked_add(other.output_blocked)?;
        self.pool_blocked = self.pool_blocked.checked_add(other.pool_blocked)?;

        Some(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootChannelError {
    Identity,
    Closed,
    Capacity(RootCapacityRefusal),
    Backing(novarocks_execution_types::failure::SharedFailureCause),
    Execution(novarocks_execution::runtime::task::ExecutionFailure),
    Record(novarocks_execution_types::root_result::RootResultError),
    Payload,
    Stream(StreamError),
}
#[derive(Debug)]
struct RootRowCountOverflow {
    committed: u64,
    requested: u64,
}
impl std::fmt::Display for RootRowCountOverflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "root output row count exceeds its u64 carrier: {} + {}",
            self.committed, self.requested
        )
    }
}
impl std::error::Error for RootRowCountOverflow {}
impl novarocks_execution_types::failure::FailureProjection for RootRowCountOverflow {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        FailureFact::new(FailureClass::Representation, R::RootOutputRowCount.reason())
            .with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::WORKER,
                    code: std::num::NonZeroU16::new(1).unwrap(),
                },
                required: u64::try_from(u128::from(self.committed) + u128::from(self.requested))
                    .ok(),
                extent_limit: Some(u64::MAX),
                representable_prefix: None,
            })
    }
}

impl std::fmt::Display for RootChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stream(error) => error.fmt(f),
            _ => write!(f, "bounded root channel rejected operation: {self:?}"),
        }
    }
}
impl std::error::Error for RootChannelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stream(cause) => Some(cause),
            Self::Capacity(cause) => Some(cause),
            Self::Backing(cause) => Some(cause),
            Self::Execution(cause) => Some(cause),
            Self::Record(cause) => Some(cause),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootChannelError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        let (class, reason) = match self {
            Self::Stream(cause) => return cause.failure_fact(),
            Self::Capacity(cause) => return cause.failure_fact(),
            Self::Backing(cause) => return cause.failure_fact(),
            Self::Execution(cause) => return cause.failure_fact(),
            Self::Record(cause) => return cause.failure_fact(),
            Self::Closed => return FailureFact::stop_observation(R::RootChannelClosed.reason()),
            Self::Identity => (FailureClass::Data, R::RootReadIdentity),
            Self::Payload => (FailureClass::Invariant, R::RootPayloadContract),
        };
        FailureFact::new(class, reason.reason())
    }
}
impl RootChannelError {
    /// The writer could not grow its unpublished segment.
    pub fn segment_backing(requested: usize, source: std::collections::TryReserveError) -> Self {
        Self::reserve_backing(
            "segment",
            novarocks_execution_types::failure::ResourceDimension::Bytes,
            requested,
            source,
        )
    }
    /// The producer's row total no longer fits the carrier of End.
    pub fn row_count(committed: u64, requested: u64) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                RootRowCountOverflow {
                    committed,
                    requested,
                },
            ),
        )
    }
    pub fn into_execution(self) -> novarocks_execution::runtime::task::ExecutionFailure {
        match self {
            Self::Execution(cause) => cause,
            other => novarocks_execution::runtime::task::ExecutionFailure::from_domain(other),
        }
    }
    fn coverage(cause: novarocks_memory::lane::CoverageError) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                novarocks_memory_failure::CoverageFailure(cause),
            ),
        )
    }

    fn reserve_backing(
        operation: &'static str,
        dimension: novarocks_execution_types::failure::ResourceDimension,
        requested: usize,
        source: std::collections::TryReserveError,
    ) -> Self {
        Self::Backing(novarocks_execution_types::failure::SharedFailureCause::new(
            RootBackingRefusal {
                operation,
                dimension,
                requested,
                source,
            },
        ))
    }
}
/// A refusal of a live send position or actual backing coverage.
/// It grants no allocation authority and makes no physical allocation claim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootCapacityRefusal(novarocks_execution_types::failure::ResourceFacts);
impl RootCapacityRefusal {
    pub const fn resource_facts(&self) -> novarocks_execution_types::failure::ResourceFacts {
        self.0
    }

    fn positions(limit: usize, committed: usize) -> Self {
        Self::facts(
            novarocks_execution_types::failure::ResourceDimension::Positions,
            Some(1),
            Some(limit),
            Some(committed),
            Some(novarocks_execution_types::failure::ResourceScope::Task),
        )
    }

    fn facts(
        dimension: novarocks_execution_types::failure::ResourceDimension,
        requested: Option<usize>,
        limit: Option<usize>,
        committed: Option<usize>,
        scope: Option<novarocks_execution_types::failure::ResourceScope>,
    ) -> Self {
        use novarocks_execution_types::failure::*;
        Self(ResourceFacts {
            dimension,
            request_scope: Some(ResourceScope::Request),
            constraint_scope: scope,
            requested: requested.and_then(|n| u64::try_from(n).ok()),
            required_growth: None,
            limit: limit.and_then(|n| u64::try_from(n).ok()),
            committed: committed.and_then(|n| u64::try_from(n).ok()),
            live: None,
        })
    }
}
impl std::fmt::Display for RootCapacityRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "root capacity refused {:?}: requested={:?} committed={:?} limit={:?}",
            self.0.dimension, self.0.requested, self.0.committed, self.0.limit
        )
    }
}
impl std::error::Error for RootCapacityRefusal {}
impl novarocks_execution_types::failure::FailureProjection for RootCapacityRefusal {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Resource,
            crate::failure_reason::WorkerFailureReason::RootCapacity.reason(),
        )
        .with_resource(self.0)
    }
}
#[derive(Debug)]
struct RootBackingRefusal {
    operation: &'static str,
    dimension: novarocks_execution_types::failure::ResourceDimension,
    requested: usize,
    source: std::collections::TryReserveError,
}
impl std::fmt::Display for RootBackingRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "root {} backing could not reserve {} {:?}: {}",
            self.operation, self.requested, self.dimension, self.source
        )
    }
}
impl std::error::Error for RootBackingRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootBackingRefusal {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Resource,
            crate::failure_reason::WorkerFailureReason::RootBackingReservation.reason(),
        )
        .with_resource(ResourceFacts {
            dimension: self.dimension,
            requested: u64::try_from(self.requested).ok(),
            request_scope: Some(ResourceScope::Request),
            constraint_scope: None,
            required_growth: None,
            limit: None,
            live: None,
            committed: None,
        })
    }
}
impl From<StreamError> for RootChannelError {
    fn from(error: StreamError) -> Self {
        Self::Stream(error)
    }
}

/// One retained segment. The newest one stays open until a reader is offered
/// it, so that small batches nobody has read yet share one segment.
struct QueuedData {
    sequence: NonZeroU64,
    body: SegmentBody,
    /// Actual allocation, not the encoded length.
    capacity: usize,
    /// Set when End was published together with this segment.
    end: Option<RootResultEnd>,
}
enum SegmentBody {
    Open(Vec<u8>),
    Frozen(Bytes),
}
impl QueuedData {
    /// The first offer fixes the content. Every replay shares it.
    fn freeze(&mut self) -> Bytes {
        if let SegmentBody::Open(bytes) = &mut self.body {
            self.body = SegmentBody::Frozen(Bytes::from(std::mem::take(bytes)));
        }
        match &self.body {
            SegmentBody::Frozen(bytes) => bytes.clone(),
            SegmentBody::Open(_) => unreachable!("an offered segment is frozen"),
        }
    }
}

struct ChannelState {
    stream: OrderedRetainedStream,
    payloads: VecDeque<QueuedData>,
    /// Actual allocations of the segments nobody acknowledged yet.
    queued_bytes: usize,
    /// Why the Sink last parked, for the gauges only.
    output_blocked: bool,
    pool_blocked: bool,
    end: Option<RootResultEnd>,
    /// The node execution owns this channel. It is no readable route before.
    adopted: bool,
    /// The writer is gone. Published segments stay readable.
    stopped: bool,
    closed: Option<RootRetentionClose>,
}

struct Retirement {
    accepted: u64,
    #[cfg(novarocks_dev_controls)]
    first: u64,
    count: usize,
    #[cfg(novarocks_dev_controls)]
    queued: usize,
    #[cfg(novarocks_dev_controls)]
    at: std::time::Instant,
}

impl ChannelState {
    /// The open tail, when no reader was offered it and `added` more bytes
    /// still fit one segment.
    fn extensible_tail(&mut self, added: usize) -> Option<(&mut Vec<u8>, &mut usize)> {
        let offered = self.stream.snapshot().offered_through;
        let tail = self.payloads.back_mut()?;
        if tail.sequence.get() <= offered {
            return None;
        }
        match &mut tail.body {
            SegmentBody::Open(bytes) if bytes.len() + added <= RootProfileV1::SEGMENT_BYTES => {
                Some((bytes, &mut tail.capacity))
            }
            _ => None,
        }
    }

    fn acknowledge_and_retire(&mut self, consumed: u64) -> Result<Retirement, RootChannelError> {
        let ack = self.stream.acknowledge(consumed)?;
        let count = ack.retired_data_positions;
        // An earlier reader may still be releasing its acknowledged prefix.
        // Only the current transition retires bytes, once per queue entry.
        let start = self.payloads.len() - self.stream.snapshot().data_positions - count;
        #[cfg(novarocks_dev_controls)]
        let mut first = 0;
        if count > 0 {
            #[cfg(novarocks_dev_controls)]
            {
                first = self.payloads[start].sequence.get();
            }
            for entry in self.payloads.range(start..start + count) {
                self.queued_bytes -= entry.capacity;
            }
        }
        Ok(Retirement {
            accepted: ack.accepted_consumed,
            #[cfg(novarocks_dev_controls)]
            first,
            count,
            #[cfg(novarocks_dev_controls)]
            queued: self.queued_bytes,
            #[cfg(novarocks_dev_controls)]
            at: std::time::Instant::now(),
        })
    }
}

/// Segments detached by a seal. The holder destroys them outside every lock
/// and then wakes whoever waited on the channel.
#[must_use = "finish_seal destroys the segments and wakes the waiters"]
pub struct SealedSegments(Option<VecDeque<QueuedData>>);

pub struct RootResultChannel {
    #[cfg(novarocks_dev_controls)]
    progress: OnceLock<(
        Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        std::time::Instant,
    )>,
    spec: RootResultWriteSpec,
    pressure: BufferPressure,
    memory: Option<MemoryTrackingContext>,
    /// Wakes the Sink: an acknowledged prefix, a recovered pool or a seal.
    writable: Arc<Observable>,
    /// Wakes waiting reads: new content, the end of production or a seal.
    changed: Notify,
    /// Responses of this channel the transport still holds.
    positions: AtomicUsize,
    state: Mutex<ChannelState>,
}
impl RootResultChannel {
    #[cfg(novarocks_dev_controls)]
    pub fn observe_queue(
        &self,
        observer: Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        origin: std::time::Instant,
    ) {
        self.progress
            .set((observer, origin))
            .expect("original Root progress observation");
    }

    #[cfg(novarocks_dev_controls)]
    fn record_progress(
        &self,
        event: &str,
        sequence: u64,
        accepted: u64,
        at: std::time::Instant,
        queued_bytes: usize,
    ) {
        let Some((observer, origin)) = self.progress.get() else {
            return;
        };
        if !observer.is_active() {
            return;
        }
        let task = self.spec.task;
        let execution = task.query_execution_id();
        let q = execution.query_id();
        observer.observe(&format!("{} execution_id={}:{}:{} backend={} stage={} task={} event={event} sequence={sequence} accepted_consumed={accepted} at_ns={} queued_bytes={queued_bytes} watermark_bytes={}",
            novarocks_observation_markers::ROOT_QUEUE_PROGRESS,
            q.high(),q.low(),execution.attempt_id().get(),task.worker_process_id(),task.stage_id().get(),task.task_id().get(),at.saturating_duration_since(*origin).as_nanos(),self.watermark()));
    }

    pub fn try_open(
        spec: RootResultWriteSpec,
        watermark: usize,
    ) -> Result<Arc<Self>, RootChannelError> {
        Self::try_open_with_memory(spec, watermark, None)
    }
    pub fn try_open_with_memory(
        spec: RootResultWriteSpec,
        watermark: usize,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Arc<Self>, RootChannelError> {
        if binding.is_some_and(|binding| binding.execution() != spec.task.query_execution_id()) {
            return Err(RootChannelError::Identity);
        }
        let memory = binding
            .map(QueryMemoryBinding::memory_context)
            .map(|scope| scope.open_child("RootResult"))
            .transpose()
            .map_err(RootChannelError::coverage)?;
        let source = memory.clone();
        let create = move || {
            Arc::new(Self {
                #[cfg(novarocks_dev_controls)]
                progress: OnceLock::new(),
                spec,
                pressure: BufferPressure::new(watermark),
                memory,
                writable: Arc::new(Observable::new()),
                changed: Notify::new(),
                positions: AtomicUsize::new(0),
                state: Mutex::new(ChannelState {
                    stream: OrderedRetainedStream::new(),
                    payloads: VecDeque::new(),
                    queued_bytes: 0,
                    output_blocked: false,
                    pool_blocked: false,
                    end: None,
                    adopted: false,
                    stopped: false,
                    closed: None,
                }),
            })
        };
        match source {
            Some(origin) => origin.run(create).map_err(RootChannelError::coverage),
            None => Ok(create()),
        }
    }
    pub fn spec(&self) -> &RootResultWriteSpec {
        &self.spec
    }
    pub fn memory_context(&self) -> Option<&MemoryTrackingContext> {
        self.memory.as_ref()
    }

    fn run_owned<T>(&self, create: impl FnOnce() -> T) -> Result<T, RootChannelError> {
        match self.memory_context() {
            Some(scope) => scope.run(create).map_err(RootChannelError::coverage),
            None => Ok(create()),
        }
    }

    pub fn check_memory_limit(&self) -> Result<(), RootChannelError> {
        if let Some(scope) = self.memory_context() {
            scope.check_limit().map_err(|cause| {
                RootChannelError::Execution(
                    novarocks_execution::runtime::task::ExecutionFailure::task_memory_limit(
                        scope, cause,
                    ),
                )
            })?;
        }
        Ok(())
    }

    /// Responses of this channel that the transport has not released yet.
    pub fn deliveries(&self) -> usize {
        self.positions.load(Ordering::Acquire)
    }
    /// Whether the retained segments leave room for one more. The answer is
    /// also what the output-blocked gauge reports.
    pub fn below_watermark(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        let writable = self.pressure.writable(state.queued_bytes);
        state.output_blocked = !writable;
        writable
    }
    pub fn observe_pool_wait(&self, blocked: bool) {
        self.state.lock().unwrap().pool_blocked = blocked;
    }
    pub fn queued_bytes(&self) -> usize {
        self.state.lock().unwrap().queued_bytes
    }
    pub fn watermark(&self) -> usize {
        self.pressure.watermark()
    }

    pub fn writable_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.writable)
    }
    /// Called by the creation transaction after the exact context takes this
    /// channel. A provisional preparation channel is never a readable route.
    pub fn mark_node_execution_owned(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if state.closed.is_some() {
            return Err(RootChannelError::Closed);
        }
        state.adopted = true;
        Ok(())
    }
    pub fn is_closed(&self) -> bool {
        self.state.lock().unwrap().closed.is_some()
    }
    /// Publish encoded bytes, End with the total row count, or both. On
    /// success `segment` is empty and may keep its allocation for reuse.
    ///
    /// The bytes join the newest segment while no reader was offered it and
    /// the result fits one segment. Otherwise they become the next segment.
    /// The check, the copy and the sequence change happen under one lock, so
    /// a reader sees either the old segment or the complete new one. A failed
    /// call leaves the published content, sequences and End unchanged.
    pub fn publish(&self, segment: &mut Vec<u8>, end: Option<u64>) -> Result<(), RootChannelError> {
        self.publish_inner(
            segment,
            end,
            #[cfg(novarocks_dev_controls)]
            None,
        )
    }

    /// Capture the position before another reader can retire the segment.
    /// Only a bounded segment of a continuing row can be retained. Its next
    /// emission already failed to fit, so it cannot join this tail.
    #[cfg(novarocks_dev_controls)]
    pub fn publish_observed(
        &self,
        segment: &mut Vec<u8>,
        end: Option<u64>,
        continuing: bool,
        observation: &dyn novarocks_execution::runtime::memory_test_control::RootInputObservation,
    ) -> Result<(), RootChannelError> {
        let retain = continuing && observation.retain_segment();
        self.publish_inner(segment, end, Some((observation, retain)))
    }

    fn publish_inner(
        &self,
        segment: &mut Vec<u8>,
        end: Option<u64>,
        #[cfg(novarocks_dev_controls)] observation: Option<(
            &dyn novarocks_execution::runtime::memory_test_control::RootInputObservation,
            bool,
        )>,
    ) -> Result<(), RootChannelError> {
        let added = segment.len();
        if added > RootProfileV1::SEGMENT_BYTES
            || (added != 0 && self.spec.contract.kind() == RootOutputKind::CountOnly)
            || (added == 0 && end.is_none())
        {
            return Err(RootChannelError::Payload);
        }
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        if state.closed.is_some() {
            return Err(RootChannelError::Closed);
        }
        if state.stopped || state.end.is_some() {
            return Err(RootChannelError::Payload);
        }
        let terminal = |sequence: Option<u64>| {
            sequence.map(|sequence| RootResultEnd {
                sequence: NonZeroU64::new(sequence).expect("published sequences start at one"),
                output_rows: end.expect("End carries the producer's row count"),
            })
        };
        let (published, extended) = if let Some((tail, capacity)) = state.extensible_tail(added) {
            let needed = tail.len() + added;
            if needed > tail.capacity() {
                let target = needed
                    .max(tail.capacity().saturating_mul(2))
                    .min(RootProfileV1::SEGMENT_BYTES);
                tail.try_reserve_exact(target - tail.len())
                    .map_err(|source| {
                        RootChannelError::reserve_backing(
                            "segment",
                            novarocks_execution_types::failure::ResourceDimension::Bytes,
                            target,
                            source,
                        )
                    })?;
            }
            let grown = tail.capacity() - *capacity;
            *capacity += grown;
            state.queued_bytes += grown;
            self.check_memory_limit()?;
            let range = state.stream.extend_tail(added, end.is_some())?;
            let tail = state.payloads.back_mut().expect("extensible tail");
            let SegmentBody::Open(bytes) = &mut tail.body else {
                unreachable!("extensible tail is open")
            };
            bytes.extend_from_slice(segment);
            segment.clear();
            tail.end = terminal(range.end_sequence);
            (range, true)
        } else if added == 0 {
            let prepared = state.stream.prepare_end()?;
            self.check_memory_limit()?;
            (state.stream.commit(prepared)?, false)
        } else {
            state.payloads.try_reserve(1).map_err(|source| {
                RootChannelError::reserve_backing(
                    "payload queue",
                    novarocks_execution_types::failure::ResourceDimension::Items,
                    1,
                    source,
                )
            })?;
            let prepared = state.stream.prepare_data(added, end.is_some())?;
            self.check_memory_limit()?;
            let range = state.stream.commit(prepared)?;
            let bytes = std::mem::take(segment);
            let capacity = bytes.capacity();
            state.payloads.push_back(QueuedData {
                sequence: NonZeroU64::new(range.data_sequence.expect("Data was published"))
                    .expect("published sequences start at one"),
                body: SegmentBody::Open(bytes),
                capacity,
                end: terminal(range.end_sequence),
            });
            state.queued_bytes += capacity;
            (range, false)
        };
        if let Some(end) = terminal(published.end_sequence) {
            state.end = Some(end);
            state.output_blocked = false;
            state.pool_blocked = false;
        }
        #[cfg(novarocks_dev_controls)]
        let position = (
            std::time::Instant::now(),
            state.stream.snapshot().consumed_through,
            state.queued_bytes,
        );
        #[cfg(novarocks_dev_controls)]
        let alias = (added != 0 && !extended && observation.is_some_and(|(_, retain)| retain))
            .then(|| {
                state
                    .payloads
                    .back_mut()
                    .expect("published segment")
                    .freeze()
            });
        drop(guard);
        self.wake_readers();
        #[cfg(novarocks_dev_controls)]
        if added != 0 {
            if let Some((observer, _)) = observation {
                observer.published(
                    position.0,
                    published.data_sequence.expect("Data was published"),
                    extended,
                    alias,
                );
            }
            self.record_progress(
                if extended { "extended" } else { "published" },
                published.data_sequence.expect("Data was published"),
                position.1,
                position.0,
                position.2,
            );
        }
        #[cfg(not(novarocks_dev_controls))]
        let _ = extended;
        Ok(())
    }

    /// No more segments will arrive. Published ones stay readable, and a read
    /// beyond them waits for the Task's own conclusion.
    pub fn stop_production(&self) {
        {
            let mut state = self.state.lock().unwrap();
            state.output_blocked = false;
            state.pool_blocked = false;
            if state.stopped || state.end.is_some() {
                return;
            }
            state.stopped = true;
        }
        self.wake_readers();
    }

    /// Wake waiting reads only. The Sink that just published must not be
    /// interrupted by its own segment.
    fn wake_readers(&self) {
        self.notify("read waker", || self.changed.notify_waiters());
    }
    fn wake_sink(&self) {
        self.notify("Sink observer", || self.writable.notify_observers());
    }
    /// Runs outside the channel lock. A failing waiter cannot fail the caller.
    fn notify(&self, waiter: &'static str, wake: impl FnOnce()) {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(wake)).is_err() {
            tracing::error!(task = ?self.spec.task, waiter, "a Root notification panicked");
        }
    }

    pub fn queue_snapshot(&self) -> (RetainedStreamSnapshot, usize) {
        let state = self.state.lock().unwrap();
        (state.stream.snapshot(), state.queued_bytes)
    }
    pub fn snapshot(&self) -> RetainedStreamSnapshot {
        self.state.lock().unwrap().stream.snapshot()
    }
    /// Never waits for a producer/read fence and never creates a payload alias.
    /// A busy lock is unavailable, rather than a zero or stale ownership fact.
    pub fn try_ownership_snapshot(
        &self,
    ) -> Result<Option<RootOwnershipSnapshot>, RootOwnershipSnapshotError> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                return Err(RootOwnershipSnapshotError::ChannelPoisoned);
            }
        };
        let stream = state.stream.snapshot();
        Ok(Some(RootOwnershipSnapshot {
            channels: 1,
            terminal_task_records: 0, // The registry owns this independent fact.
            ends_published: usize::from(stream.end_sequence.is_some()),
            ends_acknowledged: usize::from(
                stream
                    .end_sequence
                    .is_some_and(|end| stream.consumed_through >= end),
            ),
            sealed: usize::from(stream.sealed),
            data_positions: stream.data_positions,
            payload_bytes: stream.payload_bytes,
            segments: state.payloads.len(),
            deliveries: self.deliveries(),
            queued_bytes: state.queued_bytes,
            watermark_bytes: self.watermark(),
            output_blocked: usize::from(state.output_blocked),
            pool_blocked: usize::from(state.pool_blocked),
        }))
    }
    pub fn close(&self, reason: RootRetentionClose) {
        let sealed = self.seal_reads(reason);
        self.finish_seal(sealed);
    }
    /// Refuse every later read and publication. Only the queue is detached
    /// here, so the node registry can call this under its own lock.
    pub fn seal_reads(&self, reason: RootRetentionClose) -> SealedSegments {
        let mut state = self.state.lock().unwrap();
        if state.closed.is_some() {
            return SealedSegments(None);
        }
        state.closed = Some(reason);
        state.stream.seal();
        state.queued_bytes = 0;
        state.output_blocked = false;
        state.pool_blocked = false;
        SealedSegments(Some(std::mem::take(&mut state.payloads)))
    }
    pub fn finish_seal(&self, sealed: SealedSegments) {
        let Some(segments) = sealed.0 else {
            return;
        };
        drop(segments);
        self.wake_readers();
        self.wake_sink();
    }
    /// Observe a closed route without admitting a delivery or applying an ACK.
    /// The same channel lock orders this marker against read sealing.
    pub(crate) fn closed_read_frontier(
        &self,
        read: &RootResultRead,
    ) -> Result<Option<u64>, RootChannelError> {
        if read.root_task() != self.spec.task
            || read.profile() != self.spec.contract.profile()
            || read.kind() != self.spec.contract.kind()
        {
            return Err(RootChannelError::Identity);
        }
        let state = self.state.lock().unwrap();
        if !state.adopted {
            return Err(RootChannelError::Identity);
        }
        Ok(state
            .closed
            .map(|_| state.stream.snapshot().consumed_through))
    }
    /// Mint the read owner under the channel's original seal fence.
    /// A looked-up Arc alone does not prove an admitted read or join lifetime.
    pub fn begin_read(
        self: &Arc<Self>,
        read: &RootResultRead,
        deliveries: &RootDeliveries,
    ) -> Result<RootChannelRead, RootChannelError> {
        if read.root_task() != self.spec.task
            || read.profile() != self.spec.contract.profile()
            || read.kind() != self.spec.contract.kind()
        {
            return Err(RootChannelError::Identity);
        }
        self.run_owned(|| {
            let state = self.state.lock().unwrap();
            if !state.adopted {
                return Err(RootChannelError::Identity);
            }
            if state.closed.is_some() {
                return Err(RootChannelError::Closed);
            }
            let limit = crate::root_result_channel::ROOT_LIVE_SEND_HOLDERS as usize;
            self.positions
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n < limit).then_some(n + 1)
                })
                .map_err(|committed| {
                    RootChannelError::Capacity(RootCapacityRefusal::positions(limit, committed))
                })?;
            let guard = RootDeliveryOwner {
                position: Some(Arc::new(RootDeliveryPosition {
                    channel: Arc::clone(self),
                    _worker: deliveries.occupy(),
                })),
            };
            Ok(RootChannelRead {
                channel: Arc::clone(self),
                request: read.clone(),
                guard,
            })
        })?
    }
    pub async fn read(
        self: &Arc<Self>,
        read: &RootResultRead,
    ) -> Result<RootResultDelivery, RootChannelError> {
        match self.begin_read(read, &RootDeliveries::default()) {
            Ok(admitted) => admitted.read().await,
            Err(RootChannelError::Closed) => {
                let consumed = self
                    .state
                    .lock()
                    .unwrap()
                    .stream
                    .snapshot()
                    .consumed_through;
                Ok(RootResultDelivery {
                    reply: self.reply(consumed, RootReadOutcome::AwaitTerminalControl),
                    guard: RootDeliveryOwner { position: None },
                })
            }
            Err(error) => Err(error),
        }
    }
    #[cfg(novarocks_dev_controls)]
    fn record_decision(&self, read: &RootResultRead, reply: &RootResultReply, queued: usize) {
        let Some((observer, _)) = self.progress.get() else {
            return;
        };
        if !observer.is_active() {
            return;
        }
        let (outcome, end) = match &reply.outcome {
            RootReadOutcome::Data(data) => ("data", data.end_after_data()),
            RootReadOutcome::End(end) => ("end", Some(*end)),
            RootReadOutcome::NotReady if !self.pressure.writable(queued) => ("watermark", None),
            RootReadOutcome::NotReady => ("timeout", None),
            RootReadOutcome::AckOnly => ("ack_only", None),
            RootReadOutcome::Retired => ("retired", None),
            RootReadOutcome::AwaitTerminalControl => ("terminal", None),
        };
        let task = self.spec.task;
        let execution = task.query_execution_id();
        let q = execution.query_id();
        observer.observe(&format!("{} execution_id={}:{}:{} backend={} stage={} task={} wanted={} consumed={} accepted_consumed={} outcome={outcome} end_sequence={} queued_bytes={queued} watermark_bytes={}",
            novarocks_observation_markers::ROOT_READ_DECISION,q.high(),q.low(),execution.attempt_id().get(),task.worker_process_id(),task.stage_id().get(),task.task_id().get(),
            read.wanted().map_or(0,NonZeroU64::get),read.consumed(),reply.accepted_consumed,end.map_or(0,|value|value.sequence.get()), self.watermark()));
    }
    async fn read_admitted(
        &self,
        read: &RootResultRead,
        guard: RootDeliveryOwner,
    ) -> Result<RootResultDelivery, RootChannelError> {
        let deadline = tokio::time::Instant::now() + read.max_wait();
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (reply, queued) = self.read_once(read, &guard)?;
            if matches!(reply.outcome, RootReadOutcome::NotReady)
                && self.pressure.writable(queued)
                && tokio::time::Instant::now() < deadline
                && tokio::time::timeout_at(deadline, notified).await.is_ok()
            {
                continue;
            }
            #[cfg(novarocks_dev_controls)]
            self.record_decision(read, &reply, queued);
            return Ok(RootResultDelivery { reply, guard });
        }
    }
    fn read_once(
        &self,
        read: &RootResultRead,
        guard: &RootDeliveryOwner,
    ) -> Result<(RootResultReply, usize), RootChannelError> {
        let (reply, retired) = {
            let mut state = self.state.lock().unwrap();
            if !state.adopted {
                return Err(RootChannelError::Identity);
            }
            if state.closed.is_some() {
                return Ok((
                    self.reply(
                        state.stream.snapshot().consumed_through,
                        RootReadOutcome::AwaitTerminalControl,
                    ),
                    state.queued_bytes,
                ));
            }
            let retired = state.acknowledge_and_retire(read.consumed())?;
            let accepted = retired.accepted;
            let outcome = (|| {
                if read.wanted().is_some() && !state.stopped {
                    self.check_memory_limit()?;
                }
                Ok(match read.wanted() {
                    None => RootReadOutcome::AckOnly,
                    Some(wanted) => match state.stream.offer(wanted.get())? {
                        OfferOutcome::Retired { .. } => RootReadOutcome::Retired,
                        OfferOutcome::NotReady { .. } if state.stopped => {
                            RootReadOutcome::AwaitTerminalControl
                        }
                        OfferOutcome::NotReady { .. } => RootReadOutcome::NotReady,
                        OfferOutcome::Ready { item, .. } => match item.kind {
                            RetainedItemKind::Data { .. } => {
                                let entry = state
                                    .payloads
                                    .iter_mut()
                                    .find(|entry| entry.sequence.get() == item.sequence)
                                    .ok_or(RootChannelError::Payload)?;
                                let body = entry.freeze();
                                let body = self.run_owned(|| {
                                    crate::guarded_bytes::bytes_with_exit_guard(body, guard.clone())
                                })?;
                                RootReadOutcome::Data(
                                    RootResultData::try_new(
                                        self.spec.contract.kind(),
                                        entry.sequence,
                                        body,
                                        entry.end,
                                    )
                                    .map_err(|_| RootChannelError::Payload)?,
                                )
                            }
                            RetainedItemKind::End => {
                                RootReadOutcome::End(state.end.ok_or(RootChannelError::Payload)?)
                            }
                        },
                    },
                })
            })();
            (
                outcome.map(|outcome| (self.reply(accepted, outcome), state.queued_bytes)),
                retired,
            )
        };
        self.release_retired(read, retired);
        reply
    }

    /// Apply only the request's cumulative ACK. No payload alias or new read
    /// position is constructed here. Retired allocations exit outside the
    /// channel lock, before the admitted read offers a new payload.
    fn apply_consumed(&self, read: &RootResultRead) -> Result<u64, RootChannelError> {
        let consumed = read.consumed();
        let retired = {
            let mut state = self.state.lock().unwrap();
            if !state.adopted {
                return Err(RootChannelError::Identity);
            }
            if state.closed.is_some() {
                return Err(RootChannelError::Closed);
            }
            state.acknowledge_and_retire(consumed)?
        };
        let accepted = retired.accepted;
        self.release_retired(read, retired);
        Ok(accepted)
    }
    fn release_retired(&self, _read: &RootResultRead, retired: Retirement) {
        if retired.count == 0 {
            return;
        }
        // The stream already prevents replay. Unlink and release one at a
        // time so a cumulative ACK never needs a prefix-sized allocation.
        while let Some(data) = {
            let mut state = self.state.lock().unwrap();
            state
                .payloads
                .pop_front_if(|entry| entry.sequence.get() <= retired.accepted)
        } {
            drop(data);
        }
        self.wake_sink();
        #[cfg(novarocks_dev_controls)]
        for index in 0..retired.count {
            let event = if _read.wanted().is_some() {
                "fetch_ack"
            } else {
                "ack_only"
            };
            self.record_progress(
                event,
                retired.first + index as u64,
                retired.accepted,
                retired.at,
                retired.queued,
            );
        }
    }
    fn reply(&self, accepted_consumed: u64, outcome: RootReadOutcome) -> RootResultReply {
        RootResultReply {
            root_task: self.spec.task,
            profile: self.spec.contract.profile(),
            kind: self.spec.contract.kind(),
            accepted_consumed,
            outcome,
        }
    }
}

/// Strong-only read ownership. The last handle frees its private Arc before
/// publishing physical position exit; no Weak/raw Arc can prolong that heap.
pub struct RootDeliveryOwner {
    position: Option<Arc<RootDeliveryPosition>>,
}
struct RootDeliveryPosition {
    channel: Arc<RootResultChannel>,
    // Returned last, after the channel's position and memory reference.
    _worker: CountedDelivery,
}

/// Root responses being written anywhere in this Worker process. Each read
/// holds one place until the transport drops its last alias.
#[derive(Clone, Debug, Default)]
pub struct RootDeliveries(Arc<AtomicUsize>);
impl RootDeliveries {
    pub fn live(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
    fn occupy(&self) -> CountedDelivery {
        self.0.fetch_add(1, Ordering::AcqRel);
        CountedDelivery(self.clone())
    }
}
struct CountedDelivery(RootDeliveries);
impl Drop for CountedDelivery {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::AcqRel);
    }
}
impl RootDeliveryOwner {
    pub fn memory_context(&self) -> Option<&MemoryTrackingContext> {
        self.position.as_ref()?.channel.memory.as_ref()
    }
}
impl Clone for RootDeliveryOwner {
    fn clone(&self) -> Self {
        Self {
            position: self.position.as_ref().map(Arc::clone),
        }
    }
}
impl Drop for RootDeliveryOwner {
    fn drop(&mut self) {
        if let Some(position) = self.position.take() {
            drop(Arc::into_inner(position));
        }
    }
}
impl Drop for RootDeliveryPosition {
    fn drop(&mut self) {
        self.channel.positions.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct RootChannelRead {
    channel: Arc<RootResultChannel>,
    request: RootResultRead,
    guard: RootDeliveryOwner,
}
impl RootChannelRead {
    /// Apply this original admission's ACK before offering the next payload.
    /// This neither offers a payload nor creates another read holder. A repeat
    /// by `read()` is idempotent; seal winning this cut refuses the late ACK.
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.channel.apply_consumed(&self.request)
    }
    /// Snapshot the actual applied ACK frontier of this original admission.
    /// In particular, metadata admission losing to seal can return a closed marker
    /// without rerouting, applying the late ACK or minting another read owner.
    pub fn accepted_consumed(&self) -> u64 {
        self.channel.snapshot().consumed_through
    }
    pub async fn read(self) -> Result<RootResultDelivery, RootChannelError> {
        self.channel.read_admitted(&self.request, self.guard).await
    }
}
/// Runtime moves the owner into its response-body/H2 lifetime. Returning from
/// a handler or serializing a protobuf is not a physical send-exit receipt.
pub struct RootResultDelivery {
    reply: RootResultReply,
    guard: RootDeliveryOwner,
}
impl RootResultDelivery {
    pub fn reply(&self) -> &RootResultReply {
        &self.reply
    }
    pub fn into_parts(self) -> (RootResultReply, RootDeliveryOwner) {
        (self.reply, self.guard)
    }
}

#[cfg(test)]
mod tests;
