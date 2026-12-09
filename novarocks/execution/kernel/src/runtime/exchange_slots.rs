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

//! Cumulative receive credit and active backing for one exact Exchange input.

// Design: ADR-0311 (docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_execution_contract::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeCreditPrefix, ExchangeEnd,
    ExchangeReceiptError, ExchangeStreamFacts, ExchangeUnitCloseDisposition, ExchangeUnitRange,
    ExchangeUnitSequence,
};
use novarocks_execution_contract::{
    ExchangeInputOrder, ExchangeSource, ExchangeStreamIdentity, FragmentNodeId, TaskIdentity,
};
use novarocks_memory::{
    Account, CapacityError, CoverageReceipt, PoolDecreaseWait, WorkPublicationError,
    lane::LaneShards,
};
use novarocks_memory_failure::WorkPublicationFailure;
use novarocks_types::{UniqueId, WorkerProcessId};

use super::exchange::ExchangeFailure;
use super::exchange::online_unit::{
    AlignedExchangeUnit, AlignedWireFunding, ExchangeFundingUnavailable, ExchangeRecipe,
};
use super::execution_runtime::ExchangeFlowLimits;
use super::observable::Observable;
use super::query_memory::QueryMemoryBinding;
use super::task::io::exchange_receiver::ExchangeReceiverKey;
use super::task::io::exchange_unit::{ExchangeStreamObservation, ExchangeUnitStateListener};
use super::task_measurements::TaskExecutionMeasurements;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeSlotError {
    InvalidRegistration(&'static str),
    DuplicateInstance(ExchangeReceiverKey),
    UnknownStream(ExchangeStreamIdentity),
    ListenerAlreadyInstalled,
    Receipt(ExchangeReceiptError),
    Publication(ExchangePublicationRefusal),
}

/// First Work outcome retained without allocating in the slot transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangePublicationRefusal {
    Capacity(CapacityError),
    BindingUnavailable,
}

impl From<WorkPublicationError> for ExchangePublicationRefusal {
    fn from(error: WorkPublicationError) -> Self {
        match error {
            WorkPublicationError::Capacity(error) => Self::Capacity(error),
            WorkPublicationError::BindingUnavailable => Self::BindingUnavailable,
        }
    }
}

impl ExchangePublicationRefusal {
    pub(crate) fn into_failure(self) -> WorkPublicationFailure {
        WorkPublicationFailure(match self {
            Self::Capacity(error) => WorkPublicationError::Capacity(error),
            Self::BindingUnavailable => WorkPublicationError::BindingUnavailable,
        })
    }
}

impl fmt::Display for ExchangePublicationRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity(error) => error.fmt(f),
            Self::BindingUnavailable => WorkPublicationError::BindingUnavailable.fmt(f),
        }
    }
}

impl std::error::Error for ExchangePublicationRefusal {}

impl From<ExchangeReceiptError> for ExchangeSlotError {
    fn from(error: ExchangeReceiptError) -> Self {
        Self::Receipt(error)
    }
}

impl fmt::Display for ExchangeSlotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRegistration(reason) => {
                write!(f, "invalid exchange slot registration: {reason}")
            }
            Self::DuplicateInstance(key) => {
                write!(f, "exchange slot instance is already registered: {key:?}")
            }
            Self::UnknownStream(stream) => write!(
                f,
                "exchange stream was not frozen for this instance: {stream:?}"
            ),
            Self::ListenerAlreadyInstalled => {
                f.write_str("exchange slot state listener is already installed")
            }
            Self::Receipt(error) => error.fmt(f),
            Self::Publication(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeSlotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Receipt(source) => Some(source),
            Self::Publication(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for ExchangeSlotError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact};
        match self {
            Self::Receipt(source) => source.failure_fact(),
            Self::Publication(source) => source.clone().into_failure().failure_fact(),
            _ => FailureFact::new(
                FailureClass::Invariant,
                super::task::ExecutionReason::ExchangeStreamContract.reason(),
            ),
        }
    }
}

/// All identities come from the frozen Task and route; counts cannot mint them.
#[derive(Clone, Debug)]
pub struct ExchangeSlotRegistration {
    pub task: TaskIdentity,
    pub task_key: UniqueId,
    pub node: FragmentNodeId,
    pub streams: Vec<ExchangeStreamIdentity>,
    pub grantable_unit_bytes: u64,
    pub order: ExchangeInputOrder,
}

impl ExchangeSlotRegistration {
    pub fn key(&self) -> ExchangeReceiverKey {
        ExchangeReceiverKey {
            task_key: self.task_key,
            node_id: self.node.get(),
        }
    }

    fn validate(&self) -> Result<(), ExchangeSlotError> {
        if self.task_key == UniqueId::new(0, 0) || self.node.get() < 0 {
            return Err(ExchangeSlotError::InvalidRegistration(
                "the destination kernel and node must be exact",
            ));
        }
        if self.streams.is_empty() || self.grantable_unit_bytes == 0 {
            return Err(ExchangeSlotError::InvalidRegistration(
                "a frozen stream roster and positive unit limit are required",
            ));
        }
        let mut seen = HashSet::new();
        for stream in &self.streams {
            if stream.destination() != self.task
                || stream.destination_task_key() != self.task_key
                || stream.destination_node() != self.node
                || !seen.insert(*stream)
            {
                return Err(ExchangeSlotError::InvalidRegistration(
                    "the stream roster must uniquely name this exact destination",
                ));
            }
        }
        Ok(())
    }
}

enum UnitPhase {
    Reserved(Option<AlignedWireFunding>),
    Preparing,
    Ready(AlignedExchangeUnit),
    Claimed(u64),
}

struct Unit {
    range: ExchangeUnitRange,
    phase: UnitPhase,
}

#[derive(Default)]
struct Stream {
    facts: ExchangeStreamFacts,
    credit: ExchangeCreditPrefix,
    end: Option<ExchangeEnd>,
    advertised: VecDeque<ExchangeUnitRange>,
    units: VecDeque<Unit>,
    drained: bool,
}

impl Stream {
    fn next_grant(&self) -> u64 {
        self.credit.next().get()
    }

    fn publish_end(&mut self, end: ExchangeEnd) -> Result<(), ExchangeReceiptError> {
        if let Some(original) = self.end {
            return if original == end {
                Ok(())
            } else {
                Err(ExchangeReceiptError::EndConflict)
            };
        }
        self.credit.check_end(end)?;
        for range in &self.advertised {
            end.check_data_before(*range)?;
        }
        self.end = Some(end);
        self.facts.observed_end_sequence = Some(end.sequence);
        self.advance_custody();
        Ok(())
    }

    fn advance_custody(&mut self) {
        while let Some(next) = self.facts.custody_through.checked_add(1) {
            if self.end.is_some_and(|end| end.sequence.get() == next) {
                self.facts.custody_through = next;
                break;
            }
            let ready = self
                .units
                .binary_search_by_key(&next, |unit| unit.range.sequence.get())
                .is_ok_and(|index| matches!(self.units[index].phase, UnitPhase::Ready(_)));
            if !ready {
                break;
            }
            self.facts.custody_through = next;
        }
    }

    fn register(
        &mut self,
        backlog: &ExchangeBacklog,
        max_bytes: u64,
    ) -> Result<(), ExchangeReceiptError> {
        let ranges = backlog.checked_ranges()?;
        let next_grant = self.next_grant();
        let mut known = self
            .advertised
            .iter()
            .map(|range| (range.sequence, *range))
            .collect::<BTreeMap<_, _>>();
        for range in ranges {
            if range.wire_bytes > max_bytes {
                return Err(ExchangeReceiptError::UnitTooLarge {
                    requested: range.wire_bytes,
                    limit: max_bytes,
                });
            }
            if let Some(end) = self.end {
                end.check_data_before(range)?;
            }
            let seq = range.sequence.get();
            if seq < next_grant {
                if self
                    .units
                    .iter()
                    .find(|unit| unit.range.sequence == range.sequence)
                    .is_some_and(|unit| unit.range != range)
                {
                    return Err(ExchangeReceiptError::DemandConflict);
                }
                continue;
            }
            if (seq == next_grant && range.start_offset != self.facts.credit_end_offset)
                || (seq > next_grant && range.start_offset <= self.facts.credit_end_offset)
                || known
                    .insert(range.sequence, range)
                    .is_some_and(|original| original != range)
            {
                return Err(ExchangeReceiptError::DemandConflict);
            }
        }
        let mut prior: Option<ExchangeUnitRange> = None;
        for range in known.values().copied() {
            if let Some(previous) = prior {
                let adjacent = previous.sequence.get() + 1 == range.sequence.get();
                let end = previous.end_offset()?;
                if (adjacent && end != range.start_offset)
                    || (!adjacent && end >= range.start_offset)
                {
                    return Err(ExchangeReceiptError::DemandConflict);
                }
            }
            prior = Some(range);
        }
        self.advertised = known.into_values().collect();
        Ok(())
    }

    fn head(&self) -> Option<ExchangeUnitRange> {
        if self.facts.sender_stopped || self.facts.receiver_closed.is_some() {
            return None;
        }
        self.advertised.front().copied().filter(|range| {
            range.sequence.get() == self.next_grant()
                && range.start_offset == self.facts.credit_end_offset
        })
    }

    fn ready_index(&self, consumer: u64, order: ExchangeInputOrder) -> Option<usize> {
        if order == ExchangeInputOrder::OrderedPerStream
            && self
                .units
                .iter()
                .any(|unit| matches!(unit.phase, UnitPhase::Claimed(owner) if owner != consumer))
        {
            return None;
        }
        self.units.iter().position(|unit| {
            unit.range.sequence.get() <= self.facts.custody_through
                && matches!(unit.phase, UnitPhase::Ready(_))
        })
    }

    fn consumed(&self) -> bool {
        self.units.is_empty()
            && self
                .end
                .is_some_and(|end| self.facts.custody_through == end.sequence.get())
    }
}

#[derive(Default)]
struct Window {
    streams: BTreeMap<ExchangeStreamIdentity, Stream>,
    last_grant: Option<ExchangeStreamIdentity>,
    last_claim: Option<ExchangeStreamIdentity>,
    ready_streams: Vec<ExchangeStreamIdentity>,
    ready_units: usize,
    drained_streams: usize,
    retained_head: Option<ExchangeStreamIdentity>,
    funded_bytes: u64,
    queued_bytes: u64,
    granting: bool,
    refill_continuation: Option<RefillContinuation>,
    waiting_for_work: Option<(ExchangeStreamIdentity, GrantWait)>,
    closed: bool,
    refused: Option<crate::runtime::task::ExecutionFailure>,
}

enum GrantWait {
    Settlement {
        epoch: u64,
        scanned: usize,
    },
    Shortage([u64; 4]),
    Pool {
        version: u64,
        _registration: PoolDecreaseWait,
    },
}

impl GrantWait {
    fn capacity_revisions(receipt: &CoverageReceipt) -> [u64; 4] {
        [
            receipt.capacity_revision,
            receipt.root_revision,
            receipt.membership_revision,
            receipt.work_revision,
        ]
    }

    fn moved(&self, receipt: Option<&CoverageReceipt>, pool_version: Option<u64>) -> bool {
        match self {
            Self::Settlement { epoch, scanned } => receipt.is_some_and(|receipt| {
                receipt.epoch != *epoch || (receipt.complete && receipt.scanned > *scanned)
            }),
            Self::Shortage(before) => {
                receipt.is_some_and(|receipt| Self::capacity_revisions(receipt) != *before)
            }
            Self::Pool { version, .. } => pool_version.is_some_and(|now| now != *version),
        }
    }

    fn from_unavailable(
        error: &ExchangeFundingUnavailable,
        pool_wait: Option<Self>,
    ) -> Option<Self> {
        match error {
            ExchangeFundingUnavailable::SettlementPending(receipt) => Some(Self::Settlement {
                epoch: receipt.epoch,
                scanned: receipt.scanned,
            }),
            ExchangeFundingUnavailable::SharedShortage(receipt) => {
                Some(Self::Shortage(Self::capacity_revisions(&receipt.coverage)))
            }
            ExchangeFundingUnavailable::PoolPending => pool_wait,
            ExchangeFundingUnavailable::Refused(_)
            | ExchangeFundingUnavailable::PooledRefused(_) => None,
        }
    }
}

struct WindowPolicy {
    order: ExchangeInputOrder,
}

impl WindowPolicy {
    fn for_order(order: ExchangeInputOrder) -> Self {
        Self { order }
    }

    fn floor_eligible(&self, used: u64) -> bool {
        match self.order {
            ExchangeInputOrder::Unordered | ExchangeInputOrder::OrderedPerStream => used == 0,
        }
    }

    fn reserve_when_full(&self) -> bool {
        match self.order {
            ExchangeInputOrder::Unordered | ExchangeInputOrder::OrderedPerStream => true,
        }
    }
}

#[derive(Clone, Copy)]
enum RefillContinuation {
    Retry(ExchangeStreamIdentity, ExchangeUnitRange),
    Recheck,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RefillCaller {
    Service,
    DataClaim,
    DataContinuation,
}

impl RefillCaller {
    fn ends_data_step(self) -> bool {
        !matches!(self, Self::Service)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RefillProgress {
    Continue,
    EndDataStep,
}

struct Candidate {
    stream: ExchangeStreamIdentity,
    ranges: Vec<ExchangeUnitRange>,
    necessary: bool,
    occupied_bytes: u64,
}

impl Window {
    fn occupied_bytes(&self) -> u64 {
        self.funded_bytes + self.queued_bytes
    }

    fn candidate(
        &mut self,
        cap: u64,
        policy: &WindowPolicy,
        continuation: Option<RefillContinuation>,
    ) -> Option<Candidate> {
        let occupied_bytes = self.occupied_bytes();
        let available = cap.saturating_sub(occupied_bytes);
        let necessary = policy.floor_eligible(occupied_bytes);
        let active = self
            .streams
            .values()
            .filter(|stream| stream.head().is_some())
            .count() as u64;
        let retry = match continuation {
            Some(RefillContinuation::Retry(stream, range))
                if self.streams[&stream].head() == Some(range) =>
            {
                Some(stream)
            }
            _ => None,
        };
        let stream = retry
            .or_else(|| {
                self.retained_head
                    .filter(|stream| self.streams[stream].head().is_some())
            })
            .or_else(|| {
                self.streams
                    .iter()
                    .filter(|(_, flow)| flow.head().is_some())
                    .min_by_key(|(stream, _)| {
                        (
                            self.last_grant.is_some_and(|last| **stream <= last),
                            **stream,
                        )
                    })
                    .map(|(stream, _)| *stream)
            })?;
        let flow = &self.streams[&stream];
        let head = flow.head().expect("chosen stream has a head");
        if head.wire_bytes > available && !necessary {
            if policy.reserve_when_full() {
                self.retained_head = Some(stream);
            }
            return None;
        }
        let budget = (available / active).max(head.wire_bytes);
        let mut prefix_bytes = 0_u64;
        let mut end = head.start_offset;
        let mut next = head.sequence.get();
        let ranges = flow
            .advertised
            .iter()
            .copied()
            .take_while(|range| {
                if range.sequence.get() != next
                    || range.start_offset != end
                    || range.wire_bytes > budget - prefix_bytes
                {
                    return false;
                }
                prefix_bytes += range.wire_bytes;
                end += range.wire_bytes;
                next += 1;
                true
            })
            .collect();
        Some(Candidate {
            stream,
            ranges,
            necessary,
            occupied_bytes,
        })
    }

    fn refresh_stream(&mut self, stream: ExchangeStreamIdentity) {
        let flow = self
            .streams
            .get_mut(&stream)
            .expect("installed Exchange roster");
        let ready = flow.units.iter().any(|unit| {
            unit.range.sequence.get() <= flow.facts.custody_through
                && matches!(unit.phase, UnitPhase::Ready(_))
        });
        match (
            self.ready_streams
                .iter()
                .position(|identity| *identity == stream),
            ready,
        ) {
            (None, true) => self.ready_streams.push(stream),
            (Some(index), false) => {
                self.ready_streams.swap_remove(index);
            }
            _ => {}
        }
        if flow.consumed() && !flow.drained {
            flow.drained = true;
            self.drained_streams += 1;
        }
    }

    fn choose_ready(
        &self,
        consumer: u64,
        order: ExchangeInputOrder,
        source: Option<ExchangeSource>,
    ) -> Option<(ExchangeStreamIdentity, usize)> {
        self.ready_streams
            .iter()
            .filter(|stream| source.is_none_or(|source| source == stream.source()))
            .filter_map(|stream| {
                self.streams[stream]
                    .ready_index(consumer, order)
                    .map(|index| (*stream, index))
            })
            .min_by_key(|(stream, _)| {
                (self.last_claim.is_some_and(|last| *stream <= last), *stream)
            })
    }
}

struct Instance {
    key: ExchangeReceiverKey,
    max_unit_bytes: u64,
    policy: WindowPolicy,
    state: Mutex<Window>,
    binding: Option<QueryMemoryBinding>,
    recipe: Arc<ExchangeRecipe>,
    observable: Arc<Observable>,
    decoding: AtomicUsize,
    preparing: AtomicUsize,
    registry: Weak<Registry>,
}

impl Drop for Instance {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut observed) = registry.observed.try_lock() {
                observed.remove(&(self as *const Self as usize));
            } else {
                registry.stale_observers.store(true, Ordering::Release);
            }
        }
    }
}

struct Registry {
    directory: Mutex<HashMap<ExchangeReceiverKey, Arc<Instance>>>,
    observed: Mutex<HashMap<usize, Weak<Instance>>>,
    stale_observers: AtomicBool,
    listener: OnceLock<Arc<dyn ExchangeUnitStateListener>>,
    funding_waiters: Mutex<HashMap<ExchangeReceiverKey, Weak<Instance>>>,
    observation: Option<LaneShards>,
    window_bytes: u64,
    replayed_items: AtomicU64,
    floor_grants: AtomicU64,
    reserved_heads: AtomicU64,
    work_refused: AtomicU64,
    data_calls: AtomicU64,
    data_units: AtomicU64,
    data_wire_bytes: AtomicU64,
    credit_publications: AtomicU64,
}

pub struct ExchangeSlotRegistry {
    core: Arc<Registry>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ExchangeFlowSnapshot {
    pub live_instances: usize,
    pub closed_instances: usize,
    pub preparing: usize,
    pub decoding: usize,
    pub pending_demands: usize,
    pub replayed_items: u64,
    pub granted_not_received_bytes: u64,
    pub received_not_claimed_bytes: u64,
    pub window_bytes_per_receiver: u64,
    pub max_instance_window_used_bytes: u64,
    pub floor_grants: u64,
    pub reserved_heads: u64,
    pub work_refused: u64,
    pub data_calls: u64,
    pub data_units: u64,
    pub data_wire_bytes: u64,
    pub credit_publications: u64,
}

#[cfg(test)]
pub(super) struct ReceiverTestSnapshot {
    pub held_units: usize,
    pub decoding: usize,
    pub preparing: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct ExchangeSlotStreamSnapshot {
    pub facts: ExchangeStreamFacts,
    pub observed_end: Option<ExchangeUnitSequence>,
    pub handed_off_through: u64,
}

impl ExchangeSlotRegistry {
    pub fn with_directory_observation(
        limits: ExchangeFlowLimits,
        observation: Option<LaneShards>,
    ) -> Self {
        Self {
            core: Arc::new(Registry {
                directory: Mutex::default(),
                observed: Mutex::default(),
                stale_observers: AtomicBool::new(false),
                listener: OnceLock::new(),
                funding_waiters: Mutex::default(),
                observation,
                window_bytes: limits.receive_window_bytes() as u64,
                replayed_items: AtomicU64::new(0),
                floor_grants: AtomicU64::new(0),
                reserved_heads: AtomicU64::new(0),
                work_refused: AtomicU64::new(0),
                data_calls: AtomicU64::new(0),
                data_units: AtomicU64::new(0),
                data_wire_bytes: AtomicU64::new(0),
                credit_publications: AtomicU64::new(0),
            }),
        }
    }

    pub(super) fn register(
        &self,
        registration: ExchangeSlotRegistration,
        binding: Option<QueryMemoryBinding>,
        recipe: Arc<ExchangeRecipe>,
        observable: Arc<Observable>,
    ) -> Result<ExchangeSlotInstance, ExchangeSlotError> {
        registration.validate()?;
        let key = registration.key();
        let instance = Arc::new(Instance {
            key,
            max_unit_bytes: registration.grantable_unit_bytes,
            policy: WindowPolicy::for_order(registration.order),
            state: Mutex::new(Window {
                ready_streams: Vec::with_capacity(registration.streams.len()),
                streams: registration
                    .streams
                    .into_iter()
                    .map(|stream| (stream, Stream::default()))
                    .collect(),
                ..Window::default()
            }),
            binding,
            recipe,
            observable,
            decoding: AtomicUsize::new(0),
            preparing: AtomicUsize::new(0),
            registry: Arc::downgrade(&self.core),
        });
        let install = || {
            let mut directory = self
                .core
                .directory
                .lock()
                .expect("exchange credit directory");
            if directory.contains_key(&key) {
                return Err(ExchangeSlotError::DuplicateInstance(key));
            }
            let mut observed = self
                .core
                .observed
                .lock()
                .expect("exchange observation index");
            if self.core.stale_observers.swap(false, Ordering::AcqRel) {
                observed.retain(|_, instance| instance.strong_count() != 0);
            }
            observed.insert(Arc::as_ptr(&instance) as usize, Arc::downgrade(&instance));
            directory.insert(key, Arc::clone(&instance));
            Ok(())
        };
        match &self.core.observation {
            Some(observation) => observation.run_service(install),
            None => install(),
        }?;
        Ok(ExchangeSlotInstance {
            core: Arc::clone(&self.core),
            instance,
        })
    }

    pub fn set_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), ExchangeSlotError> {
        self.core
            .listener
            .set(listener)
            .map_err(|_| ExchangeSlotError::ListenerAlreadyInstalled)
    }

    pub fn sender_states(
        &self,
        sender: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        let instances: Vec<_> = self
            .core
            .directory
            .lock()
            .expect("exchange credit directory")
            .values()
            .cloned()
            .collect();
        let mut page = BTreeMap::new();
        for instance in instances {
            let state = instance.state.lock().expect("exchange credit instance");
            if state.closed {
                continue;
            }
            for (stream, flow) in &state.streams {
                if stream.source().task().worker_process_id() == sender
                    && after.is_none_or(|after| *stream > after)
                {
                    page.insert(
                        *stream,
                        ExchangeStreamObservation {
                            stream: *stream,
                            facts: flow.facts,
                        },
                    );
                    if page.len() > limit {
                        page.pop_last();
                    }
                }
            }
        }
        page.into_values().collect()
    }

    pub(super) fn poll_waiting_refunds(&self, coverage: &CoverageReceipt) {
        self.retry_waiters(Some(coverage));
    }

    pub(super) fn poll_pool_refunds(&self) {
        self.retry_waiters(None);
    }

    fn retry_waiters(&self, coverage: Option<&CoverageReceipt>) {
        let waiters = {
            let mut waiters = self
                .core
                .funding_waiters
                .lock()
                .expect("exchange Work waiters");
            waiters.retain(|_, instance| instance.strong_count() != 0);
            waiters
                .values()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>()
        };
        for instance in waiters {
            let owner = ExchangeSlotInstance {
                core: Arc::clone(&self.core),
                instance,
            };
            let mut state = owner.state();
            if !state
                .waiting_for_work
                .as_ref()
                .is_some_and(|(_, wait)| wait.moved(coverage, owner.pool_version()))
            {
                continue;
            }
            state.waiting_for_work = None;
            self.core
                .funding_waiters
                .lock()
                .expect("exchange Work waiters")
                .remove(&owner.instance.key);
            drop(state);
            if owner.refill().is_err() {
                owner.instance.observable.defer_notify().arm();
            }
        }
    }

    pub fn try_flow_snapshot(&self) -> Option<ExchangeFlowSnapshot> {
        let mut observed = self.core.observed.try_lock().ok()?;
        observed.retain(|_, instance| instance.strong_count() != 0);
        let mut snapshot = ExchangeFlowSnapshot {
            window_bytes_per_receiver: self.core.window_bytes,
            replayed_items: self.core.replayed_items.load(Ordering::Relaxed),
            floor_grants: self.core.floor_grants.load(Ordering::Relaxed),
            reserved_heads: self.core.reserved_heads.load(Ordering::Relaxed),
            work_refused: self.core.work_refused.load(Ordering::Relaxed),
            data_calls: self.core.data_calls.load(Ordering::Relaxed),
            data_units: self.core.data_units.load(Ordering::Relaxed),
            data_wire_bytes: self.core.data_wire_bytes.load(Ordering::Relaxed),
            credit_publications: self.core.credit_publications.load(Ordering::Relaxed),
            ..Default::default()
        };
        for instance in observed.values().filter_map(Weak::upgrade) {
            let window = instance.state.try_lock().ok()?;
            snapshot.live_instances += 1;
            snapshot.closed_instances += usize::from(window.closed);
            snapshot.granted_not_received_bytes = snapshot
                .granted_not_received_bytes
                .checked_add(window.funded_bytes)?;
            snapshot.received_not_claimed_bytes = snapshot
                .received_not_claimed_bytes
                .checked_add(window.queued_bytes)?;
            snapshot.max_instance_window_used_bytes = snapshot
                .max_instance_window_used_bytes
                .max(window.funded_bytes + window.queued_bytes);
            snapshot.decoding += instance.decoding.load(Ordering::Acquire);
            snapshot.preparing += instance.preparing.load(Ordering::Acquire);
            snapshot.pending_demands += window
                .streams
                .values()
                .filter(|flow| !flow.advertised.is_empty())
                .count();
        }
        Some(snapshot)
    }
}

#[derive(Clone)]
pub struct ExchangeSlotInstance {
    core: Arc<Registry>,
    instance: Arc<Instance>,
}

pub(super) struct ClaimedUnit {
    pub stream: ExchangeStreamIdentity,
    pub sequence: ExchangeUnitSequence,
    pub payload: AlignedExchangeUnit,
}

pub(super) struct ActiveExchangeDecode<'a>(&'a AtomicUsize);

impl Drop for ActiveExchangeDecode<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl ExchangeSlotInstance {
    #[cfg(novarocks_dev_controls)]
    pub(super) fn memory_scope(&self) -> Option<&novarocks_memory::MemoryScope> {
        self.instance.binding.as_ref()?.memory_scope()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Window> {
        self.instance
            .state
            .lock()
            .expect("exchange credit instance")
    }

    fn publish(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        if let Some(listener) = self.core.listener.get() {
            listener.changed(ExchangeStreamObservation { stream, facts });
        }
        self.instance.observable.defer_notify().arm();
    }

    fn delivery_account(&self) -> Option<&Account> {
        self.instance
            .binding
            .as_ref()
            .and_then(QueryMemoryBinding::delivery_account)
    }

    pub(super) fn in_work<T>(&self, step: impl FnOnce() -> T) -> Result<T, ExchangeFailure> {
        if let Some(binding) = &self.instance.binding
            && let Some(scope) = binding.memory_scope()
        {
            let value = scope.run(step).map_err(|_| {
                ExchangeSlotError::Publication(
                    novarocks_memory::WorkPublicationError::BindingUnavailable.into(),
                )
            })?;
            return binding
                .check_live_limit()
                .map(|()| value)
                .map_err(Into::into);
        }
        match self.delivery_account() {
            Some(work) => work.run_work_scope(step).map_err(|source| {
                ExchangeFailure::from(ExchangeSlotError::Publication(source.into()))
            }),
            None => Ok(step()),
        }
    }

    fn funding(
        &self,
        range: ExchangeUnitRange,
    ) -> Result<Option<AlignedWireFunding>, ExchangeFundingUnavailable> {
        self.instance
            .binding
            .as_ref()
            .filter(|binding| {
                binding.memory_scope().is_some() || binding.delivery_account().is_some()
            })
            .map(|binding| {
                AlignedWireFunding::request(binding, &self.instance.recipe, range.wire_bytes)
            })
            .transpose()
    }

    fn prepare_records(&self, capacity: usize) -> Result<VecDeque<Unit>, ExchangeFailure> {
        use std::alloc::Layout;
        let layout = Layout::array::<Unit>(capacity).map_err(|_| {
            ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation {
                bytes: u64::MAX,
            })
        })?;
        let mut records = VecDeque::new();
        let mut allocate = || records.try_reserve_exact(capacity).is_ok();
        let allocated = match self.delivery_account() {
            Some(work) => {
                let mut allocated = false;
                work.run_work_scope(|| {
                    work.run_prepaid_allocation(layout, || {
                        allocated = allocate();
                        allocated
                    })
                })
                .map_err(|error| ExchangeSlotError::Publication(error.into()))?
                .map_err(|error| ExchangeSlotError::Publication(error.into()))?;
                allocated
            }
            None => self.in_work(allocate)?,
        };
        if !allocated {
            return Err(ExchangeSlotError::Receipt(
                ExchangeReceiptError::RecordStorageAllocation {
                    bytes: layout.size() as u64,
                },
            )
            .into());
        }
        Ok(records)
    }

    fn pool_version(&self) -> Option<u64> {
        self.instance
            .binding
            .as_ref()
            .and_then(QueryMemoryBinding::memory_scope)
            .map(|scope| scope.query().pool().decrease_version())
    }

    fn refill(&self) -> Result<(), ExchangeFailure> {
        self.refill_for(RefillCaller::Service).map(|_| ())
    }

    fn refill_for(&self, caller: RefillCaller) -> Result<RefillProgress, ExchangeFailure> {
        self.refill_with(
            caller,
            |range| self.funding(range),
            |capacity| self.prepare_records(capacity),
        )
    }

    fn finish_data_refill(
        &self,
        mut state: std::sync::MutexGuard<'_, Window>,
        continuation: Option<RefillContinuation>,
    ) -> RefillProgress {
        state.refill_continuation = continuation;
        state.granting = false;
        drop(state);
        if continuation.is_some() {
            self.instance.observable.defer_notify().arm();
        }
        RefillProgress::EndDataStep
    }

    fn refill_with(
        &self,
        caller: RefillCaller,
        mut fund: impl FnMut(
            ExchangeUnitRange,
        ) -> Result<Option<AlignedWireFunding>, ExchangeFundingUnavailable>,
        mut prepare_records: impl FnMut(usize) -> Result<VecDeque<Unit>, ExchangeFailure>,
    ) -> Result<RefillProgress, ExchangeFailure> {
        let mut continuation = {
            let mut state = self.state();
            if state.closed
                || state.granting
                || state.refused.is_some()
                || state.waiting_for_work.is_some()
                || match caller {
                    RefillCaller::DataContinuation => state.refill_continuation.is_none(),
                    RefillCaller::DataClaim => state.refill_continuation.is_some(),
                    RefillCaller::Service => false,
                }
            {
                return Ok(RefillProgress::Continue);
            }
            state.granting = true;
            if caller == RefillCaller::DataContinuation {
                state.refill_continuation.take()
            } else {
                None
            }
        };
        loop {
            let candidate = {
                let mut state = self.state();
                let reserved = state.retained_head;
                let candidate = if state.closed || state.refused.is_some() {
                    None
                } else {
                    state.candidate(
                        self.core.window_bytes,
                        &self.instance.policy,
                        continuation.take(),
                    )
                };
                if state.retained_head.is_some() && state.retained_head != reserved {
                    self.core.reserved_heads.fetch_add(1, Ordering::Relaxed);
                }
                if candidate.is_none() {
                    state.granting = false;
                }
                candidate
            };
            let Some(candidate) = candidate else {
                return Ok(RefillProgress::Continue);
            };
            let pool = self
                .instance
                .binding
                .as_ref()
                .and_then(QueryMemoryBinding::memory_scope)
                .map(|scope| scope.query().pool());
            let pool_wait = pool.map(|pool| {
                let registration = pool.register_decrease_wait();
                GrantWait::Pool {
                    version: pool.decrease_version(),
                    _registration: registration,
                }
            });
            let mut granted = VecDeque::new();
            let mut error = None;
            for range in candidate.ranges {
                match fund(range) {
                    Ok(funding) => {
                        granted.push_back(Unit {
                            range,
                            phase: UnitPhase::Reserved(funding),
                        });
                    }
                    Err(failure) => {
                        self.core.work_refused.fetch_add(1, Ordering::Relaxed);
                        error = Some((range, failure));
                        break;
                    }
                }
            }
            let mut state = self.state();
            if state.closed
                || state.refused.is_some()
                || state.streams[&candidate.stream].head().is_none()
            {
                // A stopped sender can annul the refusal, but the consumer
                // still closes the step before funding another range.
                if caller.ends_data_step() && error.is_some() {
                    drop(state);
                    drop(granted);
                    let state = self.state();
                    let continuation = (!state.closed && state.refused.is_none())
                        .then_some(RefillContinuation::Recheck);
                    return Ok(self.finish_data_refill(state, continuation));
                }
                drop(state);
                drop(granted);
                continue;
            }
            if granted.is_empty() {
                // A concurrent claim or Stop could not start a second refill.
                // The consumer keeps the original range for its next data step.
                let (range, error) = error.expect("a nonempty candidate was refused");
                let freed_window = state.occupied_bytes() < candidate.occupied_bytes;
                if caller.ends_data_step() && (!candidate.necessary || freed_window) {
                    let continuation =
                        freed_window.then_some(RefillContinuation::Retry(candidate.stream, range));
                    return Ok(self.finish_data_refill(state, continuation));
                }
                if freed_window {
                    drop(state);
                    continue;
                }
                state.granting = false;
                if candidate.necessary {
                    if let Some(wait) = GrantWait::from_unavailable(&error, pool_wait) {
                        state.waiting_for_work = Some((candidate.stream, wait));
                        let watch = || {
                            self.core
                                .funding_waiters
                                .lock()
                                .expect("exchange Work waiters")
                                .insert(self.instance.key, Arc::downgrade(&self.instance))
                        };
                        match &self.core.observation {
                            Some(observation) => {
                                observation.run_service(watch);
                            }
                            None => {
                                watch();
                            }
                        }
                        // A refund may beat waiter publication. Check the
                        // same registered version again before parking.
                        let moved = state
                            .waiting_for_work
                            .as_ref()
                            .is_some_and(|(_, wait)| wait.moved(None, self.pool_version()));
                        if moved {
                            state.waiting_for_work = None;
                            self.core
                                .funding_waiters
                                .lock()
                                .expect("exchange funding waiters")
                                .remove(&self.instance.key);
                            if caller.ends_data_step() {
                                return Ok(self.finish_data_refill(
                                    state,
                                    Some(RefillContinuation::Retry(candidate.stream, range)),
                                ));
                            }
                            state.granting = true;
                            drop(state);
                            continue;
                        }
                        return Ok(if caller.ends_data_step() {
                            RefillProgress::EndDataStep
                        } else {
                            RefillProgress::Continue
                        });
                    }
                    let failure = ExchangeFailure::from(error).into_execution();
                    state.refused = Some(failure.clone());
                    return Err(ExchangeFailure::Execution(failure));
                }
                return Ok(RefillProgress::Continue);
            }
            let flow = &state.streams[&candidate.stream];
            let records = flow.units.len();
            let capacity = flow.units.capacity();
            drop(state);
            let prepared = loop {
                let needed = records.saturating_add(granted.len());
                if needed <= capacity {
                    break Ok(None);
                }
                let preferred = needed.max(capacity.saturating_mul(2));
                let mut prepared = prepare_records(preferred);
                if prepared.is_err() && preferred > needed {
                    prepared = prepare_records(needed);
                }
                match prepared {
                    Ok(replacement) => break Ok(Some(replacement)),
                    Err(error) if granted.len() == 1 => break Err(error),
                    Err(_) => {
                        self.core.work_refused.fetch_add(1, Ordering::Relaxed);
                        granted.truncate(granted.len().div_ceil(2));
                    }
                }
            };
            let mut state = self.state();
            if state.closed
                || state.refused.is_some()
                || state.streams[&candidate.stream].head().is_none()
            {
                if caller.ends_data_step() && (error.is_some() || prepared.is_err()) {
                    drop(state);
                    drop(prepared);
                    drop(granted);
                    let state = self.state();
                    let continuation = (!state.closed && state.refused.is_none())
                        .then_some(RefillContinuation::Recheck);
                    return Ok(self.finish_data_refill(state, continuation));
                }
                drop(state);
                drop(prepared);
                drop(granted);
                continue;
            }
            let mut replacement = match prepared {
                Ok(replacement) => replacement,
                Err(failure) => {
                    self.core.work_refused.fetch_add(1, Ordering::Relaxed);
                    let released_records = state.occupied_bytes() < candidate.occupied_bytes
                        || state.streams[&candidate.stream].units.len() < records;
                    if caller.ends_data_step() && (!candidate.necessary || released_records) {
                        drop(state);
                        drop(granted);
                        let state = self.state();
                        let continuation = if state.closed || state.refused.is_some() {
                            None
                        } else if let Some(range) = state.streams[&candidate.stream].head() {
                            let released = state.occupied_bytes() < candidate.occupied_bytes
                                || state.streams[&candidate.stream].units.len() < records;
                            released.then_some(RefillContinuation::Retry(candidate.stream, range))
                        } else {
                            Some(RefillContinuation::Recheck)
                        };
                        return Ok(self.finish_data_refill(state, continuation));
                    }
                    if released_records {
                        drop(state);
                        drop(granted);
                        continue;
                    }
                    state.granting = false;
                    if candidate.necessary {
                        let failure = failure.into_execution();
                        state.refused = Some(failure.clone());
                        return Err(ExchangeFailure::Execution(failure));
                    }
                    return Ok(RefillProgress::Continue);
                }
            };
            let freed_window = state.occupied_bytes() < candidate.occupied_bytes;
            let flow = state
                .streams
                .get_mut(&candidate.stream)
                .expect("candidate roster");
            assert!(
                flow.advertised
                    .iter()
                    .zip(&granted)
                    .all(|(advertised, unit)| *advertised == unit.range)
            );
            let growth = granted
                .iter()
                .map(|unit| unit.range.wire_bytes)
                .sum::<u64>();
            let credit = flow
                .credit
                .extend(granted.iter().map(|unit| unit.range))
                .expect("the chosen prefix is contiguous");
            if let Some(new) = &mut replacement {
                new.append(&mut flow.units);
                std::mem::swap(&mut flow.units, new);
            }
            flow.advertised.drain(..granted.len());
            flow.units.append(&mut granted);
            flow.credit = credit;
            flow.facts.credit_end_offset = credit.end_offset();
            let facts = flow.facts;
            state.funded_bytes += growth;
            state.last_grant = Some(candidate.stream);
            state.retained_head = None;
            if candidate.necessary {
                self.core.floor_grants.fetch_add(1, Ordering::Relaxed);
            }
            self.core
                .credit_publications
                .fetch_add(1, Ordering::Relaxed);
            if caller.ends_data_step()
                && let Some((range, _)) = error
            {
                if freed_window {
                    state.refill_continuation =
                        Some(RefillContinuation::Retry(candidate.stream, range));
                }
                state.granting = false;
                drop(state);
                drop(replacement);
                self.publish(candidate.stream, facts);
                return Ok(RefillProgress::EndDataStep);
            }
            drop(state);
            drop(replacement);
            self.publish(candidate.stream, facts);
        }
    }

    pub(super) fn facts(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamFacts, ExchangeSlotError> {
        self.state()
            .streams
            .get(&stream)
            .map(|flow| flow.facts)
            .ok_or(ExchangeSlotError::UnknownStream(stream))
    }

    pub(super) fn register_backlog(
        &self,
        stream: ExchangeStreamIdentity,
        backlog: ExchangeBacklog,
    ) -> Result<ExchangeStreamFacts, ExchangeFailure> {
        self.in_work(|| {
            let mut state = self.state();
            if let Some(failure) = &state.refused {
                return Err(ExchangeFailure::Execution(failure.clone()));
            }
            let closed = state.closed;
            let flow = state
                .streams
                .get_mut(&stream)
                .ok_or(ExchangeSlotError::UnknownStream(stream))?;
            if !closed && !flow.facts.sender_stopped && flow.facts.receiver_closed.is_none() {
                flow.register(&backlog, self.instance.max_unit_bytes)
                    .map_err(ExchangeSlotError::from)?;
            }
            Ok(())
        })??;
        self.refill()?;
        Ok(self.facts(stream)?)
    }

    pub(super) fn observe_end(
        &self,
        stream: ExchangeStreamIdentity,
        end: ExchangeEnd,
    ) -> Result<ExchangeStreamFacts, ExchangeFailure> {
        let mut state = self.state();
        let closed = state.closed;
        let flow = state
            .streams
            .get_mut(&stream)
            .ok_or(ExchangeSlotError::UnknownStream(stream))?;
        let original = flow.facts;
        if !closed && !flow.facts.sender_stopped {
            flow.publish_end(end).map_err(ExchangeSlotError::from)?;
        }
        let facts = flow.facts;
        state.refresh_stream(stream);
        drop(state);
        if facts != original {
            self.publish(stream, facts);
        }
        Ok(facts)
    }

    pub(super) fn stop_sender(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamFacts, ExchangeFailure> {
        let mut state = self.state();
        let flow = state
            .streams
            .get_mut(&stream)
            .ok_or(ExchangeSlotError::UnknownStream(stream))?;
        flow.facts.sender_stopped = true;
        let facts = flow.facts;
        flow.advertised.clear();
        let mut dropped = Vec::new();
        flow.units.retain_mut(|unit| {
            if let UnitPhase::Reserved(funding) = &mut unit.phase {
                dropped.push((unit.range.wire_bytes, funding.take()));
                false
            } else {
                true
            }
        });
        state.funded_bytes -= dropped.iter().map(|(bytes, _)| *bytes).sum::<u64>();
        if state
            .waiting_for_work
            .as_ref()
            .is_some_and(|(candidate, _)| *candidate == stream)
        {
            state.waiting_for_work = None;
            self.core
                .funding_waiters
                .lock()
                .expect("exchange Work waiters")
                .remove(&self.instance.key);
        }
        state.refresh_stream(stream);
        drop(state);
        drop(dropped);
        self.publish(stream, facts);
        self.refill()?;
        Ok(facts)
    }

    pub(super) fn observe_received_batch(&self, units: usize, bytes: u64) {
        self.core.data_calls.fetch_add(1, Ordering::Relaxed);
        self.core
            .data_units
            .fetch_add(units as u64, Ordering::Relaxed);
        self.core
            .data_wire_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(super) fn receive(
        &self,
        stream: ExchangeStreamIdentity,
        range: ExchangeUnitRange,
        payload: &[u8],
        measurements: Option<&TaskExecutionMeasurements>,
    ) -> Result<ExchangeAdmissionVerdict, ExchangeFailure> {
        if range.wire_bytes != payload.len() as u64 {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::InvalidWireBytes).into());
        }
        let funding = {
            let mut state = self.state();
            if let Some(failure) = &state.refused {
                return Err(ExchangeFailure::Execution(failure.clone()));
            }
            let closed = state.closed;
            let flow = state
                .streams
                .get_mut(&stream)
                .ok_or(ExchangeSlotError::UnknownStream(stream))?;
            if flow.end.is_some_and(|end| range.sequence >= end.sequence) {
                return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::EndConflict).into());
            }
            if closed
                || flow.facts.sender_stopped
                || range.sequence.get() <= flow.facts.custody_through
            {
                self.core.replayed_items.fetch_add(1, Ordering::Relaxed);
                return Ok(ExchangeAdmissionVerdict::Idempotent);
            }
            let unit = flow
                .units
                .iter_mut()
                .find(|unit| unit.range.sequence == range.sequence)
                .ok_or(ExchangeSlotError::Receipt(
                    ExchangeReceiptError::MissingGrant,
                ))?;
            if unit.range != range {
                return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::UnitConflict).into());
            }
            if let UnitPhase::Reserved(funding) = &mut unit.phase {
                let funding = funding.take();
                unit.phase = UnitPhase::Preparing;
                self.instance.preparing.fetch_add(1, Ordering::Release);
                funding
            } else {
                self.core.replayed_items.fetch_add(1, Ordering::Relaxed);
                return Ok(ExchangeAdmissionVerdict::Idempotent);
            }
        };
        let obligation = CustodyObligation {
            owner: self,
            stream,
            range,
            settled: false,
        };
        let backing = self
            .in_work(|| AlignedExchangeUnit::copy_from(payload, &self.instance.recipe, funding))
            .and_then(|result| result);
        obligation.complete(backing, measurements)
    }

    pub(super) fn claim(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
    ) -> Result<Option<ClaimedUnit>, ExchangeFailure> {
        self.claim_with(consumer, source, RefillCaller::Service)
            .map(|(unit, _)| unit)
    }

    pub(super) fn claim_for_data_step(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
        first_poll: bool,
    ) -> Result<(Option<ClaimedUnit>, bool), ExchangeFailure> {
        if first_poll
            && self.refill_for(RefillCaller::DataContinuation)? == RefillProgress::EndDataStep
        {
            return Ok((None, true));
        }
        self.claim_with(consumer, source, RefillCaller::DataClaim)
            .map(|(unit, progress)| (unit, progress == RefillProgress::EndDataStep))
    }

    fn claim_with(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
        caller: RefillCaller,
    ) -> Result<(Option<ClaimedUnit>, RefillProgress), ExchangeFailure> {
        let mut state = self.state();
        if let Some(failure) = &state.refused {
            return Err(ExchangeFailure::Execution(failure.clone()));
        }
        let Some((stream, index)) =
            state.choose_ready(consumer, self.instance.policy.order, source)
        else {
            return Ok((None, RefillProgress::Continue));
        };
        let unit = &mut state
            .streams
            .get_mut(&stream)
            .expect("selected stream")
            .units[index];
        let range = unit.range;
        let UnitPhase::Ready(payload) =
            std::mem::replace(&mut unit.phase, UnitPhase::Claimed(consumer))
        else {
            unreachable!("the selected Unit is ready");
        };
        state.queued_bytes -= range.wire_bytes;
        state.ready_units -= 1;
        state.last_claim = Some(stream);
        state.refresh_stream(stream);
        drop(state);
        let progress = self.refill_for(caller).inspect_err(|_| {
            self.instance.observable.defer_notify().arm();
        })?;
        Ok((
            Some(ClaimedUnit {
                stream,
                sequence: range.sequence,
                payload,
            }),
            progress,
        ))
    }

    pub(super) fn publish_handoffs(
        &self,
        consumer: u64,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
    ) -> Result<(), ExchangeSlotError> {
        let mut state = self.state();
        if state.closed {
            return Ok(());
        }
        for (index, (stream, seq)) in through.iter().enumerate() {
            if through[..index].contains(&(*stream, *seq)) {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
            let flow = state
                .streams
                .get(stream)
                .ok_or(ExchangeSlotError::UnknownStream(*stream))?;
            let mut earlier = false;
            let mut found = false;
            for unit in &flow.units {
                if unit.range.sequence == *seq {
                    found = matches!(unit.phase, UnitPhase::Claimed(owner) if owner == consumer);
                    break;
                }
                if self.instance.policy.order == ExchangeInputOrder::OrderedPerStream
                    && !through[..index].contains(&(*stream, unit.range.sequence))
                {
                    earlier = true;
                }
            }
            if !found || earlier {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
        }
        for (stream, seq) in through {
            let flow = state.streams.get_mut(stream).expect("validated stream");
            let index = flow
                .units
                .iter()
                .position(|unit| unit.range.sequence == *seq)
                .expect("validated claim");
            flow.units.remove(index);
            state.refresh_stream(*stream);
        }
        drop(state);
        self.instance.observable.defer_notify().arm();
        Ok(())
    }

    pub(super) fn status(&self, consumer: u64) -> (usize, usize, bool, bool) {
        let state = self.state();
        let ready = state
            .choose_ready(consumer, self.instance.policy.order, None)
            .is_some();
        (
            state.ready_units,
            state.drained_streams,
            ready,
            state.closed || state.refused.is_some(),
        )
    }

    #[cfg(test)]
    pub(super) fn snapshot(&self) -> ReceiverTestSnapshot {
        let state = self.state();
        let held_units = state
            .streams
            .values()
            .flat_map(|flow| &flow.units)
            .filter(|unit| !matches!(unit.phase, UnitPhase::Claimed(_)))
            .count();
        ReceiverTestSnapshot {
            held_units,
            decoding: self.instance.decoding.load(Ordering::Acquire),
            preparing: self.instance.preparing.load(Ordering::Acquire),
        }
    }

    pub(super) fn observe_decoder(&self) -> ActiveExchangeDecode<'_> {
        self.instance.decoding.fetch_add(1, Ordering::Release);
        ActiveExchangeDecode(&self.instance.decoding)
    }

    pub(super) fn complete(&self) -> Result<(), ExchangeFailure> {
        let mut state = self.state();
        if state.closed || state.refused.is_some() || !state.streams.values().all(Stream::consumed)
        {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::InputNotConsumed).into());
        }
        let mut changed = Vec::new();
        for (stream, flow) in &mut state.streams {
            let close = ExchangeUnitCloseDisposition::Consumed {
                final_sequence: flow.end.expect("consumed stream has End").sequence,
            };
            if flow.facts.receiver_closed != Some(close) {
                flow.facts.receiver_closed = Some(close);
                changed.push((*stream, flow.facts));
            }
        }
        drop(state);
        for (stream, facts) in changed {
            self.publish(stream, facts);
        }
        Ok(())
    }

    pub fn stream_snapshot(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeSlotStreamSnapshot, ExchangeSlotError> {
        let facts = self.facts(stream)?;
        let handed_off_through = match facts.receiver_closed {
            Some(ExchangeUnitCloseDisposition::Consumed { final_sequence }) => final_sequence.get(),
            _ => 0,
        };
        Ok(ExchangeSlotStreamSnapshot {
            facts,
            observed_end: facts.observed_end_sequence,
            handed_off_through,
        })
    }

    pub(super) fn retire(&self, failed: bool) {
        let mut state = self.state();
        if state.closed {
            return;
        }
        state.closed = true;
        state.refill_continuation = None;
        state.waiting_for_work = None;
        let mut retired = Vec::new();
        let mut changed = Vec::new();
        let mut preparing_bytes = 0;
        for (stream, flow) in &mut state.streams {
            if !failed && flow.facts.receiver_closed.is_none() {
                flow.facts.receiver_closed = Some(ExchangeUnitCloseDisposition::Withdrawn);
            }
            changed.push((*stream, flow.facts));
            preparing_bytes += flow
                .units
                .iter()
                .filter(|unit| matches!(unit.phase, UnitPhase::Preparing))
                .map(|unit| unit.range.wire_bytes)
                .sum::<u64>();
            retired.push(std::mem::take(&mut flow.units));
            drop(std::mem::take(&mut flow.advertised));
        }
        state.funded_bytes = preparing_bytes;
        state.queued_bytes = 0;
        state.ready_units = 0;
        state.ready_streams.clear();
        drop(state);
        self.core
            .funding_waiters
            .lock()
            .expect("exchange Work waiters")
            .remove(&self.instance.key);
        self.core
            .directory
            .lock()
            .expect("exchange credit directory")
            .remove(&self.instance.key);
        drop(retired);
        if !failed {
            for (stream, facts) in changed {
                self.publish(stream, facts);
            }
        } else {
            self.instance.observable.defer_notify().arm();
        }
    }
}

/// The sole preparer settles the original live grant after its copy returns.
struct CustodyObligation<'a> {
    owner: &'a ExchangeSlotInstance,
    stream: ExchangeStreamIdentity,
    range: ExchangeUnitRange,
    settled: bool,
}

impl CustodyObligation<'_> {
    fn complete(
        mut self,
        backing: Result<AlignedExchangeUnit, ExchangeFailure>,
        measurements: Option<&TaskExecutionMeasurements>,
    ) -> Result<ExchangeAdmissionVerdict, ExchangeFailure> {
        let mut state = self.owner.state();
        self.settled = true;
        if state.closed {
            state.funded_bytes -= self.range.wire_bytes;
            return Ok(ExchangeAdmissionVerdict::Idempotent);
        }
        let previous_failure = state.refused.clone();
        let flow = state.streams.get_mut(&self.stream).expect("custody roster");
        let index = flow
            .units
            .iter()
            .position(|unit| unit.range == self.range && matches!(unit.phase, UnitPhase::Preparing))
            .ok_or(ExchangeSlotError::Receipt(
                ExchangeReceiptError::InvalidCustodyObligation,
            ))?;
        if let Some(failure) = previous_failure {
            flow.units.remove(index);
            state.funded_bytes -= self.range.wire_bytes;
            return Err(ExchangeFailure::Execution(failure));
        }
        let result = match backing {
            Ok(backing) => {
                flow.units[index].phase = UnitPhase::Ready(backing);
                flow.advance_custody();
                let facts = flow.facts;
                state.queued_bytes += self.range.wire_bytes;
                state.ready_units += 1;
                if let Some(measurements) = measurements {
                    measurements.record_exchange_bytes(self.range.wire_bytes);
                }
                state.refresh_stream(self.stream);
                Ok(facts)
            }
            Err(error) => {
                flow.units.remove(index);
                let failure = error.into_execution();
                state.refused = Some(failure.clone());
                Err(ExchangeFailure::Execution(failure))
            }
        };
        state.funded_bytes -= self.range.wire_bytes;
        drop(state);
        let facts = result?;
        self.owner.publish(self.stream, facts);
        Ok(ExchangeAdmissionVerdict::Applied)
    }
}

impl Drop for CustodyObligation<'_> {
    fn drop(&mut self) {
        self.owner
            .instance
            .preparing
            .fetch_sub(1, Ordering::Release);
        if self.settled {
            return;
        }
        let mut state = self.owner.state();
        if state.closed {
            state.funded_bytes -= self.range.wire_bytes;
            return;
        }

        let flow = state.streams.get_mut(&self.stream).expect("custody roster");
        if let Some(index) = flow
            .units
            .iter()
            .position(|unit| unit.range == self.range && matches!(unit.phase, UnitPhase::Preparing))
        {
            flow.units.remove(index);
            state.funded_bytes -= self.range.wire_bytes;
        }
    }
}

#[cfg(test)]
mod tests;
