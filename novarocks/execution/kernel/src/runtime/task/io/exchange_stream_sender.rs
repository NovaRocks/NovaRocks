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

//! Task-owned ordered retention and process-owned scheduling for Exchange units.
//!
//! Retention is local to an exact stream. A process permit covers only actual
//! transport activity and survives cancellation until that activity exits.
//! Neither state lock is held across a transport or observer callback.

// Design: ADR-0363 (docs/adr/ADR-0363-let-exchange-receivers-bound-delivery.md)
// Design: ADR-0311 (docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::failure::{FailureClass, FailureFact, FailureProjection};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeBacklog, ExchangeBatchRange, ExchangeEnd, ExchangeStreamFacts,
    ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::ordered_retained_stream::{
    PublishedStreamRange, RetainedStreamSnapshot, StreamError,
};
use novarocks_execution_types::{ExchangeDeliveryRequirement, ExchangeStreamIdentity};
use tokio_util::sync::CancellationToken;

use crate::runtime::endpoint::RuntimeEndpoint;
use crate::runtime::observable::Observable;
use crate::runtime::task::{ExecutionFailure, ExecutionReason, SharedDomainFailure};

use super::ExchangeFrameTransmitter;
use super::exchange::ExchangeNormalCloseAccepted;
#[cfg(novarocks_dev_controls)]
use super::exchange::ExchangeSendTestPhase;
use super::exchange_retained_payload::{ExchangeRetainedPayload, SendBufferObligation};
use super::exchange_unit::{
    EXCHANGE_ROUTE_FAILURE_STOP, ExchangeCallActivity, ExchangeCallMemory, ExchangeCallOutcome,
    ExchangeDeliverySizing, ExchangeDemandCallOutcome, ExchangeDemandEntry,
    ExchangeDemandOperation, ExchangeGrantNotice, ExchangeUnitFrame, ExchangeUnitPayload,
    ExchangeUnitReceiverFrame,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeUnitSenderError {
    InvalidLimits,
    InvalidStream,
    EmptyPayload,
    Stopped,
    AfterEnd,
    RetentionBacking(SharedDomainFailure),
    TaskMemory(ExecutionFailure),
    Kernel(StreamError),
}

impl fmt::Display for ExchangeUnitSenderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => {
                f.write_str("exchange sender limits must be positive and representable")
            }
            Self::InvalidStream => {
                f.write_str("exchange sender count does not cover its exact stream")
            }
            Self::EmptyPayload => f.write_str("exchange data unit must contain wire bytes"),
            Self::Stopped => f.write_str("exchange stream sender has stopped"),
            Self::AfterEnd => f.write_str("exchange stream cannot publish after End"),
            Self::RetentionBacking(error) => error.fmt(f),
            Self::TaskMemory(error) => error.fmt(f),
            Self::Kernel(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeUnitSenderError {}
impl FailureProjection for ExchangeUnitSenderError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Kernel(error) => return error.failure_fact(),
            Self::RetentionBacking(error) => return error.failure_fact(),
            Self::TaskMemory(error) => return error.failure_fact(),
            _ => {}
        }
        let class = match self {
            Self::Stopped => FailureClass::Control,
            _ => FailureClass::Invariant,
        };
        FailureFact::new(class, ExecutionReason::ExchangeStreamContract.reason())
    }
}

fn contract_failure() -> FailureFact {
    FailureFact::new(
        FailureClass::Invariant,
        ExecutionReason::ExchangeStreamContract.reason(),
    )
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeSendActivitySnapshot {
    pub bytes: usize,
    pub calls: usize,
    pub waiting_streams: usize,
    pub counters: ExchangeSendCounters,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeSendCounters {
    pub data_rpcs: u64,
    pub data_units: u64,
    pub data_wire_bytes: u64,
    pub replay_units: u64,
    pub replay_wire_bytes: u64,
    pub piggybacked_backlogs: u64,
    pub piggybacked_ends: u64,
    pub standalone_backlogs: u64,
    pub standalone_ends: u64,
}

struct ScheduleState {
    bytes: usize,
    calls: usize,
    peers: HashMap<WorkerProcessId, usize>,
    waiting:
        BTreeMap<QueryExecutionId, VecDeque<(ExchangeStreamIdentity, Weak<ExchangeStreamSender>)>>,
    queries: VecDeque<QueryExecutionId>,
    queued: BTreeSet<ExchangeStreamIdentity>,
    driving: bool,
    revision: u64,
    counters: ExchangeSendCounters,
}

impl ScheduleState {
    fn enqueue(&mut self, sender: &Arc<ExchangeStreamSender>) {
        let stream = sender.config.stream;
        let query = stream.source().task().query_execution_id();
        if self.queued.insert(stream) {
            self.waiting
                .entry(query)
                .or_insert_with(|| {
                    self.queries.push_back(query);
                    VecDeque::new()
                })
                .push_back((stream, Arc::downgrade(sender)));
        }
    }

    fn pop(&mut self) -> Option<(ExchangeStreamIdentity, Weak<ExchangeStreamSender>)> {
        let query = self.queries.pop_front()?;
        let queue = self.waiting.get_mut(&query).expect("queued exchange query");
        let entry = queue.pop_front().expect("nonempty exchange query queue");
        if queue.is_empty() {
            self.waiting.remove(&query);
        } else {
            self.queries.push_back(query);
        }
        self.queued.remove(&entry.0);
        Some(entry)
    }
}

/// Instantiate once per execution process. Queued streams own no shared permit.
pub struct ExchangeUnitSendScheduler {
    max_calls_per_peer: usize,
    state: Mutex<ScheduleState>,
    observation: Option<novarocks_memory::lane::LaneShards>,
}

impl ExchangeUnitSendScheduler {
    pub fn try_new(
        max_calls_per_peer: usize,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Result<Arc<Self>, ExchangeUnitSenderError> {
        if max_calls_per_peer == 0 {
            return Err(ExchangeUnitSenderError::InvalidLimits);
        }
        Ok(Arc::new(Self {
            max_calls_per_peer,
            observation,
            state: Mutex::new(ScheduleState {
                bytes: 0,
                calls: 0,
                peers: HashMap::new(),
                waiting: BTreeMap::new(),
                queries: VecDeque::new(),
                queued: BTreeSet::new(),
                driving: false,
                revision: 0,
                counters: ExchangeSendCounters::default(),
            }),
        }))
    }

    pub fn snapshot(&self) -> ExchangeSendActivitySnapshot {
        let state = self.state.lock().expect("exchange unit scheduler lock");
        ExchangeSendActivitySnapshot {
            bytes: state.bytes,
            calls: state.calls,
            waiting_streams: state.queued.len(),
            counters: state.counters,
        }
    }

    pub fn try_snapshot(&self) -> Option<ExchangeSendActivitySnapshot> {
        let state = self.state.try_lock().ok()?;
        Some(ExchangeSendActivitySnapshot {
            bytes: state.bytes,
            calls: state.calls,
            waiting_streams: state.queued.len(),
            counters: state.counters,
        })
    }

    fn update_state<T>(&self, step: impl FnOnce(&mut ScheduleState) -> T) -> T {
        let update = || step(&mut self.state.lock().expect("exchange unit scheduler lock"));
        match &self.observation {
            Some(owner) => owner.run_service(update),
            None => update(),
        }
    }

    fn request(self: &Arc<Self>, sender: &Arc<ExchangeStreamSender>) {
        self.update_state(|state| {
            state.enqueue(sender);
            state.revision = state.revision.wrapping_add(1);
        });
        self.drive();
    }

    fn drive(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().expect("exchange unit scheduler lock");
            if state.driving {
                return;
            }
            state.driving = true;
        }
        loop {
            let (count, revision) = {
                let state = self.state.lock().expect("exchange unit scheduler lock");
                (state.queued.len(), state.revision)
            };
            let mut sent = false;
            let mut parked = Vec::new();
            for _ in 0..count {
                let entry = self.update_state(ScheduleState::pop);
                let Some((stream, weak)) = entry else {
                    continue;
                };
                let Some(sender) = weak.upgrade() else {
                    continue;
                };
                if !sender.can_send() {
                    continue;
                }
                let peer = stream.destination().worker_process_id();
                let reserved = self.update_state(|state| {
                    let peer_calls = state.peers.get(&peer).copied().unwrap_or(0);
                    if peer_calls >= self.max_calls_per_peer {
                        return false;
                    }
                    state.calls += 1;
                    *state.peers.entry(peer).or_default() += 1;
                    true
                });
                if !reserved {
                    parked.push(sender);
                    continue;
                }
                self.requeue_parked(&mut parked);
                let permit = SendPermit {
                    scheduler: Arc::clone(self),
                    peer,
                    bytes: 0,
                };
                // Neither the scheduler lock nor its observation scope
                // encloses the original sender's send and callbacks.
                sender.send(permit);
                sent = true;
                break;
            }
            if !sent {
                self.requeue_parked(&mut parked);
                let mut state = self.state.lock().expect("exchange unit scheduler lock");
                if state.revision != revision && !state.queued.is_empty() {
                    continue;
                }
                state.driving = false;
                return;
            }
        }
    }

    fn requeue_parked(&self, parked: &mut Vec<Arc<ExchangeStreamSender>>) {
        if !parked.is_empty() {
            self.update_state(|state| {
                for sender in parked.iter() {
                    state.enqueue(sender);
                }
            });
            parked.clear();
        }
    }
}

struct SendPermit {
    scheduler: Arc<ExchangeUnitSendScheduler>,
    peer: WorkerProcessId,
    bytes: usize,
}
impl SendPermit {
    fn record_send_start(&mut self, receiver: &ExchangeUnitReceiverFrame, already_offered: u64) {
        let bytes = receiver
            .units
            .iter()
            .map(|unit| unit.payload.len())
            .sum::<usize>();
        let replay = receiver
            .units
            .iter()
            .take_while(|unit| unit.range.sequence.get() <= already_offered);
        let replay_bytes = replay
            .clone()
            .map(|unit| unit.range.wire_bytes)
            .sum::<u64>();
        let replay_units = replay.count() as u64;
        self.scheduler.update_state(|state| {
            state.bytes = state
                .bytes
                .checked_add(bytes)
                .expect("actual exchange payload allocations fit address space");
            let counters = &mut state.counters;
            counters.data_rpcs = counters.data_rpcs.saturating_add(1);
            counters.data_units = counters
                .data_units
                .saturating_add(receiver.units.len() as u64);
            counters.data_wire_bytes = counters.data_wire_bytes.saturating_add(bytes as u64);
            counters.replay_units = counters.replay_units.saturating_add(replay_units);
            counters.replay_wire_bytes = counters.replay_wire_bytes.saturating_add(replay_bytes);
            if receiver.backlog.is_some() {
                counters.piggybacked_backlogs = counters.piggybacked_backlogs.saturating_add(1);
            }
            if receiver.terminal_end.is_some() {
                counters.piggybacked_ends = counters.piggybacked_ends.saturating_add(1);
            }
        });
        self.bytes = bytes;
    }
}
impl Drop for SendPermit {
    fn drop(&mut self) {
        self.scheduler.update_state(|state| {
            state.bytes -= self.bytes;
            state.calls -= 1;
            state.revision = state.revision.wrapping_add(1);
            let count = state
                .peers
                .get_mut(&self.peer)
                .expect("active exchange peer");
            *count -= 1;
            if *count == 0 {
                state.peers.remove(&self.peer);
            }
        });
        self.scheduler.drive();
    }
}

#[derive(Clone, Debug)]
pub struct ExchangeStreamSenderConfig {
    pub stream: ExchangeStreamIdentity,
    pub destination: RuntimeEndpoint,
    pub sender_count: u32,
    pub delivery: ExchangeDeliveryRequirement,
    pub retry_delay: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeStreamSenderStatus {
    Open,
    /// Every item is in receiver custody. This does not author Consumed.
    CustodyComplete,
    /// The destination fenced this exact route. The original Task still
    /// owns the decision to stop this execution.
    AwaitingTaskStop,
    Withdrawn,
    Stopped,
    Failed(FailureFact),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeSenderStopState {
    NotRequired,
    Pending,
    Confirmed,
    Refused(FailureFact),
    RouteRetired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeStreamSenderSnapshot {
    pub retention: RetainedStreamSnapshot,
    pub status: ExchangeStreamSenderStatus,
    pub credit_end_offset: u64,
    pub active_calls: usize,
    /// Original Stop/Demand request captures that have not actually exited.
    pub active_control_calls: usize,
    pub watching: bool,
    pub stop_obligation: ExchangeSenderStopState,
}

/// A borrowed diagnostic sample of existing state, never an exit or capacity proof.
#[derive(Clone, Copy)]
pub(crate) struct ExchangeStreamSenderDiagnosticSnapshot {
    pub(crate) sender: ExchangeStreamSenderSnapshot,
    pub(crate) peer_contact_started: bool,
    pub(crate) stop_active: bool,
    pub(crate) stop_retry_waiting: bool,
    pub(crate) demand_active: bool,
    pub(crate) demand_retry_waiting: bool,
}
impl fmt::Debug for ExchangeStreamSenderDiagnosticSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExchangeStreamSenderDiagnosticSnapshot")
            .field("sender", &self.sender)
            .field("peer_contact_started", &self.peer_contact_started)
            .field("stop_active", &self.stop_active)
            .field("stop_retry_waiting", &self.stop_retry_waiting)
            .field("demand_active", &self.demand_active)
            .field("demand_retry_waiting", &self.demand_retry_waiting)
            .finish()
    }
}

struct RetainedPayload {
    range: ExchangeUnitRange,
    bytes: Bytes,
    _send_buffer: Option<Arc<SendBufferObligation>>,
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum TestSend {
    Unchecked,
    Held(ExchangeSendTestPhase),
    AwaitingTarget,
    Open,
}

struct ActiveCall {
    last_sequence: u64,
    identity: u64,
}

type DemandSignature = (ExchangeUnitSequence, u64);

struct PreparedExchangeSend {
    announced: Option<DemandSignature>,
    identity: u64,
    range: ExchangeBatchRange,
    already_offered: u64,
    frame: ExchangeUnitFrame,
}

struct DeliverySelection {
    count: usize,
    terminal_end: Option<ExchangeEnd>,
    backlog: Option<ExchangeBacklog>,
}

struct SenderState {
    target_bytes: Option<std::num::NonZeroUsize>,
    payloads: VecDeque<RetainedPayload>,
    produced_through: u64,
    offered_through: u64,
    custody_through: u64,
    write_offset: u64,
    retained_bytes: usize,
    credit_end_offset: u64,
    advertised_through: u64,
    end: Option<ExchangeEnd>,
    end_observed: bool,
    end_replay_due: bool,
    status: ExchangeStreamSenderStatus,
    active: BTreeMap<u64, ActiveCall>, // First sequence -> real RPC capture.
    active_control_calls: usize,
    next_call_id: u64,
    replay_due: BTreeSet<u64>,
    retry_pending: BTreeSet<u64>,
    demand_registered: Option<DemandSignature>,
    resynchronizing: bool,
    demand_active: bool,
    demand_retry_waiting: bool,
    watching: bool,
    refreshing: bool,
    refresh_again: bool,
    cleanup_started: bool,
    // Monotonic call-publication fact, independent of current activity. Set
    // under this lock before any demand, subscription or delivery can escape.
    peer_contact_started: bool,
    stop_obligation: ExchangeSenderStopState,
    stop_active: bool,
    stop_retry_waiting: bool,
    #[cfg(novarocks_dev_controls)]
    test_send: TestSend,
}

impl SenderState {
    #[cfg(novarocks_dev_controls)]
    fn held_sealed_backlog(&self) -> Option<(usize, usize)> {
        (self.test_send == TestSend::Held(ExchangeSendTestPhase::BeforeDemand)
            && self.end.is_some())
        .then_some((self.payloads.len(), self.retained_bytes))
    }

    fn payload_index(&self, sequence: u64) -> Option<usize> {
        let offset = sequence.checked_sub(self.payloads.front()?.range.sequence.get())?;
        let index = usize::try_from(offset).ok()?;
        (index < self.payloads.len()).then_some(index)
    }

    fn data_through(&self) -> u64 {
        self.end
            .map_or(self.produced_through, |end| end.sequence.get() - 1)
    }

    fn retention(&self) -> RetainedStreamSnapshot {
        RetainedStreamSnapshot {
            produced_through: self.produced_through,
            offered_through: self.offered_through,
            consumed_through: self.custody_through,
            data_positions: self.payloads.len(),
            payload_bytes: self.retained_bytes,
            end_sequence: self.end.map(|end| end.sequence.get()),
            sealed: !matches!(
                self.status,
                ExchangeStreamSenderStatus::Open | ExchangeStreamSenderStatus::CustodyComplete
            ),
        }
    }

    fn forget_retention(&mut self) -> VecDeque<RetainedPayload> {
        self.retained_bytes = 0;
        self.replay_due.clear();
        self.retry_pending.clear();
        std::mem::take(&mut self.payloads)
    }

    fn active_contains(&self, sequence: u64) -> bool {
        self.active
            .range(..=sequence)
            .next_back()
            .is_some_and(|(_, call)| sequence <= call.last_sequence)
    }

    fn candidate(&self) -> Option<(usize, bool)> {
        if self.status != ExchangeStreamSenderStatus::Open {
            return None;
        }
        if let Some(replay) = self
            .replay_due
            .iter()
            .copied()
            .find(|sequence| !self.active_contains(*sequence))
        {
            return self.payload_index(replay).map(|index| (index, true));
        }
        let index = self.payload_index(self.offered_through.checked_add(1)?)?;
        let payload = &self.payloads[index];
        (payload.range.end_offset().expect("published wire extent") <= self.credit_end_offset)
            .then_some((index, false))
    }

    fn backlog_at(&self, index: usize) -> Option<ExchangeBacklog> {
        let head = self.payloads.get(index)?.range;
        Some(ExchangeBacklog {
            next_sequence: head.sequence,
            start_offset: head.start_offset,
            pending_wire_bytes: self.write_offset - head.start_offset,
            head_wire_bytes: head.wire_bytes,
            following_wire_lengths: Vec::new(),
        })
    }

    fn first_uncredited(&self) -> usize {
        self.payloads
            .partition_point(|payload| payload.range.start_offset < self.credit_end_offset)
    }

    fn demand_signature(&self, index: usize) -> DemandSignature {
        let head = self.payloads[index].range;
        (head.sequence, self.write_offset - head.start_offset)
    }

    fn announce(&mut self, backlog: &ExchangeBacklog, signature: DemandSignature) {
        // All lengths were derived from previously checked publication ranges.
        let mut end = backlog.start_offset + backlog.head_wire_bytes;
        for bytes in &backlog.following_wire_lengths {
            end += bytes;
        }
        self.advertised_through = self.advertised_through.max(end);
        self.demand_registered = Some(signature);
    }
}

pub struct ExchangeStreamSender {
    config: ExchangeStreamSenderConfig,
    transmitter: Arc<dyn ExchangeFrameTransmitter>,
    scheduler: Arc<ExchangeUnitSendScheduler>,
    observable: Arc<Observable>,
    cancellation: CancellationToken,
    stop_cancellation: CancellationToken,
    state: Mutex<SenderState>,
    observation: Option<novarocks_memory::lane::LaneShards>,
    task_memory: Option<ExchangeCallMemory>,
}

impl ExchangeStreamSender {
    pub fn try_new(
        config: ExchangeStreamSenderConfig,
        transmitter: Arc<dyn ExchangeFrameTransmitter>,
        scheduler: Arc<ExchangeUnitSendScheduler>,
        observable: Arc<Observable>,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Result<Arc<Self>, ExchangeUnitSenderError> {
        Self::try_new_with_memory(
            config,
            transmitter,
            scheduler,
            observable,
            observation,
            None,
        )
    }

    pub(super) fn try_new_with_memory(
        config: ExchangeStreamSenderConfig,
        transmitter: Arc<dyn ExchangeFrameTransmitter>,
        scheduler: Arc<ExchangeUnitSendScheduler>,
        observable: Arc<Observable>,
        observation: Option<novarocks_memory::lane::LaneShards>,
        task_memory: Option<ExchangeCallMemory>,
    ) -> Result<Arc<Self>, ExchangeUnitSenderError> {
        let build = || {
            Self::build(
                config,
                transmitter,
                scheduler,
                observable,
                observation,
                task_memory.clone(),
            )
        };
        if let Some(binding) = task_memory.as_ref() {
            let sender = binding.context.run(build).map_err(|cause| {
                ExchangeUnitSenderError::TaskMemory(ExecutionFailure::from_domain(
                    novarocks_memory_failure::CoverageFailure(cause),
                ))
            })??;
            sender.check_memory_publication()?;
            return Ok(sender);
        }
        build()
    }

    fn build(
        config: ExchangeStreamSenderConfig,
        transmitter: Arc<dyn ExchangeFrameTransmitter>,
        scheduler: Arc<ExchangeUnitSendScheduler>,
        observable: Arc<Observable>,
        observation: Option<novarocks_memory::lane::LaneShards>,
        task_memory: Option<ExchangeCallMemory>,
    ) -> Result<Arc<Self>, ExchangeUnitSenderError> {
        if config.sender_count == 0
            || config.stream.source().sender_ordinal() >= config.sender_count
        {
            return Err(ExchangeUnitSenderError::InvalidStream);
        }
        if config.retry_delay.is_zero() {
            return Err(ExchangeUnitSenderError::InvalidLimits);
        }
        Ok(Arc::new(Self {
            config,
            transmitter,
            scheduler,
            observable,
            cancellation: CancellationToken::new(),
            stop_cancellation: CancellationToken::new(),
            observation,
            task_memory,
            state: Mutex::new(SenderState {
                target_bytes: None,
                payloads: VecDeque::new(),
                produced_through: 0,
                offered_through: 0,
                custody_through: 0,
                write_offset: 0,
                retained_bytes: 0,
                credit_end_offset: 0,
                advertised_through: 0,
                end: None,
                end_observed: false,
                end_replay_due: false,
                status: ExchangeStreamSenderStatus::Open,
                active: BTreeMap::new(),
                active_control_calls: 0,
                next_call_id: 0,
                replay_due: BTreeSet::new(),
                retry_pending: BTreeSet::new(),
                demand_registered: None,
                resynchronizing: false,
                demand_active: false,
                demand_retry_waiting: false,
                watching: false,
                refreshing: false,
                refresh_again: false,
                cleanup_started: false,
                peer_contact_started: false,
                stop_obligation: ExchangeSenderStopState::NotRequired,
                stop_active: false,
                stop_retry_waiting: false,
                #[cfg(novarocks_dev_controls)]
                test_send: TestSend::Unchecked,
            }),
        }))
    }

    pub fn observable(&self) -> &Arc<Observable> {
        &self.observable
    }

    fn check_memory_publication(&self) -> Result<(), ExchangeUnitSenderError> {
        if let Some(binding) = &self.task_memory {
            return binding.context.check_limit().map_err(|cause| {
                ExchangeUnitSenderError::TaskMemory(ExecutionFailure::task_memory_limit(
                    &binding.context,
                    cause,
                ))
            });
        }
        Ok(())
    }

    fn run_observed<T>(&self, step: impl FnOnce() -> T) -> T {
        match &self.observation {
            Some(owner) => owner.run(step),
            None => step(),
        }
    }

    pub fn snapshot(&self) -> ExchangeStreamSenderSnapshot {
        let state = self.state.lock().expect("exchange stream sender lock");
        ExchangeStreamSenderSnapshot {
            retention: state.retention(),
            status: state.status,
            credit_end_offset: state.credit_end_offset,
            active_calls: state.active.len(),
            active_control_calls: state.active_control_calls,
            watching: state.watching,
            stop_obligation: state.stop_obligation,
        }
    }

    pub fn failure(&self) -> Option<FailureFact> {
        match self.snapshot().status {
            ExchangeStreamSenderStatus::Failed(failure) => Some(failure),
            _ => None,
        }
    }

    pub(crate) fn try_diagnostic_snapshot(&self) -> Option<ExchangeStreamSenderDiagnosticSnapshot> {
        let state = self.state.try_lock().ok()?;
        Some(ExchangeStreamSenderDiagnosticSnapshot {
            sender: ExchangeStreamSenderSnapshot {
                retention: state.retention(),
                status: state.status,
                credit_end_offset: state.credit_end_offset,
                active_calls: state.active.len(),
                active_control_calls: state.active_control_calls,
                watching: state.watching,
                stop_obligation: state.stop_obligation,
            },
            peer_contact_started: state.peer_contact_started,
            stop_active: state.stop_active,
            stop_retry_waiting: state.stop_retry_waiting,
            demand_active: state.demand_active,
            demand_retry_waiting: state.demand_retry_waiting,
        })
    }

    /// Publish a fixture Unit through the real sender without a driver buffer.
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn publish(
        self: &Arc<Self>,
        payload: &Bytes,
        end_after_unit: bool,
    ) -> Result<PublishedStreamRange, ExchangeUnitSenderError> {
        self.publish_bytes(payload, None, end_after_unit)
    }

    /// Take a custody holder only when the original driver publishes.
    pub(super) fn publish_retained(
        self: &Arc<Self>,
        payload: &ExchangeRetainedPayload,
    ) -> Result<PublishedStreamRange, ExchangeUnitSenderError> {
        self.publish_bytes(payload.bytes(), payload.send_buffer_obligation(), false)
    }

    fn publish_bytes(
        self: &Arc<Self>,
        payload: &Bytes,
        send_buffer: Option<Arc<SendBufferObligation>>,
        end_after_unit: bool,
    ) -> Result<PublishedStreamRange, ExchangeUnitSenderError> {
        if payload.is_empty() {
            return Err(ExchangeUnitSenderError::EmptyPayload);
        }
        let range = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.status != ExchangeStreamSenderStatus::Open {
                return Err(ExchangeUnitSenderError::Stopped);
            }
            if state.end.is_some() {
                return Err(ExchangeUnitSenderError::AfterEnd);
            }
            let overflow = ExchangeUnitSenderError::Kernel(StreamError::SequenceOverflow);
            let sequence = state
                .produced_through
                .checked_add(1)
                .ok_or_else(|| overflow.clone())?;
            let successor = sequence.checked_add(1).ok_or_else(|| overflow.clone())?;
            let wire_bytes = u64::try_from(payload.len()).map_err(|_| overflow.clone())?;
            let end_offset = state.write_offset.checked_add(wire_bytes).ok_or(overflow)?;
            let retained = state.retained_bytes.checked_add(payload.len()).ok_or(
                ExchangeUnitSenderError::Kernel(StreamError::MetadataArithmetic),
            )?;
            let range = ExchangeUnitRange {
                sequence: ExchangeUnitSequence::try_new(sequence).expect("positive publication"),
                start_offset: state.write_offset,
                wire_bytes,
            };
            state.payloads.try_reserve(1).map_err(|error| {
                ExchangeUnitSenderError::RetentionBacking(SharedDomainFailure::new(
                    novarocks_functions::allocation_failure::AllocationRefusal::new(
                        "reserve exchange sender payload record",
                        error,
                    ),
                ))
            })?;
            self.check_memory_publication()?;
            // All fallible publication checks are complete. Only an actual
            // queue entry acquires custody, never a tentative offer.
            #[cfg(novarocks_dev_controls)]
            if let Some(obligation) = &send_buffer {
                obligation.mark_accepted();
            }
            state.payloads.push_back(RetainedPayload {
                range,
                bytes: payload.clone(),
                _send_buffer: send_buffer,
            });
            state.write_offset = end_offset;
            state.retained_bytes = retained;
            let end_sequence = end_after_unit.then_some(successor);
            state.produced_through = end_sequence.unwrap_or(sequence);
            state.end = end_sequence.map(|end| ExchangeEnd {
                sequence: ExchangeUnitSequence::try_new(end).expect("positive End publication"),
                end_offset,
            });
            PublishedStreamRange {
                data_sequence: Some(sequence),
                end_sequence,
            }
        };
        self.notify();
        self.refresh();
        Ok(range)
    }

    pub fn finish(self: &Arc<Self>) -> Result<PublishedStreamRange, ExchangeUnitSenderError> {
        #[cfg(novarocks_dev_controls)]
        let sealed_backlog;
        let range =
            {
                let mut state = self.state.lock().expect("exchange stream sender lock");
                if state.status != ExchangeStreamSenderStatus::Open {
                    return Err(ExchangeUnitSenderError::Stopped);
                }
                if state.end.is_some() {
                    return Err(ExchangeUnitSenderError::AfterEnd);
                }
                let sequence = state.produced_through.checked_add(1).ok_or(
                    ExchangeUnitSenderError::Kernel(StreamError::SequenceOverflow),
                )?;
                self.check_memory_publication()?;
                state.produced_through = sequence;
                state.end = Some(ExchangeEnd {
                    sequence: ExchangeUnitSequence::try_new(sequence)
                        .expect("positive End publication"),
                    end_offset: state.write_offset,
                });
                #[cfg(novarocks_dev_controls)]
                {
                    sealed_backlog = state.held_sealed_backlog();
                }
                PublishedStreamRange {
                    data_sequence: None,
                    end_sequence: Some(sequence),
                }
            };
        #[cfg(novarocks_dev_controls)]
        self.report_test_sealed_backlog(sealed_backlog);
        self.notify();
        self.refresh();
        Ok(range)
    }

    pub fn stop(self: &Arc<Self>) {
        self.run_observed(|| self.terminate(ExchangeStreamSenderStatus::Stopped));
    }

    fn notify(&self) {
        self.observable.defer_notify().arm();
    }

    fn terminate(self: &Arc<Self>, status: ExchangeStreamSenderStatus) {
        let retired = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if !matches!(state.status, ExchangeStreamSenderStatus::Failed(_))
                && (matches!(status, ExchangeStreamSenderStatus::Failed(_))
                    || !state.cleanup_started)
            {
                state.status = status;
            }
            if state.cleanup_started {
                None
            } else {
                state.cleanup_started = true;
                if state.stop_obligation == ExchangeSenderStopState::NotRequired
                    && state.peer_contact_started
                {
                    state.stop_obligation = ExchangeSenderStopState::Pending;
                }
                state.watching = false;
                Some(state.forget_retention())
            }
        };
        let Some(retired) = retired else {
            self.notify();
            return;
        };
        drop(retired);
        self.cancellation.cancel();
        self.transmitter.forget_unit_facts(self.config.stream);
        self.drive_stop();
        self.notify();
    }

    /// The Task/context owner calls this only after authoritative retirement of
    /// this exact route. Cancellation or a local RPC timeout is not that fact.
    /// P06 must retain and observe a Pending stop obligation while its owner is
    /// live; local owner destruction is neither confirmation nor route retirement.
    /// Remote cleanup after owner exit remains with query/context lifecycle authority.
    pub fn retire_after_route_retirement(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            state.stop_obligation = ExchangeSenderStopState::RouteRetired;
        }
        self.stop_cancellation.cancel();
        self.notify();
    }

    fn observe_failure_stop(self: &Arc<Self>) {
        let retired = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            state.stop_obligation = ExchangeSenderStopState::RouteRetired;
            if matches!(
                state.status,
                ExchangeStreamSenderStatus::Open | ExchangeStreamSenderStatus::CustodyComplete
            ) {
                state.status = ExchangeStreamSenderStatus::AwaitingTaskStop;
                Some(state.forget_retention())
            } else {
                None
            }
        };
        drop(retired);
        self.stop_cancellation.cancel();
        self.notify();
        self.refresh();
    }

    fn drive_stop(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.stop_obligation != ExchangeSenderStopState::Pending
                || state.stop_active
                || state.stop_retry_waiting
            {
                return;
            }
            state.stop_active = true;
            state.active_control_calls = state
                .active_control_calls
                .checked_add(1)
                .expect("exchange control activity count exhausted");
        }
        let sender = Arc::clone(self);
        self.transmitter.register_unit_demands(
            self.config.destination.clone(),
            vec![ExchangeDemandEntry {
                stream: self.config.stream,
                operation: ExchangeDemandOperation::StopSender,
            }],
            self.stop_cancellation.clone(),
            self.control_activity(),
            Box::new(move |outcome| sender.stop_outcome(outcome)),
        );
    }

    // Sending reserves this lifetime fact under the same state lock as the
    // callback flag. It grants no DATA position, byte permit or remote fact.
    fn control_activity(self: &Arc<Self>) -> ExchangeCallActivity {
        let sender = Arc::clone(self);
        ExchangeCallActivity::new(self.observation.as_ref(), move || {
            {
                let mut state = sender.state.lock().expect("exchange stream sender lock");
                state.active_control_calls = state
                    .active_control_calls
                    .checked_sub(1)
                    .expect("one original exchange control capture exit");
            }
            sender.notify();
        })
        .with_task_memory(self.task_memory.as_ref())
    }

    // Retry timers count as control activity, but must not retain the sender.
    // Their reservation is made under the same lock as the retry-waiting flag.
    fn retry_activity(self: &Arc<Self>) -> ExchangeCallActivity {
        let sender = Arc::downgrade(self);
        ExchangeCallActivity::new(self.observation.as_ref(), move || {
            if let Some(sender) = sender.upgrade() {
                {
                    let mut state = sender.state.lock().expect("exchange stream sender lock");
                    state.active_control_calls = state
                        .active_control_calls
                        .checked_sub(1)
                        .expect("one original exchange retry capture exit");
                }
                sender.notify();
            }
        })
        .with_task_memory(self.task_memory.as_ref())
    }

    fn stop_outcome(self: &Arc<Self>, outcome: ExchangeDemandCallOutcome) {
        let mut retired = Vec::new();
        let result = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            state.stop_active = false;
            if state.stop_obligation != ExchangeSenderStopState::Pending {
                return;
            }
            match outcome {
                ExchangeDemandCallOutcome::RouteRetired(stream) => {
                    if stream != self.config.stream {
                        Err(contract_failure())
                    } else {
                        drop(state);
                        self.retire_after_route_retirement();
                        return;
                    }
                }
                ExchangeDemandCallOutcome::Observed(_, results) => {
                    let result = if results.len() == 1 && results[0].0 == self.config.stream {
                        results[0].1
                    } else {
                        Err(contract_failure())
                    };
                    match result {
                        Ok(facts) if facts.sender_stopped || facts.receiver_closed.is_some() => {
                            self.merge_locked(&mut state, facts, &mut retired)
                        }
                        Ok(_) => Err(contract_failure()),
                        Err(failure) if failure == EXCHANGE_ROUTE_FAILURE_STOP => {
                            drop(state);
                            self.observe_failure_stop();
                            return;
                        }
                        Err(failure) => Err(failure),
                    }
                }
                ExchangeDemandCallOutcome::Refused(failure) => Err(failure),
                ExchangeDemandCallOutcome::NotProcessed(_)
                | ExchangeDemandCallOutcome::Unknown(_) => {
                    state.stop_retry_waiting = true;
                    state.active_control_calls = state
                        .active_control_calls
                        .checked_add(1)
                        .expect("exchange control activity count exhausted");
                    drop(state);
                    let weak = Arc::downgrade(self);
                    if let Err(failure) = self.transmitter.schedule_unit_retry(
                        self.config.retry_delay,
                        self.retry_activity(),
                        Box::new(move || {
                            if let Some(sender) = weak.upgrade() {
                                sender
                                    .state
                                    .lock()
                                    .expect("exchange stream sender lock")
                                    .stop_retry_waiting = false;
                                sender.drive_stop();
                            }
                        }),
                    ) {
                        self.refuse_stop(failure);
                    }
                    self.notify();
                    return;
                }
            }
        };
        match result {
            Ok(Some(notice)) => self.transmitter.normal_close_accepted(notice),
            Ok(None) => {}
            Err(failure) => self.refuse_stop(failure),
        }
        self.notify();
    }

    fn refuse_stop(&self, failure: FailureFact) {
        let mut state = self.state.lock().expect("exchange stream sender lock");
        if state.stop_obligation == ExchangeSenderStopState::Pending {
            state.stop_obligation = ExchangeSenderStopState::Refused(failure);
            if !matches!(state.status, ExchangeStreamSenderStatus::Failed(_)) {
                state.status = ExchangeStreamSenderStatus::Failed(failure);
            }
        }
    }

    fn fail(self: &Arc<Self>, failure: FailureFact) {
        self.terminate(ExchangeStreamSenderStatus::Failed(failure));
    }

    // The offered prefix survives cleanup. A late observation can settle the
    // original stop, without restoring the retired payload or publication.
    fn validate_facts_locked(
        &self,
        state: &SenderState,
        facts: ExchangeStreamFacts,
    ) -> Result<u64, FailureFact> {
        let mut custody_through = facts.custody_through;
        if let Some(closed) = facts.receiver_closed {
            match closed {
                ExchangeUnitCloseDisposition::Withdrawn => {
                    if self.config.delivery == ExchangeDeliveryRequirement::MustDrain {
                        return Err(contract_failure());
                    }
                }
                ExchangeUnitCloseDisposition::Consumed { final_sequence } => {
                    if state.end.map(|end| end.sequence) != Some(final_sequence) {
                        return Err(contract_failure());
                    }
                    custody_through = custody_through.max(final_sequence.get());
                }
            }
        }
        if custody_through > state.offered_through
            || facts.credit_end_offset > state.advertised_through
            || facts.observed_end_sequence.is_some_and(|sequence| {
                sequence.get() > state.offered_through
                    || state.end.map(|end| end.sequence) != Some(sequence)
            })
        {
            return Err(contract_failure());
        }
        if facts.credit_end_offset > state.credit_end_offset
            && !state.retention().sealed
            && state
                .payloads
                .binary_search_by_key(&facts.credit_end_offset, |payload| {
                    payload.range.end_offset().expect("checked Unit extent")
                })
                .is_err()
        {
            return Err(contract_failure());
        }
        if state.end.is_some_and(|end| {
            end.sequence.get() <= custody_through
                && !state.end_observed
                && facts.observed_end_sequence.is_none()
                && facts.receiver_closed.is_none()
        }) {
            return Err(contract_failure());
        }
        Ok(custody_through)
    }

    fn merge_locked(
        &self,
        state: &mut SenderState,
        facts: ExchangeStreamFacts,
        retired: &mut Vec<RetainedPayload>,
    ) -> Result<Option<ExchangeNormalCloseAccepted>, FailureFact> {
        if state.status == ExchangeStreamSenderStatus::AwaitingTaskStop {
            return Ok(None);
        }
        let custody_through = self.validate_facts_locked(state, facts)?;
        let confirms_stop = facts.sender_stopped || facts.receiver_closed.is_some();
        if matches!(
            state.status,
            ExchangeStreamSenderStatus::Open | ExchangeStreamSenderStatus::CustodyComplete
        ) {
            state.custody_through = state.custody_through.max(custody_through);
            let custody = state.custody_through;
            while state
                .payloads
                .front()
                .is_some_and(|payload| payload.range.sequence.get() <= custody)
            {
                let payload = state.payloads.pop_front().expect("retained prefix");
                state.retained_bytes -= payload.bytes.len();
                retired.push(payload);
            }
            state.replay_due.retain(|sequence| *sequence > custody);
            state.credit_end_offset = state.credit_end_offset.max(facts.credit_end_offset);
            state.end_observed |= facts.observed_end_sequence.is_some();
            if facts.sender_stopped {
                state.status = ExchangeStreamSenderStatus::Stopped;
            } else if facts.receiver_closed == Some(ExchangeUnitCloseDisposition::Withdrawn) {
                state.status = ExchangeStreamSenderStatus::Withdrawn;
            } else if state.end.is_some_and(|end| end.sequence.get() <= custody)
                && state.status == ExchangeStreamSenderStatus::Open
            {
                state.status = ExchangeStreamSenderStatus::CustodyComplete;
            }
        }
        if confirms_stop
            && matches!(
                state.stop_obligation,
                ExchangeSenderStopState::NotRequired | ExchangeSenderStopState::Pending
            )
        {
            state.stop_obligation = ExchangeSenderStopState::Confirmed;
        }
        Ok(facts.receiver_closed.map(|_| ExchangeNormalCloseAccepted {
            stream: self.config.stream,
            sender_count: self.config.sender_count,
            facts: ExchangeStreamFacts {
                custody_through: state.custody_through.max(custody_through),
                credit_end_offset: state.credit_end_offset.max(facts.credit_end_offset),
                observed_end_sequence: facts.observed_end_sequence.or_else(|| {
                    state
                        .end
                        .filter(|_| state.end_observed)
                        .map(|end| end.sequence)
                }),
                ..facts
            },
        }))
    }

    fn observe(self: &Arc<Self>, notice: ExchangeGrantNotice) {
        let mut retired = Vec::new();
        let result = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.status == ExchangeStreamSenderStatus::AwaitingTaskStop {
                return;
            }
            match notice {
                ExchangeGrantNotice::Facts(facts) => {
                    self.merge_locked(&mut state, facts, &mut retired)
                }
                ExchangeGrantNotice::Refused(failure) => Err(failure),
                ExchangeGrantNotice::Resynchronize => {
                    state.demand_registered = None;
                    state.resynchronizing = true;
                    let first = state.custody_through.saturating_add(1);
                    let last = state.offered_through.min(state.data_through());
                    state.replay_due.extend(first..=last);
                    state.end_replay_due = state.end.is_some_and(|end| {
                        end.sequence.get() <= state.offered_through && !state.end_observed
                    });
                    Ok(None)
                }
            }
        };
        drop(retired);
        if let Err(failure) = result {
            self.fail(failure);
        } else {
            if let Ok(Some(notice)) = result {
                self.transmitter.normal_close_accepted(notice);
            }
            let status = self.snapshot().status;
            if matches!(
                status,
                ExchangeStreamSenderStatus::Withdrawn | ExchangeStreamSenderStatus::Stopped
            ) {
                self.terminate(status);
            } else {
                self.notify();
                self.refresh();
            }
        }
    }

    fn delivery_fits(
        &self,
        target_bytes: usize,
        units: &[ExchangeUnitRange],
        terminal_end: Option<ExchangeEnd>,
        backlog: Option<&ExchangeBacklog>,
    ) -> bool {
        self.transmitter
            .exchange_delivery_fits(ExchangeDeliverySizing {
                target_bytes,
                stream: self.config.stream,
                sender_count: self.config.sender_count,
                units,
                terminal_end,
                backlog,
            })
    }

    fn fitted_backlog(
        state: &SenderState,
        index: usize,
        mut fits: impl FnMut(&ExchangeBacklog) -> bool,
    ) -> Option<ExchangeBacklog> {
        let mut backlog = state.backlog_at(index)?;
        if !fits(&backlog) {
            return None;
        }
        let following = state.payloads.len() - index - 1;
        let mut set_count = |count: usize| {
            let previous = backlog.following_wire_lengths.len();
            backlog.following_wire_lengths.truncate(count);
            backlog.following_wire_lengths.extend(
                (previous..count).map(|offset| state.payloads[index + 1 + offset].range.wire_bytes),
            );
            fits(&backlog)
        };
        let count = longest_fitting_prefix(following, &mut set_count);
        set_count(count);
        Some(backlog)
    }

    fn control_operation(
        &self,
        state: &mut SenderState,
        allowed: bool,
    ) -> Result<Option<ExchangeDemandOperation>, FailureFact> {
        if !allowed
            || state.status != ExchangeStreamSenderStatus::Open
            || state.demand_active
            || state.demand_retry_waiting
        {
            return Ok(None);
        }
        let operation = if let Some(end) = state.end
            && !state.end_observed
            && state.offered_through >= state.data_through()
            && (state.offered_through < end.sequence.get() || state.end_replay_due)
        {
            state.offered_through = end.sequence.get();
            state.end_replay_due = false;
            ExchangeDemandOperation::TerminalEnd(end)
        } else {
            let index = if state.resynchronizing {
                0
            } else {
                state.first_uncredited()
            };
            if index == state.payloads.len() {
                return Ok(None);
            }
            let signature = state.demand_signature(index);
            if state.demand_registered == Some(signature) {
                return Ok(None);
            }
            // Yield only if the very next packet can actually advertise the
            // first uncredited Unit, including any intervening credited ones.
            if !state.resynchronizing
                && let Some((start, replay)) = state.candidate()
            {
                let next = self.select_delivery(state, start, replay);
                if next.backlog.is_some() {
                    return Ok(None);
                }
            }
            let backlog = Self::fitted_backlog(state, index, |backlog| {
                self.transmitter
                    .exchange_backlog_fits(self.config.stream, backlog)
            })
            .ok_or_else(contract_failure)?;
            state.announce(&backlog, signature);
            ExchangeDemandOperation::Register(backlog)
        };
        state.resynchronizing = false;
        state.demand_active = true;
        state.active_control_calls = state
            .active_control_calls
            .checked_add(1)
            .expect("exchange control activity count exhausted");
        state.peer_contact_started = true;
        Ok(Some(operation))
    }

    fn refresh(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.refreshing {
                state.refresh_again = true;
                return;
            }
            state.refreshing = true;
        }
        loop {
            #[cfg(novarocks_dev_controls)]
            self.check_initial_demand_test_hold();
            let (operation, watch, forget) = {
                let mut state = self.state.lock().expect("exchange stream sender lock");
                let terminal = state.status != ExchangeStreamSenderStatus::Open;
                #[cfg(novarocks_dev_controls)]
                let permit_control = !matches!(state.test_send, TestSend::Held(_));
                #[cfg(not(novarocks_dev_controls))]
                let permit_control = true;
                let operation = self.control_operation(&mut state, permit_control);
                let watch =
                    !terminal && !state.watching && state.produced_through > state.custody_through;
                let forget = terminal && state.watching;
                if watch {
                    state.watching = true;
                    state.peer_contact_started = true;
                }
                if forget {
                    state.watching = false;
                }
                (operation, watch, forget)
            };
            if forget {
                self.transmitter.forget_unit_facts(self.config.stream);
            }
            match operation {
                Ok(Some(operation)) => {
                    let end = match operation {
                        ExchangeDemandOperation::TerminalEnd(end) => Some(end),
                        _ => None,
                    };
                    self.scheduler.update_state(|state| {
                        let counter = if end.is_some() {
                            &mut state.counters.standalone_ends
                        } else {
                            &mut state.counters.standalone_backlogs
                        };
                        *counter = counter.saturating_add(1);
                    });
                    let sender = Arc::clone(self);
                    self.transmitter.register_unit_demands(
                        self.config.destination.clone(),
                        vec![ExchangeDemandEntry {
                            stream: self.config.stream,
                            operation,
                        }],
                        self.cancellation.clone(),
                        self.control_activity(),
                        Box::new(move |outcome| sender.demand_outcome(end, outcome)),
                    );
                }
                Ok(None) => {}
                Err(failure) => self.fail(failure),
            }
            if watch && self.snapshot().status == ExchangeStreamSenderStatus::Open {
                let weak = Arc::downgrade(self);
                if let Err(failure) = self.transmitter.watch_unit_facts(
                    self.config.destination.clone(),
                    self.config.stream,
                    Arc::new(move |notice| {
                        if let Some(sender) = weak.upgrade() {
                            sender.run_observed(|| sender.observe(notice));
                        }
                    }),
                ) {
                    self.fail(failure);
                }
                if self.snapshot().status != ExchangeStreamSenderStatus::Open {
                    self.transmitter.forget_unit_facts(self.config.stream);
                }
            }
            if self.can_send() {
                #[cfg(novarocks_dev_controls)]
                let permitted = self.test_send_permitted();
                #[cfg(not(novarocks_dev_controls))]
                let permitted = true;
                if permitted {
                    self.scheduler.request(self);
                }
            }
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.refresh_again {
                state.refresh_again = false;
            } else {
                state.refreshing = false;
                break;
            }
        }
    }

    #[cfg(novarocks_dev_controls)]
    fn check_initial_demand_test_hold(self: &Arc<Self>) {
        if self.config.delivery != ExchangeDeliveryRequirement::DemandDriven {
            return;
        }
        {
            let state = self.state.lock().expect("exchange stream sender lock");
            if state.test_send != TestSend::Unchecked
                || state.status != ExchangeStreamSenderStatus::Open
                || state.payloads.is_empty()
            {
                return;
            }
        }
        self.start_test_send_hold(ExchangeSendTestPhase::BeforeDemand);
    }

    #[cfg(novarocks_dev_controls)]
    fn test_send_permitted(self: &Arc<Self>) -> bool {
        {
            let state = self.state.lock().expect("exchange stream sender lock");
            match state.test_send {
                TestSend::Held(_) => return false,
                TestSend::AwaitingTarget => return state.target_bytes.is_some(),
                TestSend::Open => return true,
                TestSend::Unchecked => {}
            }
            if self.config.delivery != ExchangeDeliveryRequirement::MustDrain
                || state.payloads.is_empty()
            {
                return true;
            }
        }
        self.start_test_send_hold(ExchangeSendTestPhase::AfterCredit)
    }

    #[cfg(novarocks_dev_controls)]
    fn report_test_sealed_backlog(&self, sealed_backlog: Option<(usize, usize)>) {
        if let Some((units, wire_bytes)) = sealed_backlog {
            self.transmitter
                .test_send_backlog_sealed(self.config.stream, units, wire_bytes);
        }
    }

    #[cfg(novarocks_dev_controls)]
    fn start_test_send_hold(self: &Arc<Self>, phase: ExchangeSendTestPhase) -> bool {
        let hold = match self.transmitter.test_send_hold(self.config.stream, phase) {
            Ok(Some(hold)) => hold,
            Ok(None) => {
                self.state
                    .lock()
                    .expect("exchange stream sender lock")
                    .test_send = TestSend::Open;
                return true;
            }
            Err(failure) => {
                self.fail(failure);
                return false;
            }
        };
        let sealed_backlog = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if state.status != ExchangeStreamSenderStatus::Open {
                return false;
            }
            state.test_send = TestSend::Held(phase);
            state.active_control_calls = state
                .active_control_calls
                .checked_add(1)
                .expect("exchange control activity count exhausted");
            state.held_sealed_backlog()
        };
        self.report_test_sealed_backlog(sealed_backlog);
        let sender = Arc::downgrade(self);
        hold.run(
            self.cancellation.clone(),
            self.retry_activity(),
            Box::new(move |result| {
                if let Some(sender) = sender.upgrade() {
                    if let Err(failure) = result {
                        sender.fail(failure);
                        return;
                    }
                    // The sealed-backlog fault must capture a multi-Unit Deliver.
                    // Let Register run, but keep this probe's data parked if the
                    // subscription publishes credit before the target arrives.
                    let mut state = sender.state.lock().expect("exchange stream sender lock");
                    state.test_send = if state.held_sealed_backlog().is_some() {
                        TestSend::AwaitingTarget
                    } else {
                        TestSend::Open
                    };
                    drop(state);
                    sender.refresh();
                }
            }),
        );
        false
    }

    fn demand_outcome(
        self: &Arc<Self>,
        sent_end: Option<ExchangeEnd>,
        outcome: ExchangeDemandCallOutcome,
    ) {
        {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            if let ExchangeDemandCallOutcome::Observed(target, _) = &outcome {
                state.target_bytes = Some(*target);
            }
            state.demand_active = false;
        }
        match outcome {
            ExchangeDemandCallOutcome::RouteRetired(_) => self.fail(contract_failure()),
            ExchangeDemandCallOutcome::Observed(_, results) => {
                if results.len() != 1 || results[0].0 != self.config.stream {
                    self.fail(contract_failure());
                    return;
                }
                match results[0].1 {
                    Ok(facts) => {
                        if sent_end.is_some_and(|end| {
                            facts.observed_end_sequence != Some(end.sequence)
                                && !facts.sender_stopped
                                && facts.receiver_closed.is_none()
                        }) {
                            self.fail(contract_failure());
                        } else {
                            self.observe(ExchangeGrantNotice::Facts(facts));
                        }
                    }
                    Err(failure) if failure == EXCHANGE_ROUTE_FAILURE_STOP => {
                        self.observe_failure_stop();
                    }
                    Err(failure) => self.fail(failure),
                }
            }
            ExchangeDemandCallOutcome::Refused(failure) => self.fail(failure),
            ExchangeDemandCallOutcome::NotProcessed(_) | ExchangeDemandCallOutcome::Unknown(_) => {
                {
                    let mut state = self.state.lock().expect("exchange stream sender lock");
                    if state.status != ExchangeStreamSenderStatus::Open {
                        return;
                    }
                    state.demand_registered = None;
                    state.resynchronizing = true;
                    state.demand_retry_waiting = true;
                    state.active_control_calls = state
                        .active_control_calls
                        .checked_add(1)
                        .expect("exchange control activity count exhausted");
                }
                let weak = Arc::downgrade(self);
                if let Err(failure) = self.transmitter.schedule_unit_retry(
                    self.config.retry_delay,
                    self.retry_activity(),
                    Box::new(move || {
                        if let Some(sender) = weak.upgrade() {
                            {
                                let mut state =
                                    sender.state.lock().expect("exchange stream sender lock");
                                state.demand_retry_waiting = false;
                                if sent_end.is_some() {
                                    state.end_replay_due = true;
                                }
                            }
                            sender.refresh();
                        }
                    }),
                ) {
                    self.fail(failure);
                }
            }
        }
    }

    fn can_send(&self) -> bool {
        self.state
            .lock()
            .expect("exchange stream sender lock")
            .candidate()
            .is_some()
    }

    fn select_delivery(
        &self,
        state: &SenderState,
        start: usize,
        replay: bool,
    ) -> DeliverySelection {
        // A complete grant covers the first Unit and its required envelope.
        let single = DeliverySelection {
            count: 1,
            terminal_end: None,
            backlog: None,
        };
        let Some(target) = state.target_bytes else {
            return single;
        };
        let target = target.get();
        let mut ranges = Vec::new();
        for payload in state.payloads.iter().skip(start) {
            let range = payload.range;
            let sequence = range.sequence.get();
            if range.end_offset().expect("published Unit extent") > state.credit_end_offset
                || (replay
                    && sequence <= state.offered_through
                    && (!state.replay_due.contains(&sequence) || state.active_contains(sequence)))
            {
                break;
            }
            ranges.push(range);
        }
        let count = longest_fitting_prefix(ranges.len(), |count| {
            self.delivery_fits(target, &ranges[..count], None, None)
        });
        if count == 0 {
            return single;
        }
        let ranges = &ranges[..count];
        let terminal_end = state.end.filter(|end| {
            !state.end_observed
                && (end.sequence.get() > state.offered_through || state.end_replay_due)
                && ranges[count - 1].sequence.get() + 1 == end.sequence.get()
                && self.delivery_fits(target, ranges, Some(*end), None)
        });
        let backlog = (state.write_offset > state.credit_end_offset)
            .then(|| {
                Self::fitted_backlog(state, start + count, |backlog| {
                    self.delivery_fits(target, ranges, terminal_end, Some(backlog))
                })
            })
            .flatten()
            .filter(|backlog| {
                // An attachment describing only credited Units would displace
                // the independent registration of the first uncredited Unit.
                let last = start + count + backlog.following_wire_lengths.len();
                state.payloads[last].range.start_offset >= state.credit_end_offset
            });
        DeliverySelection {
            count,
            terminal_end,
            backlog,
        }
    }

    fn make_batch(
        &self,
        state: &SenderState,
        start: usize,
        replay: bool,
    ) -> ExchangeUnitReceiverFrame {
        let DeliverySelection {
            count,
            terminal_end,
            backlog,
        } = self.select_delivery(state, start, replay);
        let units = state
            .payloads
            .iter()
            .skip(start)
            .take(count)
            .map(|payload| ExchangeUnitPayload {
                range: payload.range,
                payload: payload.bytes.clone(),
            })
            .collect();
        ExchangeUnitReceiverFrame {
            stream: self.config.stream,
            sender_count: self.config.sender_count,
            units,
            terminal_end,
            backlog,
        }
    }

    fn prepare_send(&self) -> Result<Option<PreparedExchangeSend>, FailureFact> {
        let mut state = self.state.lock().expect("exchange stream sender lock");
        let Some((start, replay)) = state.candidate() else {
            return Ok(None);
        };
        let receiver = self.make_batch(&state, start, replay);
        self.check_memory_publication()
            .map_err(|error| error.failure_fact())?;
        let range = receiver.request_range().expect("nonempty batch");
        let first = range.first.get();
        let last = range.last.get();
        state.next_call_id = state
            .next_call_id
            .checked_add(1)
            .expect("exchange call identity exhausted");
        let identity = state.next_call_id;
        let already_offered = state.offered_through;
        state.active.insert(
            first,
            ActiveCall {
                last_sequence: last,
                identity,
            },
        );
        state.peer_contact_started = true;
        for unit in &receiver.units {
            state.replay_due.remove(&unit.range.sequence.get());
        }
        state.offered_through = state.offered_through.max(last);
        if let Some(end) = receiver.terminal_end {
            state.offered_through = state.offered_through.max(end.sequence.get());
            state.end_replay_due = false;
        }
        let announced = receiver.backlog.as_ref().map(|backlog| {
            // The wire backlog starts immediately after this packet, possibly
            // before the first Unit still needing credit. Deduplicate the latter.
            let signature = state.demand_signature(state.first_uncredited());
            state.announce(backlog, signature);
            signature
        });
        Ok(Some(PreparedExchangeSend {
            announced,
            identity,
            range,
            already_offered,
            frame: ExchangeUnitFrame {
                destination: self.config.destination.clone(),
                receiver,
            },
        }))
    }

    fn send(self: &Arc<Self>, permit: SendPermit) {
        // The shared scheduler can drive another query on the current stack.
        if let Some(binding) = &self.task_memory {
            if let Err(cause) = binding.context.run(|| self.send_observed(permit)) {
                let failure =
                    ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause));
                let fact = failure.failure_fact();
                binding.control.set_error(failure);
                self.fail(fact);
            }
        } else {
            self.run_observed(|| self.send_observed(permit));
        }
    }

    fn send_observed(self: &Arc<Self>, mut permit: SendPermit) {
        let PreparedExchangeSend {
            announced,
            identity,
            range,
            already_offered,
            frame,
        } = match self.prepare_send() {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return,
            Err(failure) => {
                if let Some(binding) = &self.task_memory
                    && let Err(ExchangeUnitSenderError::TaskMemory(error)) =
                        self.check_memory_publication()
                    && error.failure_fact() == failure
                {
                    binding.control.set_error(error);
                }
                self.fail(failure);
                return;
            }
        };
        let had_end = frame.receiver.terminal_end.is_some();
        permit.record_send_start(&frame.receiver, already_offered);
        let sender = Arc::clone(self);
        let activity = ExchangeCallActivity::new(self.observation.as_ref(), move || {
            {
                let mut state = sender.state.lock().expect("exchange stream sender lock");
                let first = range.first.get();
                if state
                    .active
                    .get(&first)
                    .is_some_and(|call| call.identity == identity)
                {
                    state.active.remove(&first);
                }
            }
            sender.notify();
            sender.refresh();
            drop(permit);
        })
        .with_task_memory(self.task_memory.as_ref());
        let sender = Arc::clone(self);
        self.transmitter.deliver_unit(
            frame,
            self.cancellation.clone(),
            activity,
            Box::new(move |outcome| sender.call_outcome(range, had_end, announced, outcome)),
        );
        self.notify();
        self.refresh();
    }

    fn call_outcome(
        self: &Arc<Self>,
        range: ExchangeBatchRange,
        had_end: bool,
        announced: Option<DemandSignature>,
        outcome: ExchangeCallOutcome,
    ) {
        match outcome {
            ExchangeCallOutcome::Observed(receipt) => {
                if receipt.request_range != range {
                    self.fail(contract_failure());
                    return;
                }
                // Admission can succeed above a gap. Retained payloads stay
                // with the sender until the receiver advances its prefix.
                self.observe(ExchangeGrantNotice::Facts(receipt.facts));
            }
            ExchangeCallOutcome::Refused(failure) if failure == EXCHANGE_ROUTE_FAILURE_STOP => {
                self.observe_failure_stop();
            }
            ExchangeCallOutcome::Refused(failure) => self.fail(failure),
            ExchangeCallOutcome::NotProcessed(_) | ExchangeCallOutcome::Unknown(_) => {
                if let Some(announcement) = announced {
                    let mut state = self.state.lock().expect("exchange stream sender lock");
                    if state.demand_registered == Some(announcement) {
                        state.demand_registered = None;
                    }
                }
                self.retry_uncustodied(range, had_end);
                self.refresh();
            }
        }
    }

    fn retry_uncustodied(self: &Arc<Self>, range: ExchangeBatchRange, had_end: bool) {
        let scheduled = {
            let mut state = self.state.lock().expect("exchange stream sender lock");
            let scheduled = state.status == ExchangeStreamSenderStatus::Open
                && (range.last.get() > state.custody_through || (had_end && !state.end_observed))
                && state.retry_pending.insert(range.first.get());
            if scheduled {
                state.active_control_calls = state
                    .active_control_calls
                    .checked_add(1)
                    .expect("exchange control activity count exhausted");
            }
            scheduled
        };
        if !scheduled {
            return;
        }
        let weak = Arc::downgrade(self);
        if let Err(failure) = self.transmitter.schedule_unit_retry(
            self.config.retry_delay,
            self.retry_activity(),
            Box::new(move || {
                if let Some(sender) = weak.upgrade() {
                    {
                        let mut state = sender.state.lock().expect("exchange stream sender lock");
                        state.retry_pending.remove(&range.first.get());
                        if state.status == ExchangeStreamSenderStatus::Open {
                            let first = range
                                .first
                                .get()
                                .max(state.custody_through.saturating_add(1));
                            state.replay_due.extend(first..=range.last.get());
                            state.end_replay_due |= had_end && !state.end_observed;
                        }
                    }
                    sender.refresh();
                }
            }),
        ) {
            self.fail(failure);
        }
    }
}

/// Size is monotonic in the number of complete items. Find the longest prefix
/// without invoking the transport's size author once per item.
fn longest_fitting_prefix(length: usize, mut fits: impl FnMut(usize) -> bool) -> usize {
    let mut fitting = 0;
    let mut probe = 1;
    while fitting < length && fits(probe) {
        fitting = probe;
        probe = probe.saturating_mul(2).min(length);
    }
    if fitting == length {
        return fitting;
    }
    let mut limit = probe - 1;
    while fitting < limit {
        let middle = fitting + (limit - fitting).div_ceil(2);
        if fits(middle) {
            fitting = middle;
        } else {
            limit = middle - 1;
        }
    }
    fitting
}

#[cfg(test)]
mod tests;

impl Drop for ExchangeStreamSender {
    fn drop(&mut self) {
        // Actual RPC callbacks retain the sender through their bounded work.
        // At the final owner exit only local capabilities are revoked: no new
        // stop request, receiver-close fact or reclamation proof is authored.
        self.cancellation.cancel();
        self.stop_cancellation.cancel();
        self.transmitter.forget_unit_facts(self.config.stream);
    }
}
