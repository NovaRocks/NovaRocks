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

//! Structural slots for receiver-authorized exchange units.
//!
//! The directory lock only resolves instance handles. Transitions then lock
//! one instance, followed by the process pool; no transition holds two instance
//! locks. Floating returns are drained after the donor unlocks. Listener calls
//! run after every state lock has been released and carry full cumulative facts,
//! including the last close observation when an instance leaves the directory.
//!
//! This module owns no decoded queue. The synchronous `*_with` callbacks let
//! its composing queue owner commit, transfer or clear queue contents in the
//! same instance critical section. Every queue path takes instance then queue;
//! queue callbacks return before the process pool is locked. No queue path may
//! take the queue lock and then enter this ledger. Callbacks must not reenter it,
//! perform I/O or wait for external capacity. Decode work runs outside that
//! section and keeps its non-cloneable lease until actual exit.

// Design: ADR-0209 (docs/adr/ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md)

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_execution_contract::ordered_retained_stream::exchange::{
    ExchangeAdmissionStart, ExchangeAdmissionVerdict, ExchangeCustodyCommit,
    ExchangeCustodyObligation, ExchangeReceiptError, ExchangeReceiptStorage,
    ExchangeReceiptStorageRequest, ExchangeStreamFacts, ExchangeStreamReceiverState,
    ExchangeUnitCloseDisposition, ExchangeUnitDemand, ExchangeUnitItem, ExchangeUnitSequence,
};
use novarocks_execution_contract::{ExchangeStreamIdentity, FragmentNodeId, TaskIdentity};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
use novarocks_memory::{Account, CapacityError, CoverageReceipt, WorkPublicationError};
use novarocks_memory_failure::WorkPublicationFailure;
use novarocks_types::{BackendProcessId, QueryExecutionId, UniqueId};

use super::exchange::online_unit::{
    ExchangeConstructionFunding, ExchangeFundingUnavailable, ExchangeRecipe, ExchangeStreamFunding,
    ExchangeWireFunding,
};
use super::execution_runtime::ExchangeFlowLimits;
use super::kernel_memory::{
    self, KernelBackingSettlement, KernelMemoryAdmission, KernelMemoryJournal,
};
use super::observable::Observable;
use super::query_memory::QueryMemoryBinding;
use super::runtime_state::RuntimeErrorState;
use super::task::io::exchange_receiver::ExchangeReceiverKey;
use super::task::io::exchange_unit::{
    ExchangeStreamObservation, ExchangeUnitReceipt, ExchangeUnitStateListener,
};
use super::work_backing_retirement::{
    WorkBackingRetirementObligation, WorkBackingRetirementPublisher,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeSlotError {
    InvalidRegistration(&'static str),
    DuplicateInstance(ExchangeReceiverKey),
    UnknownStream(ExchangeStreamIdentity),
    InvalidCloseSet,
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
            Self::InvalidCloseSet => {
                f.write_str("exchange close facts must cover every frozen stream exactly once")
            }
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

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct InstanceIdentity {
    task: TaskIdentity,
    key: ExchangeReceiverKey,
}

struct SlotInstance {
    identity: InstanceIdentity,
    grantable_unit_bytes: u64,
    state: Mutex<InstanceLedger>,
    grant_policy: OnceLock<GrantPolicy>,
    active_decoders: AtomicU64,
    observation_owner: Weak<RegistryCore>,
}

impl Drop for SlotInstance {
    fn drop(&mut self) {
        if let Some(core) = self.observation_owner.upgrade() {
            if let Ok(mut observed) = core.observed_instances.try_lock() {
                observed.remove(&(self as *const Self as usize));
            } else {
                // A sampler may own the last temporary pin. Its destructor
                // must not wait on another sampler or a registration.
                core.observation_cleanup_needed
                    .store(true, Ordering::Release);
            }
        }
    }
}

struct GrantPolicy {
    binding: QueryMemoryBinding,
    recipe: Arc<ExchangeRecipe>,
    control: Arc<RuntimeErrorState>,
    prefix_funding: BTreeMap<ExchangeStreamIdentity, Arc<ExchangeStreamFunding>>,
}

pub(super) struct GrantFunding {
    pub(super) wire: ExchangeWireFunding,
    pub(super) decode: Option<ExchangeConstructionFunding>,
}

#[derive(Clone, Copy)]
struct GrantCandidate {
    stream: ExchangeStreamIdentity,
    demand: ExchangeUnitDemand,
    generation: u64,
    necessary: bool,
    predecessors_funded: bool,
    storage: Option<ExchangeReceiptStorageRequest>,
}

struct PreparedReplayStorage {
    storage: ExchangeReceiptStorage,
    backing: Option<ReplayBacking>,
}

struct ReplayBacking {
    _settlement: KernelBackingSettlement,
    charged: bool,
}

impl PreparedReplayStorage {
    fn has_charged_backing(&self) -> bool {
        self.backing.as_ref().is_some_and(|backing| backing.charged)
    }
}

impl SlotInstance {
    fn begin_backing_retirement<'a>(
        &'a self,
        core: &'a RegistryCore,
        charged: bool,
    ) -> Option<WorkBackingRetirementObligation<'a>> {
        if !charged {
            return None;
        }
        Some(
            self.grant_policy
                .get()?
                .binding
                .backing_retirements()
                .begin(core.registry_observation.as_ref()),
        )
    }
}

fn prepare_replay_storage(
    candidate: GrantCandidate,
    policy: Option<&GrantPolicy>,
) -> Result<Option<PreparedReplayStorage>, GrantPreparation> {
    let Some(request) = candidate.storage else {
        return Ok(None);
    };
    let allocation_failure = || {
        GrantPreparation::Failed(ExchangeFundingUnavailable::Refused(
            CapacityError::Invalid {
                detail: "failed to allocate exchange replay declarations",
            },
        ))
    };
    let Some(policy) = policy else {
        let storage = request.try_allocate().map_err(|_| allocation_failure())?;
        return Ok(Some(PreparedReplayStorage {
            storage,
            backing: None,
        }));
    };
    let peak = request
        .layout()
        .size()
        .checked_add(ATTRIBUTION_TOKEN_BYTES)
        .ok_or_else(allocation_failure)?;
    let funding = match kernel_memory::request_complete_operation(Some(&policy.binding), peak) {
        KernelMemoryAdmission::Granted(funding) => funding,
        KernelMemoryAdmission::Refused(error) => {
            return Err(GrantPolicy::on_funding_refusal(
                ExchangeFundingUnavailable::Refused(error),
                candidate.necessary,
            ));
        }
        KernelMemoryAdmission::SharedShortage(receipt) => {
            return Err(GrantPolicy::on_funding_refusal(
                ExchangeFundingUnavailable::SharedShortage(receipt),
                candidate.necessary,
            ));
        }
        KernelMemoryAdmission::SettlementPending(receipt) => {
            return Err(GrantPolicy::on_funding_refusal(
                ExchangeFundingUnavailable::SettlementPending(receipt),
                candidate.necessary,
            ));
        }
        KernelMemoryAdmission::MissingQueryMemory => {
            unreachable!("replay storage has its original Work")
        }
    };
    let settlement = funding.backing_settlement();
    let mut journal = KernelMemoryJournal::default();
    let storage = funding
        .run(&mut journal, || request.try_allocate())
        .map_err(|error| GrantPreparation::Failed(ExchangeFundingUnavailable::Refused(error)))?
        .map_err(|_| allocation_failure())?;
    let receipt = journal
        .settlement
        .expect("the replay storage producer exited");
    receipt
        .next_step
        .map_err(|error| GrantPreparation::Failed(ExchangeFundingUnavailable::Refused(error)))?;
    Ok(Some(PreparedReplayStorage {
        storage,
        backing: Some(ReplayBacking {
            _settlement: settlement,
            charged: receipt.accepted_live != 0,
        }),
    }))
}

enum GrantPreparation {
    Ready(Option<GrantFunding>),
    WaitForPrefix,
    WaitForWork(Option<SharedGrantWake>),
    Failed(ExchangeFundingUnavailable),
}

#[derive(Clone, Copy)]
struct GrantWait {
    generation: u64,
    refund_revision: Option<u64>,
    shared: Option<SharedGrantWake>,
}

#[derive(Clone, Copy)]
enum SharedGrantWake {
    Shortage([u64; 4]),
    Settlement { epoch: u64, scanned: usize },
}

impl SharedGrantWake {
    fn capacity_revisions(receipt: &CoverageReceipt) -> [u64; 4] {
        [
            receipt.capacity_revision,
            receipt.root_revision,
            receipt.membership_revision,
            receipt.work_revision,
        ]
    }

    fn has_progress(self, receipt: &CoverageReceipt) -> bool {
        match self {
            Self::Shortage(before) => before != Self::capacity_revisions(receipt),
            Self::Settlement { epoch, scanned } => {
                receipt.epoch != epoch || (receipt.scanned > scanned && receipt.complete)
            }
        }
    }
}

impl GrantWait {
    fn eligible(&self, generation: u64, refund: u64, shared: Option<&CoverageReceipt>) -> bool {
        generation != self.generation
            || self.refund_revision.is_some_and(|before| before != refund)
            || self
                .shared
                .is_some_and(|wait| shared.is_some_and(|receipt| wait.has_progress(receipt)))
    }
}

impl GrantPolicy {
    fn refund_revision(&self) -> u64 {
        self.binding
            .account()
            .work_refund_revision()
            .unwrap_or_default()
    }

    fn prepare(&self, candidate: GrantCandidate) -> GrantPreparation {
        if !candidate.necessary && !candidate.predecessors_funded {
            return GrantPreparation::WaitForPrefix;
        }
        let wire_bytes = candidate.demand.wire_bytes;
        let bound = self
            .recipe
            .read_ahead(wire_bytes, novarocks_spi::connector::ENGINE_OUTPUT_POLICY);
        if let Some((decode, split)) = bound {
            let prepared = match self.prefix_funding.get(&candidate.stream) {
                Some(prefix) => prefix.request_unit(
                    &self.binding,
                    candidate.demand.sequence.get(),
                    wire_bytes,
                    decode,
                    split,
                ),
                None => ExchangeWireFunding::request_with_decode(
                    &self.binding,
                    wire_bytes,
                    decode,
                    split,
                ),
            };
            match prepared {
                Ok((wire, decode)) => {
                    return GrantPreparation::Ready(Some(GrantFunding {
                        wire,
                        decode: Some(decode),
                    }));
                }
                Err(error) if !candidate.necessary => {
                    return Self::on_funding_refusal(error, false);
                }
                // A conservative estimate only qualifies optional read-ahead.
                // The necessary first Unit can use the actual decode layout.
                Err(_) => {}
            }
        } else if !candidate.necessary {
            return GrantPreparation::WaitForPrefix;
        }

        match ExchangeWireFunding::request(&self.binding, wire_bytes) {
            Ok(wire) => GrantPreparation::Ready(Some(GrantFunding { wire, decode: None })),
            Err(error) => Self::on_funding_refusal(error, candidate.necessary),
        }
    }

    fn on_funding_refusal(error: ExchangeFundingUnavailable, necessary: bool) -> GrantPreparation {
        if !necessary
            && matches!(
                error,
                ExchangeFundingUnavailable::Refused(CapacityError::ImpossibleRequest(_))
            )
        {
            // A conservative construction quote or extra replay slot can be
            // too large while earlier promises remain. The necessary head
            // still gets a fresh decision using just its required backing.
            return GrantPreparation::WaitForPrefix;
        }
        let permanent = match &error {
            ExchangeFundingUnavailable::Refused(CapacityError::QueryLimit(refusal)) => {
                necessary && refusal.required_growth > refusal.limit
            }
            ExchangeFundingUnavailable::Refused(CapacityError::NodeQueryLimit(refusal)) => {
                necessary && refusal.required_growth > refusal.limit
            }
            ExchangeFundingUnavailable::Refused(
                CapacityError::ImpossibleRequest(_)
                | CapacityError::Closed { .. }
                | CapacityError::Invalid { .. },
            ) => true,
            _ => false,
        };
        if permanent {
            return GrantPreparation::Failed(error);
        }
        let shared = match error {
            ExchangeFundingUnavailable::SettlementPending(receipt) => {
                Some(SharedGrantWake::Settlement {
                    epoch: receipt.epoch,
                    scanned: receipt.scanned,
                })
            }
            ExchangeFundingUnavailable::SharedShortage(receipt) => Some(SharedGrantWake::Shortage(
                SharedGrantWake::capacity_revisions(&receipt.coverage),
            )),
            ExchangeFundingUnavailable::Refused(_) => None,
        };
        GrantPreparation::WaitForWork(shared)
    }
}

struct InstanceLedger {
    streams: BTreeMap<ExchangeStreamIdentity, ExchangeStreamReceiverState>,
    replay_backing: BTreeMap<ExchangeStreamIdentity, Option<ReplayBacking>>,
    demand: VecDeque<ExchangeStreamIdentity>,
    queued: HashSet<ExchangeStreamIdentity>,
    waiting: HashMap<ExchangeStreamIdentity, GrantWait>,
    grants: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence, GrantFunding)>,
    unfunded: Option<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    outstanding: usize,
    generation: u64,
    preparing_grant: bool,
    in_use: usize,
    borrowed: usize,
    closed: bool,
    publication_refusal: Option<ExchangePublicationRefusal>,
}

impl InstanceLedger {
    fn seal_work_publication(&mut self, error: ExchangePublicationRefusal) {
        if self.publication_refusal.is_none() {
            self.publication_refusal = Some(error);
            for receipt in self.streams.values_mut() {
                receipt.seal_admission();
            }
            self.demand.clear();
            self.queued.clear();
            self.waiting.clear();
        }
    }

    fn receipt_mut(
        &mut self,
        stream: ExchangeStreamIdentity,
    ) -> Result<&mut ExchangeStreamReceiverState, ExchangeSlotError> {
        self.streams
            .get_mut(&stream)
            .ok_or(ExchangeSlotError::UnknownStream(stream))
    }

    fn take_finished_replay_storage(
        &mut self,
        stream: ExchangeStreamIdentity,
    ) -> Option<PreparedReplayStorage> {
        let storage = self
            .streams
            .get_mut(&stream)?
            .take_finished_replay_storage()?;
        Some(PreparedReplayStorage {
            storage,
            backing: self.replay_backing.remove(&stream).flatten(),
        })
    }

    fn take_finished_replay_storages(&mut self) -> Vec<PreparedReplayStorage> {
        self.streams
            .iter_mut()
            .filter_map(|(stream, receipt)| {
                let storage = receipt.take_finished_replay_storage()?;
                Some(PreparedReplayStorage {
                    storage,
                    backing: self.replay_backing.remove(stream).flatten(),
                })
            })
            .collect()
    }

    fn observation(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamObservation, ExchangeSlotError> {
        Ok(ExchangeStreamObservation {
            stream,
            facts: self
                .streams
                .get(&stream)
                .ok_or(ExchangeSlotError::UnknownStream(stream))?
                .facts(),
        })
    }

    fn enqueue_demand(&mut self, stream: ExchangeStreamIdentity) {
        if self.streams[&stream].pending_demand().is_some()
            && !self.waiting.contains_key(&stream)
            && self.queued.insert(stream)
        {
            self.demand.push_back(stream);
        }
    }

    fn reconsider(&mut self, refund_revision: u64, coverage: Option<&CoverageReceipt>) {
        let generation = self.generation;
        let mut demand = std::mem::take(&mut self.waiting);
        demand.retain(|&stream, parked| {
            if !parked.eligible(generation, refund_revision, coverage) {
                true
            } else {
                self.enqueue_demand(stream);
                false
            }
        });
        self.waiting = demand;
    }

    fn next_candidate(&mut self, minimum_allocation: usize) -> Option<GrantCandidate> {
        if self.closed || self.preparing_grant || self.publication_refusal.is_some() {
            return None;
        }
        while let Some(stream) = self.demand.pop_front() {
            self.queued.remove(&stream);
            if let Some(demand) = self.streams[&stream].pending_demand() {
                self.preparing_grant = true;
                return Some(GrantCandidate {
                    stream,
                    demand,
                    generation: self.generation,
                    necessary: self.outstanding == 0,
                    predecessors_funded: self.unfunded.is_none(),
                    storage: self.streams[&stream]
                        .grant_storage_request(minimum_allocation)
                        .expect("a live replay prefix has a representable allocation"),
                });
            }
        }
        None
    }

    fn install_replay_storage(
        &mut self,
        stream: ExchangeStreamIdentity,
        prepared: PreparedReplayStorage,
    ) -> PreparedReplayStorage {
        let previous = self
            .streams
            .get_mut(&stream)
            .expect("frozen replay stream")
            .install_grant_storage(prepared.storage);
        let backing = std::mem::replace(
            self.replay_backing
                .get_mut(&stream)
                .expect("frozen replay stream"),
            prepared.backing,
        );
        PreparedReplayStorage {
            storage: previous,
            backing,
        }
    }

    fn publish_grant(
        &mut self,
        candidate: GrantCandidate,
        funding: Option<GrantFunding>,
    ) -> ExchangeStreamObservation {
        let stream = candidate.stream;
        let granted = self
            .streams
            .get_mut(&stream)
            .expect("the stream roster is frozen")
            .grant_next()
            .expect("structural slots bound the stream");
        assert_eq!(granted, Some(candidate.demand));
        if let Some(funding) = funding {
            let key = (stream, candidate.demand.sequence);
            if funding.decode.is_none() {
                assert!(candidate.necessary && self.unfunded.is_none());
                self.unfunded = Some(key);
            }
            assert!(
                self.grants.len() < self.grants.capacity(),
                "grant funding has an original slot"
            );
            self.grants
                .push((stream, candidate.demand.sequence, funding));
        }
        self.outstanding += 1;
        self.in_use += 1;
        self.observation(stream)
            .expect("the granted stream is frozen")
    }

    fn release_grant(
        &mut self,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
    ) -> Option<GrantFunding> {
        self.generation = self.generation.wrapping_add(1);
        if self.outstanding != 0 {
            self.outstanding -= 1;
        }
        if self.unfunded == Some((stream, sequence)) {
            self.unfunded = None;
        }
        self.take_funding(stream, sequence)
    }

    fn take_funding(
        &mut self,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
    ) -> Option<GrantFunding> {
        let index = self
            .grants
            .iter()
            .position(|grant| grant.0 == stream && grant.1 == sequence)?;
        Some(self.grants.swap_remove(index).2)
    }
}

#[derive(Default)]
struct ProcessPool {
    floating_in_use: usize,
    query_order: VecDeque<QueryExecutionId>,
    waiting: HashMap<QueryExecutionId, VecDeque<Weak<SlotInstance>>>,
    queued: HashSet<InstanceIdentity>,
    draining: bool,
}

impl ProcessPool {
    fn enqueue(&mut self, instance: &Arc<SlotInstance>) {
        if !self.queued.insert(instance.identity) {
            return;
        }
        let query = instance.identity.task.query_execution_id();
        if !self.waiting.contains_key(&query) {
            self.query_order.push_back(query);
        }
        self.waiting
            .entry(query)
            .or_default()
            .push_back(Arc::downgrade(instance));
    }

    fn remove(&mut self, identity: InstanceIdentity) {
        if !self.queued.remove(&identity) {
            return;
        }
        let query = identity.task.query_execution_id();
        if let Some(instances) = self.waiting.get_mut(&query) {
            instances.retain(|instance| {
                instance
                    .upgrade()
                    .is_some_and(|instance| instance.identity != identity)
            });
            if instances.is_empty() {
                self.waiting.remove(&query);
                self.query_order.retain(|candidate| *candidate != query);
            }
        }
    }

    fn pop(&mut self) -> Option<Arc<SlotInstance>> {
        while let Some(query) = self.query_order.pop_front() {
            let instances = self
                .waiting
                .get_mut(&query)
                .expect("the query index follows its queue");
            let instance = instances
                .pop_front()
                .expect("an indexed query has a waiting instance");
            if instances.is_empty() {
                self.waiting.remove(&query);
            } else {
                self.query_order.push_back(query);
            }
            if let Some(instance) = instance.upgrade() {
                self.queued.remove(&instance.identity);
                return Some(instance);
            }
        }
        None
    }
}

struct RegistryCore {
    limits: ExchangeFlowLimits,
    registry_observation: Option<novarocks_memory::LaneShards>,
    directory: Mutex<HashMap<ExchangeReceiverKey, Arc<SlotInstance>>>,
    pool: Mutex<ProcessPool>,
    refund_waiters: Mutex<HashMap<InstanceIdentity, Weak<SlotInstance>>>,
    listener: Mutex<Option<Arc<dyn ExchangeUnitStateListener>>>,
    // Observation only: retired instances remain visible while real leases or
    // owners retain them. These weak references grant no routing or capacity.
    observed_instances: Mutex<HashMap<usize, Weak<SlotInstance>>>,
    observation_cleanup_needed: AtomicBool,
    replayed_items: AtomicU64,
}

impl RegistryCore {
    fn with_registry_owner<T>(&self, step: impl FnOnce() -> T) -> T {
        match &self.registry_observation {
            Some(observation) => observation.run_service(step),
            None => step(),
        }
    }

    fn clean_observed_instances(&self, observed: &mut HashMap<usize, Weak<SlotInstance>>) {
        if self
            .observation_cleanup_needed
            .swap(false, Ordering::AcqRel)
        {
            observed.retain(|_, instance| instance.strong_count() != 0);
        }
    }

    fn publish(&self, changes: Vec<ExchangeStreamObservation>) {
        let listener = self
            .listener
            .lock()
            .expect("exchange slot listener lock")
            .clone();
        if let Some(listener) = listener {
            for change in changes {
                listener.changed(change);
            }
        }
    }

    // Called with the instance lock. Pool is always the inner lock.
    fn settle_instance(
        &self,
        instance: &Arc<SlotInstance>,
        state: &mut InstanceLedger,
        _changes: &mut Vec<ExchangeStreamObservation>,
    ) {
        let mut pool = self.pool.lock().expect("exchange slot process pool lock");
        let borrowed = state
            .in_use
            .saturating_sub(self.limits.instance_floor_slots());
        assert!(
            borrowed <= state.borrowed,
            "only the fair drainer may borrow floating slots"
        );
        pool.floating_in_use -= state.borrowed - borrowed;
        state.borrowed = borrowed;
        self.queue_floating(instance, state, &mut pool);
    }

    fn queue_floating(
        &self,
        instance: &Arc<SlotInstance>,
        state: &InstanceLedger,
        pool: &mut ProcessPool,
    ) {
        if !state.closed
            && !state.preparing_grant
            && !state.demand.is_empty()
            && state.in_use < self.limits.instance_max_slots()
        {
            // The shared indices can retain their backing after this Work
            // exits. Attribute growth to the process registry even when the
            // caller is publishing a grant in its original Work scope.
            self.with_registry_owner(|| pool.enqueue(instance));
        } else {
            pool.remove(instance.identity);
        }
    }

    fn grant_one(
        &self,
        instance: &Arc<SlotInstance>,
        floating: bool,
        changes: &mut Vec<ExchangeStreamObservation>,
    ) -> bool {
        let policy = instance.grant_policy.get();
        let capacity = if floating {
            self.limits.instance_max_slots()
        } else {
            self.limits.instance_floor_slots()
        };
        let candidate = {
            let mut state = instance.state.lock().expect("exchange slot instance lock");
            if state.in_use >= capacity {
                return false;
            }
            let minimum = if policy.is_some() {
                ATTRIBUTION_THRESHOLD_BYTES
            } else {
                0
            };
            let Some(candidate) = state.next_candidate(minimum) else {
                return false;
            };
            candidate
        };

        // Qualification can settle unrelated funding domains. It must never
        // run under the receiver instance, queue, or process floating locks.
        let parked_refund = policy.map_or(0, GrantPolicy::refund_revision);
        let (mut storage, mut preparation) =
            if policy.is_some() && !candidate.necessary && !candidate.predecessors_funded {
                (None, GrantPreparation::WaitForPrefix)
            } else {
                match prepare_replay_storage(candidate, policy) {
                    Ok(storage) => (
                        storage,
                        match policy {
                            Some(policy) => policy.prepare(candidate),
                            None => GrantPreparation::Ready(None),
                        },
                    ),
                    Err(preparation) => (None, preparation),
                }
            };
        let mut displaced = None;
        let mut retiring_backing = None;
        let mut new_grant = None;
        let mut discard_prefix = false;
        let mut publish = || {
            let mut state = instance.state.lock().expect("exchange slot instance lock");
            let mut pool = self.pool.lock().expect("exchange slot process pool lock");
            let borrowed = state.in_use >= self.limits.instance_floor_slots();
            let valid = !state.closed
                && state.publication_refusal.is_none()
                && state.generation == candidate.generation
                && state.streams[&candidate.stream].pending_demand() == Some(candidate.demand);
            let can_publish = state.in_use < capacity
                && (!borrowed || pool.floating_in_use < self.limits.floating_slots());
            // A losing stream quote still owns this Unit until it is returned
            // outside the slot transaction. Don't prepare the same quote twice.
            discard_prefix = !(valid && can_publish)
                && matches!(preparation, GrantPreparation::Ready(Some(_)))
                && policy
                    .is_some_and(|policy| policy.prefix_funding.contains_key(&candidate.stream));
            state.preparing_grant = discard_prefix;
            let mut failure = None;
            if valid && can_publish {
                if let Some(storage) = storage.take() {
                    displaced = Some(state.install_replay_storage(candidate.stream, storage));
                }
                match &mut preparation {
                    GrantPreparation::Ready(funding) => {
                        new_grant = Some(state.publish_grant(candidate, funding.take()));
                        if borrowed {
                            state.borrowed += 1;
                            pool.floating_in_use += 1;
                        }
                    }
                    GrantPreparation::WaitForPrefix | GrantPreparation::WaitForWork(_) => {
                        let (refund_revision, shared) = match preparation {
                            GrantPreparation::WaitForWork(shared) => (Some(parked_refund), shared),
                            _ => (None, None),
                        };
                        state.waiting.insert(
                            candidate.stream,
                            GrantWait {
                                generation: candidate.generation,
                                refund_revision,
                                shared,
                            },
                        );
                    }
                    GrantPreparation::Failed(ExchangeFundingUnavailable::Refused(error)) => {
                        let refusal = ExchangePublicationRefusal::Capacity(error.clone());
                        state.seal_work_publication(refusal.clone());
                        failure = Some(refusal);
                    }
                    GrantPreparation::Failed(_) => {
                        unreachable!("a stable refusal has a capacity cause")
                    }
                }
            } else if !state.closed {
                state.enqueue_demand(candidate.stream);
            }
            self.queue_floating(instance, &state, &mut pool);
            // The replaced or losing buffer cannot be reinstalled. Publish
            // its independent disposal before another claim can start.
            retiring_backing = instance.begin_backing_retirement(
                self,
                [&storage, &displaced]
                    .into_iter()
                    .flatten()
                    .any(PreparedReplayStorage::has_charged_backing),
            );
            failure
        };
        let failure = match policy {
            Some(policy) => match policy.binding.account().run_work_scope(&mut publish) {
                Ok(result) => result,
                // Once the account stops, leave no coherent new grant to publish.
                Err(error) => {
                    let mut state = instance.state.lock().expect("exchange slot instance lock");
                    state.preparing_grant = false;
                    let refusal = ExchangePublicationRefusal::from(error);
                    state.seal_work_publication(refusal.clone());
                    Some(refusal)
                }
            },
            None => publish(),
        };
        // Any abandoned reservation exits here, outside every slot lock.
        drop(preparation);
        drop(storage);
        drop(displaced);
        drop(retiring_backing);
        if discard_prefix {
            let mut state = instance.state.lock().expect("exchange slot instance lock");
            state.preparing_grant = false;
            let mut pool = self.pool.lock().expect("exchange slot process pool lock");
            self.queue_floating(instance, &state, &mut pool);
        }
        if let Some(grant) = new_grant {
            changes.push(grant);
        }
        if let (Some(failure), Some(policy)) = (failure, policy) {
            policy
                .control
                .set_error(crate::runtime::task::ExecutionFailure::from_domain(
                    failure.into_failure(),
                ));
        }
        true
    }

    // No instance or directory lock is held when entering the fair drainer.
    fn drain_floating(self: &Arc<Self>, changes: &mut Vec<ExchangeStreamObservation>) {
        {
            let mut pool = self.pool.lock().expect("exchange slot process pool lock");
            if pool.draining {
                return;
            }
            pool.draining = true;
        }
        loop {
            let instance = {
                let mut pool = self.pool.lock().expect("exchange slot process pool lock");
                if pool.floating_in_use == self.limits.floating_slots() {
                    pool.draining = false;
                    break;
                }
                match pool.pop() {
                    Some(instance) => instance,
                    None => {
                        pool.draining = false;
                        break;
                    }
                }
            };
            self.grant_one(&instance, true, changes);
            self.watch_refunds(&instance);
        }
    }

    fn finish_transition(
        self: &Arc<Self>,
        instance: &Arc<SlotInstance>,
        mut changes: Vec<ExchangeStreamObservation>,
    ) {
        if let Some(policy) = instance.grant_policy.get() {
            let mut state = instance.state.lock().expect("exchange slot instance lock");
            state.reconsider(policy.refund_revision(), None);
            let mut pool = self.pool.lock().expect("exchange slot process pool lock");
            self.queue_floating(instance, &state, &mut pool);
        }
        while self.grant_one(instance, false, &mut changes) {}
        self.drain_floating(&mut changes);
        self.publish(changes);
        self.watch_refunds(instance);
    }

    // Allocation hooks only move the Work revision. The existing BE
    // maintenance owner observes parked grants after servicing Work refunds.
    fn watch_refunds(&self, instance: &Arc<SlotInstance>) {
        let state = instance.state.lock().expect("exchange slot instance lock");
        let mut watchers = self
            .refund_waiters
            .lock()
            .expect("exchange refund wait lock");
        if state.closed
            || !state
                .waiting
                .values()
                .any(|wait| wait.refund_revision.is_some())
        {
            watchers.remove(&instance.identity);
        } else {
            self.with_registry_owner(|| {
                watchers.insert(instance.identity, Arc::downgrade(instance));
            });
        }
    }

    fn poll_waiting_refunds(self: &Arc<Self>, coverage: Option<&CoverageReceipt>) {
        let instances = {
            let mut watchers = self
                .refund_waiters
                .lock()
                .expect("exchange refund wait lock");
            watchers.retain(|_, instance| instance.strong_count() != 0);
            watchers
                .values()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>()
        };
        for instance in instances {
            let refund_revision = instance
                .grant_policy
                .get()
                .expect("work waiter has its owner")
                .refund_revision();
            let changed = {
                let mut state = instance.state.lock().expect("exchange slot instance lock");
                let changed = state
                    .waiting
                    .values()
                    .any(|wait| wait.eligible(state.generation, refund_revision, coverage));
                if changed {
                    state.reconsider(refund_revision, coverage);
                }
                changed
            };
            if changed {
                self.finish_transition(&instance, Vec::new());
            }
        }
    }
}

#[derive(Clone)]
pub struct ExchangeSlotRegistry {
    core: Arc<RegistryCore>,
}

impl fmt::Debug for ExchangeSlotRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExchangeSlotRegistry")
            .field("snapshot", &self.snapshot())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeSlotPoolSnapshot {
    pub registered_instances: usize,
    pub floating_in_use: usize,
    pub waiting_instances: usize,
}

/// A nonblocking census of the original ledgers, including retired decode work.
/// `in_use` includes grants awaiting a Unit, not just retained payloads.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeFlowSnapshot {
    pub live_instances: usize,
    pub closed_instances: usize,
    pub in_use: usize,
    pub max_instance_in_use: usize,
    pub preparing: usize,
    pub decoding: usize,
    pub pending_demands: usize,
    pub floating_in_use: usize,
    pub replayed_items: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeSlotStreamSnapshot {
    pub facts: ExchangeStreamFacts,
    pub observed_end: Option<ExchangeUnitSequence>,
    pub handed_off_through: u64,
    pub occupied_positions: usize,
    pub preparing_positions: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeSlotInstanceSnapshot {
    pub in_use: usize,
    pub borrowed: usize,
    pub preparing: usize,
    pub decoding: usize,
    pub pending_demands: usize,
    pub closed: bool,
}

impl ExchangeSlotRegistry {
    pub fn new(limits: ExchangeFlowLimits) -> Self {
        Self::with_directory_observation(limits, None)
    }

    pub(super) fn with_directory_observation(
        limits: ExchangeFlowLimits,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Self {
        Self {
            core: Arc::new(RegistryCore {
                limits,
                registry_observation: observation,
                directory: Mutex::new(HashMap::new()),
                pool: Mutex::new(ProcessPool::default()),
                refund_waiters: Mutex::new(HashMap::new()),
                listener: Mutex::new(None),
                observed_instances: Mutex::new(HashMap::new()),
                observation_cleanup_needed: AtomicBool::new(false),
                replayed_items: AtomicU64::new(0),
            }),
        }
    }

    pub(super) fn poll_waiting_refunds(&self, coverage: Option<&CoverageReceipt>) {
        self.core.poll_waiting_refunds(coverage);
    }

    pub fn set_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), ExchangeSlotError> {
        let mut installed = self
            .core
            .listener
            .lock()
            .expect("exchange slot listener lock");
        if installed.is_some() {
            return Err(ExchangeSlotError::ListenerAlreadyInstalled);
        }
        *installed = Some(listener);
        Ok(())
    }

    pub(super) fn instance_max_slots(&self) -> usize {
        self.core.limits.instance_max_slots()
    }

    /// Validate the complete batch before publishing any instance. Every
    /// installed instance has its own progress floor, independent of other
    /// instances and the shared floating pool.
    pub fn register_batch(
        &self,
        registrations: Vec<ExchangeSlotRegistration>,
    ) -> Result<Vec<ExchangeSlotInstance>, ExchangeSlotError> {
        let mut directory = self
            .core
            .directory
            .lock()
            .expect("exchange slot directory lock");
        let mut seen = HashSet::new();
        for registration in &registrations {
            registration.validate()?;
            let key = registration.key();
            if directory.contains_key(&key) || !seen.insert(key) {
                return Err(ExchangeSlotError::DuplicateInstance(key));
            }
        }
        // Reserve process-held indices before creating any Task-owned stream
        // records. The directory lock serializes registration and its index
        // reservations. Observers and retired instances only remove entries.
        self.core.with_registry_owner(|| {
            directory.reserve(registrations.len());
            let mut observed = self
                .core
                .observed_instances
                .lock()
                .expect("exchange observation lock");
            self.core.clean_observed_instances(&mut observed);
            observed.reserve(registrations.len());
        });
        let mut handles = Vec::with_capacity(registrations.len());
        for registration in registrations {
            let identity = InstanceIdentity {
                task: registration.task,
                key: registration.key(),
            };
            let streams: BTreeMap<_, _> = registration
                .streams
                .into_iter()
                .map(|stream| {
                    (
                        stream,
                        ExchangeStreamReceiverState::try_new(self.core.limits.instance_max_slots())
                            .expect("validated instance limit"),
                    )
                })
                .collect();
            let roster_size = streams.len();
            let replay_backing = streams.keys().map(|stream| (*stream, None)).collect();
            let instance = Arc::new(SlotInstance {
                identity,
                grantable_unit_bytes: registration.grantable_unit_bytes,
                observation_owner: Arc::downgrade(&self.core),
                grant_policy: OnceLock::new(),
                active_decoders: AtomicU64::new(0),
                state: Mutex::new(InstanceLedger {
                    streams,
                    replay_backing,
                    demand: VecDeque::with_capacity(roster_size),
                    queued: HashSet::with_capacity(roster_size),
                    waiting: HashMap::with_capacity(roster_size),
                    grants: Vec::with_capacity(self.core.limits.instance_max_slots()),
                    unfunded: None,
                    outstanding: 0,
                    generation: 0,
                    preparing_grant: false,
                    in_use: 0,
                    borrowed: 0,
                    closed: false,
                    publication_refusal: None,
                }),
            });
            directory.insert(identity.key, Arc::clone(&instance));
            let mut observed = self
                .core
                .observed_instances
                .lock()
                .expect("exchange observation lock");
            observed.insert(Arc::as_ptr(&instance) as usize, Arc::downgrade(&instance));
            drop(observed);
            handles.push(ExchangeSlotInstance {
                core: Arc::clone(&self.core),
                instance,
            });
        }
        Ok(handles)
    }

    pub fn register(
        &self,
        registration: ExchangeSlotRegistration,
    ) -> Result<ExchangeSlotInstance, ExchangeSlotError> {
        Ok(self
            .register_batch(vec![registration])?
            .pop()
            .expect("one registration returns one handle"))
    }

    pub fn get(&self, key: ExchangeReceiverKey) -> Option<ExchangeSlotInstance> {
        self.core
            .directory
            .lock()
            .expect("exchange slot directory lock")
            .get(&key)
            .map(|instance| ExchangeSlotInstance {
                core: Arc::clone(&self.core),
                instance: Arc::clone(instance),
            })
    }

    /// Enumerates only directory-resident instances. A retired stream may be
    /// absent; its sender must use the subscription Resynchronize recovery.
    pub fn sender_states(
        &self,
        sender: BackendProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        if limit == 0 {
            return Vec::new();
        }
        let instances: Vec<_> = self
            .core
            .directory
            .lock()
            .expect("exchange slot directory lock")
            .values()
            .cloned()
            .collect();
        let mut page = BTreeMap::new();
        for instance in instances {
            let state = instance.state.lock().expect("exchange slot instance lock");
            if state.closed {
                continue;
            }
            for (stream, receipt) in &state.streams {
                if stream.source().task().backend_process_id() != sender
                    || after.is_some_and(|after| *stream <= after)
                {
                    continue;
                }
                page.insert(
                    *stream,
                    ExchangeStreamObservation {
                        stream: *stream,
                        facts: receipt.facts(),
                    },
                );
                if page.len() > limit {
                    page.pop_last();
                }
            }
        }
        page.into_values().collect()
    }

    pub fn snapshot(&self) -> ExchangeSlotPoolSnapshot {
        let registered_instances = self
            .core
            .directory
            .lock()
            .expect("exchange slot directory lock")
            .len();
        let pool = self
            .core
            .pool
            .lock()
            .expect("exchange slot process pool lock");
        ExchangeSlotPoolSnapshot {
            registered_instances,
            floating_in_use: pool.floating_in_use,
            waiting_instances: pool.queued.len(),
        }
    }

    /// Busy ledgers are unavailable, never zero. No payloads are cloned, and
    /// sampling never waits on an executing transition. Instance -> pool is
    /// the same lock order as admission and actual lease release.
    pub fn try_flow_snapshot(&self) -> Option<ExchangeFlowSnapshot> {
        // Declare the pins before the index guard: every return, including a
        // busy ledger, unlocks the index before dropping its last instance pin.
        let instances: Vec<Arc<SlotInstance>>;
        let mut observed = self.core.observed_instances.try_lock().ok()?;
        self.core.clean_observed_instances(&mut observed);
        instances = observed.values().filter_map(Weak::upgrade).collect();
        let ledgers = instances
            .iter()
            .map(|instance| instance.state.try_lock())
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let pool = self.core.pool.try_lock().ok()?;
        let mut snapshot = ExchangeFlowSnapshot {
            live_instances: instances.len(),
            floating_in_use: pool.floating_in_use,
            replayed_items: self.core.replayed_items.load(Ordering::Relaxed),
            ..Default::default()
        };
        for (instance, state) in instances.iter().zip(&ledgers) {
            snapshot.closed_instances += usize::from(state.closed);
            snapshot.in_use = snapshot.in_use.checked_add(state.in_use)?;
            snapshot.max_instance_in_use = snapshot.max_instance_in_use.max(state.in_use);
            snapshot.pending_demands = snapshot
                .pending_demands
                .checked_add(state.queued.len())?
                .checked_add(state.waiting.len())?
                .checked_add(usize::from(state.preparing_grant))?;
            snapshot.decoding = snapshot.decoding.checked_add(
                usize::try_from(instance.active_decoders.load(Ordering::Acquire)).ok()?,
            )?;
            for stream in state.streams.values() {
                snapshot.preparing = snapshot
                    .preparing
                    .checked_add(stream.preparing_positions())?;
            }
        }
        Some(snapshot)
    }
}

#[derive(Clone)]
pub struct ExchangeSlotInstance {
    core: Arc<RegistryCore>,
    instance: Arc<SlotInstance>,
}

impl fmt::Debug for ExchangeSlotInstance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExchangeSlotInstance")
            .field("identity", &self.instance.identity)
            .field("snapshot", &self.snapshot())
            .finish()
    }
}

pub(super) struct ActiveExchangeDecode<'a>(&'a AtomicU64);
impl Drop for ActiveExchangeDecode<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl ExchangeSlotInstance {
    pub(super) fn observe_decoder(&self) -> ActiveExchangeDecode<'_> {
        let active = &self.instance.active_decoders;
        active.fetch_add(1, Ordering::AcqRel);
        ActiveExchangeDecode(active)
    }

    pub fn key(&self) -> ExchangeReceiverKey {
        self.instance.identity.key
    }
    pub fn task(&self) -> TaskIdentity {
        self.instance.identity.task
    }

    pub fn snapshot(&self) -> ExchangeSlotInstanceSnapshot {
        let state = self
            .instance
            .state
            .lock()
            .expect("exchange slot instance lock");
        ExchangeSlotInstanceSnapshot {
            in_use: state.in_use,
            borrowed: state.borrowed,
            preparing: state
                .streams
                .values()
                .map(ExchangeStreamReceiverState::preparing_positions)
                .sum(),
            decoding: usize::try_from(self.instance.active_decoders.load(Ordering::Acquire))
                .expect("decoder count fits process positions"),
            pending_demands: state.queued.len()
                + state.waiting.len()
                + usize::from(state.preparing_grant),
            closed: state.closed,
        }
    }

    pub fn facts(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamFacts, ExchangeSlotError> {
        Ok(self
            .instance
            .state
            .lock()
            .expect("exchange slot instance lock")
            .observation(stream)?
            .facts)
    }

    pub fn stream_snapshot(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeSlotStreamSnapshot, ExchangeSlotError> {
        let state = self
            .instance
            .state
            .lock()
            .expect("exchange slot instance lock");
        let receipt = state
            .streams
            .get(&stream)
            .ok_or(ExchangeSlotError::UnknownStream(stream))?;
        Ok(ExchangeSlotStreamSnapshot {
            facts: receipt.facts(),
            observed_end: receipt.observed_end(),
            handed_off_through: receipt.handed_off_through(),
            occupied_positions: receipt.occupied_positions(),
            preparing_positions: receipt.preparing_positions(),
        })
    }

    pub(super) fn install_grant_policy(
        &self,
        binding: QueryMemoryBinding,
        recipe: Arc<ExchangeRecipe>,
        control: Arc<RuntimeErrorState>,
    ) {
        let prefix_funding = if recipe.proves_ordered_prefix() {
            self.instance
                .state
                .lock()
                .expect("exchange slot instance lock")
                .streams
                .keys()
                .map(|&stream| (stream, Arc::new(ExchangeStreamFunding::default())))
                .collect()
        } else {
            BTreeMap::new()
        };
        assert!(
            self.instance
                .grant_policy
                .set(GrantPolicy {
                    binding,
                    recipe,
                    control,
                    prefix_funding,
                })
                .is_ok()
        );
    }

    pub(super) fn begin_backing_retirement(
        &self,
        charged: bool,
    ) -> Option<WorkBackingRetirementObligation<'_>> {
        self.instance.begin_backing_retirement(&self.core, charged)
    }

    pub(super) fn wait_for_backing_retirement(
        &self,
        observer: &Arc<Observable>,
        construction_unfunded: impl FnOnce() -> bool,
    ) -> bool {
        self.instance.grant_policy.get().is_some_and(|policy| {
            let retirements = policy.binding.backing_retirements();
            retirements.is_active()
                && construction_unfunded()
                && self.core.with_registry_owner(|| retirements.wait(observer))
        })
    }

    pub(super) fn prepare_required_construction(
        &self,
        wire_bytes: u64,
    ) -> Option<ExchangeConstructionFunding> {
        let policy = self.instance.grant_policy.get()?;
        let (decode, split) = policy
            .recipe
            .read_ahead(wire_bytes, novarocks_spi::connector::ENGINE_OUTPUT_POLICY)?;
        ExchangeConstructionFunding::request_for_retained_wire(&policy.binding, decode, split).ok()
    }

    pub(super) fn backing_retirement_publisher(&self) -> Option<WorkBackingRetirementPublisher> {
        let policy = self.instance.grant_policy.get()?;
        Some(WorkBackingRetirementPublisher::new(
            Arc::clone(policy.binding.backing_retirements()),
            self.core.registry_observation.clone(),
        ))
    }

    pub fn register_demand(
        &self,
        stream: ExchangeStreamIdentity,
        demand: ExchangeUnitDemand,
    ) -> Result<ExchangeStreamFacts, ExchangeSlotError> {
        self.register_demand_with(stream, demand, || {})
    }

    pub(super) fn register_demand_with(
        &self,
        stream: ExchangeStreamIdentity,
        demand: ExchangeUnitDemand,
        refine_custodied_funding: impl FnOnce(),
    ) -> Result<ExchangeStreamFacts, ExchangeSlotError> {
        let mut changes = Vec::new();
        {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            state
                .receipt_mut(stream)?
                .register_demand(demand, self.instance.grantable_unit_bytes)?;
            state.enqueue_demand(stream);
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
        }
        refine_custodied_funding();
        self.core.finish_transition(&self.instance, changes);
        self.facts(stream)
    }

    pub fn begin_admission(
        &self,
        stream: ExchangeStreamIdentity,
        item: ExchangeUnitItem,
    ) -> Result<ExchangeSlotAdmission, ExchangeSlotError> {
        self.begin_work_admission(stream, item, None)
    }

    pub(super) fn begin_work_admission(
        &self,
        stream: ExchangeStreamIdentity,
        item: ExchangeUnitItem,
        work: Option<&Account>,
    ) -> Result<ExchangeSlotAdmission, ExchangeSlotError> {
        let (start, observation, changed, funding) = {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            let before = state.observation(stream)?.facts;
            if !state.closed
                && state.publication_refusal.is_none()
                && let Some(error) = work.and_then(Account::work_terminal_failure)
            {
                state.seal_work_publication(ExchangePublicationRefusal::Capacity(error));
            }
            let start = state.receipt_mut(stream)?.begin_admission(item)?;
            if matches!(
                start,
                ExchangeAdmissionStart::Rejected | ExchangeAdmissionStart::Closed
            ) && !state.closed
                && !before.sender_stopped
                && let Some(refusal) = &state.publication_refusal
            {
                return Err(ExchangeSlotError::Publication(refusal.clone()));
            }
            let observation = state.observation(stream)?;
            let funding = if let ExchangeAdmissionStart::Prepare(_) = &start {
                state.take_funding(stream, item.sequence())
            } else {
                None
            };
            (start, observation, observation.facts != before, funding)
        };
        if changed {
            self.core.publish(vec![observation]);
        }
        match start {
            ExchangeAdmissionStart::Prepare(token) => Ok(ExchangeSlotAdmission::Prepare(
                ExchangeCustodySlotObligation {
                    core: Arc::clone(&self.core),
                    instance: Arc::clone(&self.instance),
                    stream,
                    token: Some(token),
                    funding,
                },
            )),
            ExchangeAdmissionStart::Observed(verdict) => {
                if verdict == ExchangeAdmissionVerdict::Idempotent {
                    self.core.replayed_items.fetch_add(1, Ordering::Relaxed);
                }
                Ok(ExchangeSlotAdmission::Observed(ExchangeUnitReceipt {
                    verdict,
                    facts: observation.facts,
                }))
            }
            ExchangeAdmissionStart::Rejected => {
                unreachable!("a rejected decode retains an instance refusal")
            }
            ExchangeAdmissionStart::Closed => {
                self.core.replayed_items.fetch_add(1, Ordering::Relaxed);
                Ok(ExchangeSlotAdmission::Observed(ExchangeUnitReceipt {
                    verdict: ExchangeAdmissionVerdict::Idempotent,
                    facts: observation.facts,
                }))
            }
        }
    }

    /// Transfer where no independent producer can change the observed marker.
    #[cfg(test)]
    pub fn consume_with<R>(
        &self,
        inspect: impl FnOnce() -> Option<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
        transfer: impl FnOnce() -> R,
    ) -> Result<R, ExchangeSlotError> {
        self.consume_with_queue(|| (), |_| inspect(), |_| transfer())
    }

    /// A consumer transaction keeps the instance and queue locked across inspection,
    /// receipt validation and the actual transfer. `inspect` reports a marker
    /// only when this transfer moves the last batch of a unit. Other batches or
    /// an empty queue return None. The queue must use this transaction for every
    /// consumer, including concurrent drivers; neither callback may reenter it.
    /// Invalid handoff metadata is refused before `transfer` can pop anything.
    #[cfg(test)]
    fn consume_with_queue<Q, R>(
        &self,
        queue: impl FnOnce() -> Q,
        inspect: impl FnOnce(&Q) -> Option<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
        transfer: impl FnOnce(&mut Q) -> R,
    ) -> Result<R, ExchangeSlotError> {
        let mut changes = Vec::new();
        let result = {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            if state.closed {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
            let mut queue = queue();
            let marker = inspect(&queue);
            if let Some((stream, sequence)) = marker {
                state.receipt_mut(stream)?.hand_off(sequence)?;
                let grant = state.release_grant(stream, sequence);
                assert!(
                    grant.is_none(),
                    "legacy slot fixture does not install a Work grant"
                );
            }
            let result = transfer(&mut queue);
            drop(queue);
            if marker.is_some() {
                state.in_use -= 1;
            }
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
            result
        };
        self.core.finish_transition(&self.instance, changes);
        Ok(result)
    }

    /// Claims an available prefix for one consumer, returning its structural
    /// slot while preserving the original replay declaration until handoff.
    pub(super) fn claim_with_queue<Q, Selection, R>(
        &self,
        queue: impl FnOnce() -> Q,
        inspect: impl FnOnce(
            &mut Q,
        )
            -> Option<(ExchangeStreamIdentity, ExchangeUnitSequence, Selection)>,
        transfer: impl FnOnce(&mut Q, Selection) -> R,
    ) -> Result<Option<R>, ExchangeSlotError> {
        let mut changes = Vec::new();
        let result = {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            if state.closed {
                return Ok(None);
            }
            let mut queue = queue();
            let Some((stream, sequence, selection)) = inspect(&mut queue) else {
                return Ok(None);
            };
            state.receipt_mut(stream)?.claim_next(sequence)?;
            let result = transfer(&mut queue, selection);
            drop(queue);
            state.in_use -= 1;
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
            result
        };
        self.core.finish_transition(&self.instance, changes);
        Ok(Some(result))
    }

    /// Publishes all named stream prefixes at the same execution edge. The
    /// queue owner has unique custody and names at most one end per stream.
    pub(super) fn publish_handoffs(
        &self,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
        complete_queue: impl FnOnce(),
    ) -> Result<(), ExchangeSlotError> {
        let mut changes = Vec::new();
        {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            if state.closed {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
            for &(stream, sequence) in through {
                state
                    .receipt_mut(stream)?
                    .validate_handoff_through(sequence)?;
            }
            for &(stream, sequence) in through {
                let receipt = state.receipt_mut(stream)?;
                let previous = receipt.handed_off_through();
                receipt
                    .hand_off_through(sequence)
                    .expect("every handoff was validated in this instance transaction");
                let count = usize::try_from(sequence.get() - previous)
                    .expect("the active consumed prefix fits the process");
                state.outstanding -= count;
                if state
                    .unfunded
                    .is_some_and(|(owner, key)| owner == stream && key <= sequence)
                {
                    state.unfunded = None;
                }
                state.generation = state.generation.wrapping_add(1);
                state.enqueue_demand(stream);
            }
            complete_queue();
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
        }
        self.core.finish_transition(&self.instance, changes);
        Ok(())
    }

    pub fn complete_input_consumption(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<(), ExchangeSlotError> {
        let retired = {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            state.receipt_mut(stream)?.complete_input_consumption()?;
            state.take_finished_replay_storage(stream)
        };
        let release = self.begin_backing_retirement(
            retired
                .as_ref()
                .is_some_and(PreparedReplayStorage::has_charged_backing),
        );
        drop(retired);
        drop(release);
        Ok(())
    }

    /// The queue owner checks actual emptiness inside this instance transaction.
    /// All streams must already have handed off every data unit and observed a
    /// complete End prefix. A temporarily empty queue is therefore only false,
    /// and cannot advance some streams while another still awaits input.
    pub fn complete_all_input_consumption_with(
        &self,
        queue_is_empty: impl FnOnce() -> bool,
    ) -> Result<bool, ExchangeSlotError> {
        let mut state = self
            .instance
            .state
            .lock()
            .expect("exchange slot instance lock");
        if state.closed || !queue_is_empty() {
            return Ok(false);
        }
        let ready = state.streams.values().all(|receipt| {
            receipt.observed_end().is_some_and(|end| {
                receipt.facts().custody_through == end.get()
                    && (receipt.handed_off_through() == end.get()
                        || receipt.handed_off_through().checked_add(1) == Some(end.get()))
                    && receipt.occupied_positions() == 0
            })
        });
        if !ready {
            return Ok(false);
        }
        for receipt in state.streams.values_mut() {
            receipt.complete_input_consumption()?;
        }
        let retired = state.take_finished_replay_storages();
        let release = self.begin_backing_retirement(
            retired
                .iter()
                .any(PreparedReplayStorage::has_charged_backing),
        );
        drop(state);
        drop(retired);
        drop(release);
        Ok(true)
    }

    pub fn stop_sender(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamFacts, ExchangeSlotError> {
        let mut changes = Vec::new();
        let grants;
        {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            let before = state.observation(stream)?.facts;
            let released = state.receipt_mut(stream)?.stop_sender();
            state.in_use -= released.len();
            grants = released
                .into_iter()
                .filter_map(|demand| state.release_grant(stream, demand.sequence))
                .collect::<Vec<_>>();
            state.demand.retain(|candidate| *candidate != stream);
            state.queued.remove(&stream);
            state.waiting.remove(&stream);
            let observation = state.observation(stream)?;
            if observation.facts != before {
                changes.push(observation);
            }
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
        }
        drop(grants);
        self.core.finish_transition(&self.instance, changes);
        self.facts(stream)
    }

    /// `close` is authored by the consuming input. This operation does not infer
    /// Consumed from queue deletion or Task status. It removes the directory
    /// entry only after closing every stream, while leases pin real decode work.
    pub fn retire_with<Detached>(
        &self,
        closes: &[(ExchangeStreamIdentity, ExchangeUnitCloseDisposition)],
        clear_queue: impl FnOnce() -> Detached,
    ) -> Result<(), ExchangeSlotError> {
        self.retire_receivers(Some(closes), clear_queue)
    }

    pub fn retire_failed_with<Detached>(
        &self,
        clear_queue: impl FnOnce() -> Detached,
    ) -> Result<(), ExchangeSlotError> {
        self.retire_receivers(None, clear_queue)
    }

    fn retire_receivers<Detached>(
        &self,
        closes: Option<&[(ExchangeStreamIdentity, ExchangeUnitCloseDisposition)]>,
        clear_queue: impl FnOnce() -> Detached,
    ) -> Result<(), ExchangeSlotError> {
        let mut changes = Vec::new();
        let grants;
        let retired;
        let detached;
        let release;
        {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            if let Some(closes) = closes {
                let close_map: BTreeMap<_, _> = closes.iter().copied().collect();
                if closes.len() != state.streams.len()
                    || close_map.len() != closes.len()
                    || close_map.keys().ne(state.streams.keys())
                {
                    return Err(ExchangeSlotError::InvalidCloseSet);
                }
                // Prevalidate every close so one invalid stream cannot commit a prefix.
                for (stream, disposition) in &close_map {
                    let receipt = &state.streams[stream];
                    if let Some(previous) = receipt.facts().receiver_closed {
                        if previous != *disposition {
                            return Err(ExchangeReceiptError::CloseConflict.into());
                        }
                    } else if let ExchangeUnitCloseDisposition::Consumed { final_sequence } =
                        disposition
                        && (receipt.observed_end() != Some(*final_sequence)
                            || receipt.handed_off_through() != final_sequence.get())
                    {
                        return Err(ExchangeReceiptError::InputNotConsumed.into());
                    }
                }
                if state.closed {
                    return Ok(());
                }
                for (stream, disposition) in close_map {
                    let before = state.observation(stream)?.facts;
                    let released = state
                        .receipt_mut(stream)?
                        .close_receiver(disposition)?
                        .len();
                    state.in_use -= released;
                    let observation = state.observation(stream)?;
                    if observation.facts != before {
                        changes.push(observation);
                    }
                }
            } else {
                if state.closed {
                    return Ok(());
                }
                let released: usize = state
                    .streams
                    .values_mut()
                    .map(|receipt| receipt.fail_receiver().len())
                    .sum();
                state.in_use -= released;
            }
            // The first retire owns final-fact handoff and directory removal.
            state.closed = true;
            state.demand.clear();
            state.queued.clear();
            state.waiting.clear();
            grants = std::mem::take(&mut state.grants);
            state.unfunded = None;
            state.outstanding = 0;
            detached = clear_queue();
            retired = state.take_finished_replay_storages();
            release = self.begin_backing_retirement(
                retired
                    .iter()
                    .any(PreparedReplayStorage::has_charged_backing),
            );
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
        }
        // The detached owner exits before grant scheduling or callbacks.
        drop(detached);
        drop(grants);
        drop(retired);
        drop(release);
        // Hand off the final cumulative close facts before removing this
        // authoritative entry. The listener keeps values, never retired keys.
        self.core.finish_transition(&self.instance, changes);
        {
            let mut directory = self
                .core
                .directory
                .lock()
                .expect("exchange slot directory lock");
            if directory
                .get(&self.key())
                .is_some_and(|instance| Arc::ptr_eq(instance, &self.instance))
            {
                directory.remove(&self.key());
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "Admission transfers the original custody obligation by value without an allocation on the receive path."
)]
pub enum ExchangeSlotAdmission {
    Prepare(ExchangeCustodySlotObligation),
    Observed(ExchangeUnitReceipt),
}

/// The exact instance and stream are private, so a pure token from stream A
/// cannot accidentally complete stream B. The lease also survives directory
/// removal and returns a decoding slot when its actual work owner exits.
pub struct ExchangeCustodySlotObligation {
    core: Arc<RegistryCore>,
    instance: Arc<SlotInstance>,
    stream: ExchangeStreamIdentity,
    token: Option<ExchangeCustodyObligation>,
    funding: Option<GrantFunding>,
}

impl fmt::Debug for ExchangeCustodySlotObligation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExchangeCustodySlotObligation")
            .field("stream", &self.stream)
            .field("sequence", &self.sequence())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeSlotCustodyResult {
    pub disposition: ExchangeCustodyCommit,
    pub receipt: ExchangeUnitReceipt,
}

impl ExchangeCustodySlotObligation {
    pub(super) fn take_funding(&mut self) -> Option<GrantFunding> {
        self.funding.take()
    }

    pub const fn stream(&self) -> ExchangeStreamIdentity {
        self.stream
    }
    pub fn sequence(&self) -> ExchangeUnitSequence {
        self.token
            .as_ref()
            .expect("a live decode lease owns its token")
            .sequence()
    }

    /// Called after decoding actually returns; commit_queue only mutates the
    /// composing queue in this same instance critical section.
    pub fn finish_with<R>(
        self,
        commit_queue: impl FnOnce(ExchangeSlotCustodyResult) -> R,
    ) -> Result<R, ExchangeSlotError> {
        self.finish_publication(|| Ok(()), commit_queue)
    }

    /// Verify the original token and retirement before entering Work. The
    /// success callback moves a prepared unit into the preallocated queue.
    pub(super) fn finish_publication<R>(
        mut self,
        authorize: impl FnOnce() -> Result<(), WorkPublicationError>,
        commit_queue: impl FnOnce(ExchangeSlotCustodyResult) -> R,
    ) -> Result<R, ExchangeSlotError> {
        let mut changes = Vec::new();
        let retired;
        let result = {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            let before = state.observation(self.stream)?.facts;
            let token = self.token.as_ref().expect("a decode lease completes once");
            let eligibility = state.receipt_mut(self.stream)?.validate_custody(token)?;
            let refusal = if eligibility == ExchangeCustodyCommit::Committed {
                state
                    .publication_refusal
                    .clone()
                    .or_else(|| authorize().err().map(ExchangePublicationRefusal::from))
            } else {
                None
            };
            let token = self
                .token
                .take()
                .expect("the validated lease owns its token");
            let sequence = token.sequence();
            let result = if let Some(refusal) = refusal {
                // Seal every sender before this lease frees its real position.
                state.seal_work_publication(refusal.clone());
                state
                    .receipt_mut(self.stream)?
                    .reject_custody(token)
                    .expect("the validated token remained live under the instance lock");
                state.in_use -= 1;
                assert!(state.release_grant(self.stream, sequence).is_none());
                Err(ExchangeSlotError::Publication(refusal))
            } else {
                let disposition = state
                    .receipt_mut(self.stream)?
                    .commit_custody(token)
                    .expect("the validated token remained live under the instance lock");
                let observation = state.observation(self.stream)?;
                let result = commit_queue(ExchangeSlotCustodyResult {
                    disposition,
                    receipt: ExchangeUnitReceipt {
                        verdict: ExchangeAdmissionVerdict::Applied,
                        facts: observation.facts,
                    },
                });
                if disposition == ExchangeCustodyCommit::Discarded {
                    state.in_use -= 1;
                }
                Ok(result)
            };
            let observation = state.observation(self.stream)?;
            if observation.facts != before {
                changes.push(observation);
            }
            retired = state.take_finished_replay_storage(self.stream);
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
            result
        };
        let release = self.instance.begin_backing_retirement(
            &self.core,
            retired
                .as_ref()
                .is_some_and(PreparedReplayStorage::has_charged_backing),
        );
        drop(retired);
        drop(release);
        self.core.finish_transition(&self.instance, changes);
        result
    }

    /// Failed decoding reports its originating failure through its composing
    /// work owner; abandoning this lease only returns actual resource ownership.
    pub fn abandon(self) {
        drop(self);
    }
}

impl Drop for ExchangeCustodySlotObligation {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut changes = Vec::new();
        let retired;
        {
            let mut state = self
                .instance
                .state
                .lock()
                .expect("exchange slot instance lock");
            let before = state
                .observation(self.stream)
                .expect("the stream is pinned")
                .facts;
            let abandoned = state
                .receipt_mut(self.stream)
                .expect("a custody obligation pins its frozen stream")
                .abandon_custody(token)
                .expect("the obligation owns its unique custody claim");
            let grant = state.release_grant(self.stream, abandoned.sequence);
            assert!(
                grant.is_none(),
                "the original custody obligation owns its funding"
            );
            state.in_use -= 1;
            let observation = state
                .observation(self.stream)
                .expect("the stream is pinned");
            if observation.facts != before {
                changes.push(observation);
            }
            retired = state.take_finished_replay_storage(self.stream);
            self.core
                .settle_instance(&self.instance, &mut state, &mut changes);
        }
        let release = self.instance.begin_backing_retirement(
            &self.core,
            retired
                .as_ref()
                .is_some_and(PreparedReplayStorage::has_charged_backing),
        );
        drop(retired);
        drop(release);
        self.core.finish_transition(&self.instance, changes);
    }
}

#[cfg(test)]
mod tests;
