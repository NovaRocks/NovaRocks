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

//! Retained wire custody and driver-side ordered input publication.

// Design: ADR-0306 (docs/adr/ADR-0306-exchange-consumers-publish-ordered-input-prefixes.md)

use super::*;
use crate::runtime::exchange_slots::{
    ExchangeSlotAdmission, ExchangeSlotError, ExchangeSlotInstance, ExchangeSlotRegistration,
};
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::io::exchange_receiver::ExchangeReceiverKey;
use crate::runtime::task::io::exchange_unit::{
    ExchangeDemandEntry, ExchangeDemandOperation, ExchangeStreamObservation, ExchangeUnitReceipt,
    ExchangeUnitReceiverFrame, ExchangeUnitStateListener,
};
use novarocks_arrow_batch_codec::FLAT_VIEW_FUNDING_PREFIX_BYTES;
use novarocks_execution_contract::ordered_retained_stream::exchange::{
    ExchangeCustodyCommit, ExchangeStreamFacts, ExchangeUnitItem, ExchangeUnitSequence,
};
use novarocks_memory::{Account, CapacityError, WorkPublicationError, lane::LaneShards};
use novarocks_memory_failure::WorkPublicationFailure;

#[derive(Clone)]
pub(super) struct UnitReceiverOwner {
    pub(super) slots: ExchangeSlotInstance,
    control: Arc<RuntimeErrorState>,
    streams: Vec<ExchangeStreamIdentity>,
    observation: Option<LaneShards>,
    delivery: Option<Account>,
    expected: ExpectedReceiverSchema,
    eof_failure: Arc<std::sync::OnceLock<crate::runtime::task::ExecutionFailure>>,
}

struct ReceiverMemory {
    observation: Option<LaneShards>,
    delivery: Option<Account>,
    binding: Option<QueryMemoryBinding>,
}

#[cfg(test)]
type EndProjectionPause = Box<dyn FnOnce(&Receiver, ExchangeUnitReceipt) + Send>;

#[derive(Default)]
pub(super) struct UnitQueue {
    entries: Vec<Option<QueuedUnit>>,
    vacant: Vec<usize>,
    pending: Vec<((ExchangeStreamIdentity, u64), usize)>,
    ready: VecDeque<ExchangeStreamIdentity>,
    active_streams: usize,
    streams: HashMap<ExchangeStreamIdentity, UnitProgress>,
    finished_senders: usize,
    local_eof: Option<Result<(), CapacityError>>,
    #[cfg(test)]
    before_end_projection: Option<EndProjectionPause>,
    #[cfg(test)]
    before_work_refusal: Option<Box<dyn FnOnce() + Send>>,
}

struct QueuedUnit {
    stream: ExchangeStreamIdentity,
    sequence: ExchangeUnitSequence,
    payload: online_unit::RetainedExchangeUnit,
    funding: Option<online_unit::ExchangeConstructionFunding>,
    construction_probe_generation: Option<u64>,
    construction_probe_active: bool,
}

#[derive(Clone, Copy)]
struct ReadyPrefix {
    index: usize,
    stream: ExchangeStreamIdentity,
    sequence: ExchangeUnitSequence,
    position: usize,
}

enum PrefixSelection {
    Claim(ReadyPrefix),
    Probe(ReadyPrefix),
}

// Unique permission to request additional Work for the exact queued Unit.
struct ConstructionProbeObligation<'a> {
    receiver: &'a Receiver,
    prefix: ReadyPrefix,
    interrupted: bool,
}

impl Drop for ConstructionProbeObligation<'_> {
    fn drop(&mut self) {
        let mut st = self.receiver.mu.lock().expect("exchange receiver lock");
        let key = (self.prefix.stream, self.prefix.sequence.get());
        let Ok(position) = st.units.pending.binary_search_by_key(&key, |(key, _)| *key) else {
            return;
        };
        let slot = st.units.pending[position].1;
        let unit = st.units.entries[slot]
            .as_mut()
            .expect("the queued Unit owns its backing");
        assert!(unit.construction_probe_active);
        unit.construction_probe_active = false;
        let interrupted = self.interrupted || std::thread::panicking();
        if interrupted {
            unit.construction_probe_generation = None;
        }
        drop(st);
        if interrupted {
            self.receiver.observable.defer_notify().arm();
        }
    }
}

#[derive(Default)]
struct UnitProgress {
    enqueued: u64,
    claimed: u64,
    delivered: u64,
    funding_observed_through: u64,
    consumer: Option<u64>,
    end: Option<ExchangeUnitSequence>,
    finished: bool,
    ready: bool,
}

impl UnitQueue {
    fn next_funding_observation(
        &mut self,
        stream: ExchangeStreamIdentity,
        through: u64,
        prefix: &mut [u8; FLAT_VIEW_FUNDING_PREFIX_BYTES],
    ) -> Option<(
        Option<online_unit::ExchangeConstructionRefinement>,
        usize,
        usize,
    )> {
        let progress = self.streams.get_mut(&stream)?;
        let sequence = progress
            .claimed
            .max(progress.funding_observed_through)
            .checked_add(1)?;
        if sequence > through {
            return None;
        }
        progress.funding_observed_through = sequence;
        let position = self
            .pending
            .binary_search_by_key(&(stream, sequence), |(key, _)| *key)
            .expect("the unclaimed contiguous prefix owns a queued Unit");
        let unit = self.entries[self.pending[position].1]
            .as_ref()
            .expect("the queued Unit owns its original backing");
        let refinement = unit
            .funding
            .as_ref()
            .and_then(online_unit::ExchangeConstructionFunding::refinement);
        let wire = unit.payload.as_slice();
        let len = wire.len().min(prefix.len());
        if refinement.is_some() {
            prefix[..len].copy_from_slice(&wire[..len]);
        }
        Some((refinement, len, wire.len()))
    }

    fn try_new(
        streams: &[ExchangeStreamIdentity],
        max_slots: usize,
    ) -> Result<Self, ExchangeFailure> {
        let mut queue = Self::default();
        let reserve_failure = super::failure::allocation;
        queue
            .entries
            .try_reserve_exact(max_slots)
            .map_err(reserve_failure)?;
        queue
            .vacant
            .try_reserve_exact(max_slots)
            .map_err(reserve_failure)?;
        queue
            .pending
            .try_reserve_exact(max_slots)
            .map_err(reserve_failure)?;
        queue
            .ready
            .try_reserve_exact(streams.len())
            .map_err(reserve_failure)?;
        queue
            .streams
            .try_reserve(streams.len())
            .map_err(reserve_failure)?;
        queue.entries.resize_with(max_slots, || None);
        queue.vacant.extend(0..max_slots);
        queue.streams.extend(
            streams
                .iter()
                .map(|stream| (*stream, UnitProgress::default())),
        );
        Ok(queue)
    }

    pub(super) fn finished_senders(&self) -> usize {
        self.finished_senders
    }

    pub(super) fn exhausted(&self, expected: usize) -> bool {
        self.finished_senders >= expected && self.pending.is_empty() && self.active_streams == 0
    }

    pub(super) fn queued_units(&self) -> usize {
        self.pending.len()
    }

    fn observe_end(&mut self, stream: ExchangeStreamIdentity, end: ExchangeUnitSequence) {
        // A close may already have moved the entire queue to its cleanup owner.
        if let Some(progress) = self.streams.get_mut(&stream) {
            progress.end = Some(end);
        }
    }

    fn enqueue(&mut self, unit: QueuedUnit) {
        let slot = self
            .vacant
            .pop()
            .expect("custody owns a preallocated position");
        let key = (unit.stream, unit.sequence.get());
        self.entries[slot] = Some(unit);
        let position = self
            .pending
            .binary_search_by_key(&key, |(key, _)| *key)
            .expect_err("only the unique custody transaction can enter its slot");
        self.pending.insert(position, (key, slot));
    }

    fn expose_prefix(
        &mut self,
        stream: ExchangeStreamIdentity,
        facts: ExchangeStreamFacts,
    ) -> bool {
        let Some(progress) = self.streams.get_mut(&stream) else {
            return false;
        };
        let before = (progress.enqueued, progress.finished);
        while let Some(next) = progress.enqueued.checked_add(1) {
            if next > facts.custody_through
                || self
                    .pending
                    .binary_search_by_key(&(stream, next), |(key, _)| *key)
                    .is_err()
            {
                break;
            }
            progress.enqueued = next;
        }
        if let Some(end) = progress.end
            && end.get() <= facts.custody_through
            && !progress.finished
        {
            progress.finished = true;
            self.finished_senders += 1;
        }
        if !progress.ready && progress.claimed < progress.enqueued {
            self.ready.push_back(stream);
            progress.ready = true;
        }
        before != (progress.enqueued, progress.finished)
    }

    fn ready_prefixes(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
    ) -> impl Iterator<Item = ReadyPrefix> + '_ {
        self.ready
            .iter()
            .enumerate()
            .filter_map(move |(index, &stream)| {
                let progress = &self.streams[&stream];
                if progress.consumer.is_some_and(|owner| owner != consumer)
                    || source.is_some_and(|source| source != stream.source())
                {
                    return None;
                }
                let sequence = ExchangeUnitSequence::try_new(progress.claimed + 1)
                    .expect("a ready stream has a representable next sequence");
                let position = self
                    .pending
                    .binary_search_by_key(&(stream, sequence.get()), |(key, _)| *key)
                    .expect("a ready stream owns an enqueued position");
                Some(ReadyPrefix {
                    index,
                    stream,
                    sequence,
                    position,
                })
            })
    }

    fn queued(&self, prefix: ReadyPrefix) -> &QueuedUnit {
        self.entries[self.pending[prefix.position].1]
            .as_ref()
            .expect("the ready prefix owns an original Unit")
    }

    fn select(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
        slots: &ExchangeSlotInstance,
        observable: &Arc<Observable>,
        generation: u64,
    ) -> Option<PrefixSelection> {
        self.ready_prefixes(consumer, source).find_map(|prefix| {
            let unit = self.queued(prefix);
            if unit.construction_probe_active {
                return None;
            }
            if !slots.wait_for_backing_retirement(observable, || unit.funding.is_none()) {
                return Some(PrefixSelection::Claim(prefix));
            }
            (unit.construction_probe_generation != Some(generation))
                .then_some(PrefixSelection::Probe(prefix))
        })
    }

    pub(super) fn has_ready(
        &self,
        consumer: u64,
        slots: &ExchangeSlotInstance,
        observable: &Arc<Observable>,
    ) -> bool {
        self.select(consumer, None, slots, observable, observable.generation())
            .is_some()
    }

    fn has_charged_backing(&self) -> bool {
        self.entries
            .iter()
            .flatten()
            .any(|unit| unit.payload.has_charged_backing())
    }

    fn claim(&mut self, prefix: ReadyPrefix, consumer: u64) -> QueuedUnit {
        let (_, slot) = self.pending.remove(prefix.position);
        self.vacant.push(slot);
        let progress = self
            .streams
            .get_mut(&prefix.stream)
            .expect("the stream roster is frozen");
        if progress.consumer.replace(consumer).is_none() {
            self.active_streams += 1;
        }
        progress.claimed = prefix.sequence.get();
        if progress.claimed == progress.enqueued {
            self.ready.remove(prefix.index);
            progress.ready = false;
        }
        self.entries[slot]
            .take()
            .expect("the claim owns this backing")
    }

    fn handoff(
        &mut self,
        consumer: u64,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
    ) {
        for &(stream, sequence) in through {
            let progress = self
                .streams
                .get_mut(&stream)
                .expect("the stream roster is frozen");
            assert_eq!(progress.consumer, Some(consumer));
            assert!(progress.delivered < sequence.get() && sequence.get() <= progress.claimed);
            progress.delivered = sequence.get();
            if progress.delivered == progress.claimed {
                progress.consumer = None;
                self.active_streams -= 1;
            }
        }
    }
}

fn receiver_key(key: ExchangeKey) -> ExchangeReceiverKey {
    ExchangeReceiverKey {
        task_key: UniqueId::new(key.task_key_hi, key.task_key_lo),
        node_id: key.node_id,
    }
}

fn publication_failure(error: impl Into<WorkPublicationError>) -> ExchangeFailure {
    ExchangeFailure::Execution(crate::runtime::task::ExecutionFailure::from_domain(
        WorkPublicationFailure(error.into()),
    ))
}

fn slot_failure(error: ExchangeSlotError) -> ExchangeFailure {
    match error {
        ExchangeSlotError::Publication(refusal) => ExchangeFailure::Execution(
            crate::runtime::task::ExecutionFailure::from_domain(refusal.into_failure()),
        ),
        other => ExchangeFailure::from(other),
    }
}

impl UnitReceiverOwner {
    pub(super) fn report_failure(&self, error: ExchangeFailure) {
        self.control.set_error(error.into_execution());
    }
}

impl Receiver {
    #[cfg(novarocks_dev_controls)]
    fn observe_unit(
        &self,
        event: &str,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
        details: impl FnOnce() -> String,
    ) {
        // Observers may synchronize a bounded test. Never invoke one while
        // holding the queue or slot lock needed by an independent replay.
        let observer = self
            .mu
            .lock()
            .expect("exchange receiver lock")
            .test_observer
            .clone();
        let destination = stream.destination();
        let execution = destination.query_execution_id();
        emit_exchange_snapshot_marker(observer.as_deref(), || {
            format!(
                "event={event} execution_id={}:{}:{} sequence={} source_task_key={} sender_ordinal={} destination_task_key={} destination_stage={} destination_task={} node_id={}{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                sequence.get(),
                stream.source().task_key(),
                stream.source().sender_ordinal(),
                stream.destination_task_key(),
                destination.stage_id().get(),
                destination.task_id().get(),
                stream.destination_node().get(),
                details(),
            )
        });
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_consumer_work_refusal(
        &self,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
        account: &Account,
        error: &CapacityError,
    ) {
        let CapacityError::QueryLimit(refusal) = error else {
            return;
        };
        let observer = self
            .mu
            .lock()
            .expect("exchange receiver lock")
            .test_observer
            .clone();
        let task = stream.destination();
        let execution = task.query_execution_id();
        let event = novarocks_failpoint::observation_marker::EXCHANGE_WORK_PUBLISH_REFUSED;
        emit_exchange_snapshot_marker(observer.as_deref(), || {
            format!(
                "event={event} execution_id={}:{}:{} destination_stage={} destination_task={} node_id={} sender_task_key={} sequence={} work_account={} work_limit={} work_committed={}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                task.stage_id().get(),
                task.task_id().get(),
                stream.destination_node().get(),
                stream.source().task_key(),
                sequence.get(),
                account.id().get(),
                refusal.limit,
                refusal.committed,
            )
        });
    }

    pub(super) fn unit_owner(&self) -> Option<UnitReceiverOwner> {
        self.unit_owner
            .lock()
            .expect("exchange unit owner lock")
            .clone()
    }
    pub(super) fn retire_units(&self, failed: bool) -> Result<(), ExchangeFailure> {
        let owner = self.unit_owner();
        let Some(owner) = owner else {
            return Ok(());
        };
        let clear_queue = || {
            let mut st = self.mu.lock().expect("exchange receiver lock");
            st.canceled = true;
            let units = std::mem::take(&mut st.units);
            let retiring = owner
                .slots
                .begin_backing_retirement(units.has_charged_backing());
            // Fields destruct in tuple order, with their original settlement
            // completed before the independent retirement notifies anyone.
            (std::mem::take(&mut st.chunks), units, retiring)
        };
        if failed {
            owner
                .slots
                .retire_failed_with(clear_queue)
                .map_err(ExchangeFailure::from)?;
            self.observable.defer_notify().arm();
            return Ok(());
        }
        let closes = owner
            .streams
            .iter()
            .map(|stream| {
                let snapshot = owner
                    .slots
                    .stream_snapshot(*stream)
                    .map_err(ExchangeFailure::from)?;
                let close = match snapshot.observed_end {
                    Some(end) if snapshot.handed_off_through == end.get() => {
                        ExchangeCloseDisposition::Consumed {
                            final_sequence: end,
                        }
                    }
                    _ => ExchangeCloseDisposition::Withdrawn,
                };
                Ok((*stream, close))
            })
            .collect::<Result<Vec<_>, ExchangeFailure>>()?;
        owner
            .slots
            .retire_with(&closes, clear_queue)
            .map_err(ExchangeFailure::from)?;
        #[cfg(novarocks_dev_controls)]
        {
            let observer = self
                .mu
                .lock()
                .expect("exchange receiver lock")
                .test_observer
                .clone();
            for (stream, disposition) in &closes {
                if let ExchangeCloseDisposition::Consumed { final_sequence } = disposition {
                    let source = stream.source().task();
                    let destination = stream.destination();
                    let execution = destination.query_execution_id();
                    emit_exchange_snapshot_marker(observer.as_deref(), || {
                        format!(
                            "event=receiver_consumed execution_id={}:{}:{} source={} source_stage={} source_task={} destination={} destination_stage={} destination_task={} node_id={} sender_ordinal={} sequence={}",
                            execution.query_id().high(),
                            execution.query_id().low(),
                            execution.attempt_id().get(),
                            source.backend_process_id(),
                            source.stage_id().get(),
                            source.task_id().get(),
                            destination.backend_process_id(),
                            destination.stage_id().get(),
                            destination.task_id().get(),
                            stream.destination_node().get(),
                            stream.source().sender_ordinal(),
                            final_sequence.get(),
                        )
                    });
                }
            }
        }
        self.observable.defer_notify().arm();
        Ok(())
    }
}

impl ExecutionExchangeRegistry {
    /// The host supplies the exact frozen roster before Installed allows any
    /// production request. Count-only registration never grants admission.
    pub fn bind_unit_receiver(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<LaneShards>,
    ) -> Result<(), ExchangeFailure> {
        self.bind_unit_receiver_with_work(
            key,
            streams,
            control,
            grantable_unit_bytes,
            observation,
            None,
        )
    }

    pub(crate) fn bind_unit_receiver_with_memory(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        memory: QueryMemoryBinding,
    ) -> Result<(), ExchangeFailure> {
        self.bind_unit_receiver_impl(
            key,
            streams,
            control,
            grantable_unit_bytes,
            ReceiverMemory {
                observation: Some(memory.observation().clone()),
                delivery: memory.delivery_account().cloned(),
                binding: Some(memory),
            },
        )
    }

    fn bind_unit_receiver_with_work(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<LaneShards>,
        delivery: Option<Account>,
    ) -> Result<(), ExchangeFailure> {
        self.bind_unit_receiver_impl(
            key,
            streams,
            control,
            grantable_unit_bytes,
            ReceiverMemory {
                observation,
                delivery,
                binding: None,
            },
        )
    }

    fn bind_unit_receiver_impl(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        memory: ReceiverMemory,
    ) -> Result<(), ExchangeFailure> {
        let ReceiverMemory {
            observation,
            delivery,
            binding: memory,
        } = memory;
        let receiver = self
            .receivers
            .lock()
            .expect("exchange lock")
            .get(&key)
            .cloned()
            .ok_or_else(|| {
                exchange_contract("exchange unit binding requires its registered queue")
            })?;
        let task = streams
            .first()
            .ok_or_else(|| exchange_contract("exchange unit roster is empty"))?
            .destination();
        if control
            .task_identity()
            .is_some_and(|identity| identity != task)
        {
            return Err(exchange_contract(
                "exchange decode control names another Task",
            ));
        }
        let mut binding = receiver
            .unit_owner
            .lock()
            .expect("exchange unit owner lock");
        if binding.is_some() {
            return Err(exchange_contract(
                "exchange unit owner is already installed",
            ));
        }
        let expected = {
            let st = receiver.mu.lock().expect("exchange receiver lock");
            if st.canceled || st.expected_senders != streams.len() || !st.chunks.is_empty() {
                return Err(exchange_contract(
                    "exchange unit roster differs from its registered queue",
                ));
            }
            st.expected.clone().ok_or_else(|| {
                exchange_contract("exchange unit roster has no frozen receiver recipe")
            })?
        };
        let prepare = || UnitQueue::try_new(&streams, self.unit_slots.instance_max_slots());
        let queue = if let Some(account) = &delivery {
            let queue = account
                .run_work_scope(prepare)
                .map_err(publication_failure)??;
            account
                .check_work_publication()
                .map_err(publication_failure)?;
            queue
        } else {
            prepare()?
        };
        let register = || {
            self.unit_slots.register(ExchangeSlotRegistration {
                task,
                task_key: UniqueId::new(key.task_key_hi, key.task_key_lo),
                node: novarocks_execution_contract::FragmentNodeId::new(key.node_id),
                streams: streams.clone(),
                grantable_unit_bytes,
            })
        };
        let slots = match &delivery {
            Some(account) => account
                .run_work_scope(register)
                .map_err(publication_failure)?,
            None => register(),
        }
        .map_err(ExchangeFailure::from)?;
        if let Some(memory) = memory
            && memory.delivery_account().is_some()
        {
            slots.install_grant_policy(memory, Arc::clone(&expected.recipe), Arc::clone(&control));
        }
        receiver.mu.lock().expect("exchange receiver lock").units = queue;
        *binding = Some(UnitReceiverOwner {
            slots,
            control,
            streams,
            observation,
            delivery: delivery.clone(),
            expected,
            eof_failure: Arc::new(std::sync::OnceLock::new()),
        });
        drop(binding);
        if let Some(account) = delivery
            && let Err(refusal) = account.check_work_publication()
        {
            receiver.retire_units(true)?;
            return Err(publication_failure(refusal));
        }
        Ok(())
    }

    pub fn set_unit_state_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), ExchangeFailure> {
        self.unit_slots
            .set_listener(listener)
            .map_err(ExchangeFailure::from)
    }

    pub fn unit_sender_states(
        &self,
        sender: novarocks_types::BackendProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        self.unit_slots.sender_states(sender, after, limit)
    }

    pub fn register_unit_demand(
        &self,
        key: ExchangeKey,
        entry: ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, ExchangeFailure> {
        let slots = self
            .unit_slots
            .get(receiver_key(key))
            .ok_or_else(|| exchange_contract("exchange unit receiver is not installed"))?;
        let facts = match entry.operation {
            ExchangeDemandOperation::Register(demand) => {
                slots.register_demand_with(entry.stream, demand, || {
                    let receiver = self
                        .receivers
                        .lock()
                        .expect("exchange lock")
                        .get(&key)
                        .cloned();
                    if let Some(receiver) = receiver {
                        receiver.refine_custodied_funding(entry.stream);
                    }
                })
            }
            ExchangeDemandOperation::StopSender => slots.stop_sender(entry.stream),
        }
        .map_err(ExchangeFailure::from)?;
        Ok(ExchangeStreamObservation {
            stream: entry.stream,
            facts,
        })
    }

    pub fn receive_unit(
        &self,
        key: ExchangeKey,
        frame: ExchangeUnitReceiverFrame,
    ) -> Result<ExchangeUnitReceipt, ExchangeFailure> {
        self.receive_unit_with_storage(key, frame, online_unit::RetainedExchangeUnit::copy_from)
    }

    #[cfg(test)]
    fn receive_unit_observing_custody(
        &self,
        key: ExchangeKey,
        frame: ExchangeUnitReceiverFrame,
        observe: impl FnOnce(),
    ) -> Result<ExchangeUnitReceipt, ExchangeFailure> {
        self.receive_unit_with_storage(key, frame, |payload, funding| {
            observe();
            online_unit::RetainedExchangeUnit::copy_from(payload, funding)
        })
    }

    fn receive_unit_with_storage(
        &self,
        key: ExchangeKey,
        frame: ExchangeUnitReceiverFrame,
        prepare: impl FnOnce(
            &[u8],
            Option<online_unit::ExchangeWireFunding>,
        ) -> Result<online_unit::RetainedExchangeUnit, ExchangeFailure>,
    ) -> Result<ExchangeUnitReceipt, ExchangeFailure> {
        let stream = frame.stream;
        if stream.destination_task_key() != UniqueId::new(key.task_key_hi, key.task_key_lo)
            || stream.destination_node().get() != key.node_id
            || frame.sender_count == 0
            || stream.source().sender_ordinal() >= frame.sender_count
        {
            return Err(exchange_contract(
                "exchange unit differs from its exact frozen stream",
            ));
        }
        let receiver = self
            .receivers
            .lock()
            .expect("exchange lock")
            .get(&key)
            .cloned()
            .ok_or_else(|| exchange_contract("exchange receiver is not registered"))?;
        let owner = receiver
            .unit_owner()
            .ok_or_else(|| exchange_contract("exchange unit receiver is not installed"))?;
        if owner.streams.len() != frame.sender_count as usize {
            return Err(exchange_contract(
                "exchange sender count differs from its frozen receiver",
            ));
        }
        match frame.item {
            ExchangeUnitItem::Unit { demand, .. }
                if demand.wire_bytes != frame.payload.len() as u64 =>
            {
                return Err(exchange_contract(
                    "exchange unit length differs from its registered demand",
                ));
            }
            ExchangeUnitItem::End(_) if !frame.payload.is_empty() => {
                return Err(exchange_contract("exchange End cannot carry a payload"));
            }
            _ => {}
        }
        let admission = owner
            .slots
            .begin_work_admission(stream, frame.item, owner.delivery.as_ref())
            .map_err(slot_failure)?;
        let deliver = || receiver.deliver_admitted_unit(&owner, frame, admission, prepare);
        // Only the unique custody obligation can prepare retained backing.
        // Retries observe cumulative facts without constructing another copy.
        match &owner.observation {
            Some(observation) => observation.run(deliver),
            None => deliver(),
        }
    }
}

impl Receiver {
    fn refine_custodied_funding(&self, stream: ExchangeStreamIdentity) {
        let recipe = self
            .unit_owner
            .lock()
            .expect("exchange receiver owner lock")
            .as_ref()
            .and_then(|owner| {
                owner
                    .expected
                    .recipe
                    .proves_ordered_prefix()
                    .then(|| Arc::clone(&owner.expected.recipe))
            });
        let Some(recipe) = recipe else {
            return;
        };
        let through = self
            .mu
            .lock()
            .expect("exchange receiver lock")
            .units
            .streams
            .get(&stream)
            .map(|progress| progress.enqueued);
        let Some(through) = through else {
            return;
        };
        // Demand has no authority over Arrow content. A bounded snapshot of
        // already held bytes can release unnecessary funding without keeping
        // an alias to an input that another driver may claim or retire.
        let mut prefix = [0; FLAT_VIEW_FUNDING_PREFIX_BYTES];
        loop {
            let next = self
                .mu
                .lock()
                .expect("exchange receiver lock")
                .units
                .next_funding_observation(stream, through, &mut prefix);
            let Some((refinement, len, wire_bytes)) = next else {
                break;
            };
            if let Some(refinement) = refinement
                && let Some(peak) = recipe.aligned_view_peak(&prefix[..len], wire_bytes)
            {
                refinement.use_aligned_view(peak);
            }
        }
    }

    fn deliver_admitted_unit(
        &self,
        owner: &UnitReceiverOwner,
        frame: ExchangeUnitReceiverFrame,
        admission: ExchangeSlotAdmission,
        prepare: impl FnOnce(
            &[u8],
            Option<online_unit::ExchangeWireFunding>,
        ) -> Result<online_unit::RetainedExchangeUnit, ExchangeFailure>,
    ) -> Result<ExchangeUnitReceipt, ExchangeFailure> {
        let stream = frame.stream;
        #[cfg(test)]
        if matches!(frame.item, ExchangeUnitItem::End(_))
            && let ExchangeSlotAdmission::Observed(receipt) = &admission
        {
            let pause = self
                .mu
                .lock()
                .expect("exchange receiver lock")
                .units
                .before_end_projection
                .take();
            if let Some(pause) = pause {
                // The receiver-local test rendezvous owns no slot/queue lock.
                pause(self, *receipt);
            }
        }
        let observed_end = owner
            .slots
            .stream_snapshot(stream)
            .map_err(ExchangeFailure::from)?
            .observed_end;
        if let Some(end) = observed_end {
            self.mu
                .lock()
                .expect("exchange receiver lock")
                .units
                .observe_end(stream, end);
        }
        match admission {
            ExchangeSlotAdmission::Observed(receipt) => {
                // End is already visible in the queue before this fresh read.
                // A custody commit after this read also exposes the prefix.
                // Admission facts can predate both transitions.
                let facts = owner.slots.facts(stream).map_err(ExchangeFailure::from)?;
                let mut state = self.mu.lock().expect("exchange receiver lock");
                if matches!(frame.item, ExchangeUnitItem::End(_))
                    && receipt.verdict
                        == crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Applied
                {
                    state.recv_request_count = state.recv_request_count.saturating_add(1);
                }
                let progress = state.units.expose_prefix(stream, facts);
                drop(state);
                if progress {
                    self.observable.defer_notify().arm();
                }
                Ok(receipt)
            }
            ExchangeSlotAdmission::Prepare(mut lease) => {
                #[cfg(novarocks_dev_controls)]
                let preparing_at = Instant::now();
                let sequence = lease.sequence();
                let (wire, mut funding) = lease
                    .take_funding()
                    .map_or((None, None), |grant| (Some(grant.wire), grant.decode));
                let prepare = || prepare(&frame.payload, wire);
                let preparation = match owner.delivery.as_ref() {
                    Some(account) => account.run_work_scope(prepare),
                    None => Ok(prepare()),
                };
                let (mut payload, qualification) = match preparation {
                    Ok(Ok(payload)) => (Some(payload), Ok(())),
                    Ok(Err(error)) => {
                        let error = error.into_execution();
                        owner.control.set_error(error.clone());
                        lease.abandon();
                        self.observable.defer_notify().arm();
                        return Err(ExchangeFailure::Execution(error));
                    }
                    Err(error) => (None, Err(error)),
                };
                #[cfg(novarocks_dev_controls)]
                let mut work_refusal = None;
                #[cfg(novarocks_dev_controls)]
                let mut node_refusal = None;
                let mut committed = false;
                let mut progress = false;
                let receipt = lease
                    .finish_publication(
                        || {
                            let account = owner.delivery.as_ref();
                            #[cfg(novarocks_dev_controls)]
                            let scope_qualified = qualification.is_ok();
                            // The custody preparation scope and the final Work check
                            // qualify the same publication.
                            let publication = qualification.and_then(|()| {
                                account.map_or(Ok(()), |account| {
                                    account.check_work_publication().map_err(Into::into)
                                })
                            });
                            #[cfg(novarocks_dev_controls)]
                            if let (Some(account), Err(WorkPublicationError::Capacity(cause))) =
                                (account, &publication)
                            {
                                match cause {
                                    CapacityError::QueryLimit(refusal)
                                        if scope_qualified && refusal.requested == 0 =>
                                    {
                                        work_refusal =
                                            Some((account.id(), refusal.limit, refusal.committed));
                                    }
                                    CapacityError::NodeQueryLimit(refusal)
                                        if refusal.account == account.id() =>
                                    {
                                        node_refusal = Some((account.id(), *refusal));
                                    }
                                    _ => {}
                                }
                            }
                            publication
                        },
                        |result| {
                            if result.disposition != ExchangeCustodyCommit::Discarded {
                                committed = true;
                                let mut st = self.mu.lock().expect("exchange receiver lock");
                                let payload = payload.take().expect("authorized retained backing");
                                st.recv_request_count = st.recv_request_count.saturating_add(1);
                                let payload_bytes = frame.payload.len() as u64;
                                st.recv_payload_bytes = st
                                    .recv_payload_bytes
                                    .saturating_add(u128::from(payload_bytes));
                                if let Some(measurements) = owner.control.execution_measurements() {
                                    measurements.record_exchange_bytes(payload_bytes);
                                }
                                st.units.enqueue(QueuedUnit {
                                    stream,
                                    sequence,
                                    payload,
                                    funding: funding.take(),
                                    construction_probe_generation: None,
                                    construction_probe_active: false,
                                });
                                progress = st.units.expose_prefix(stream, result.receipt.facts);
                            }
                            result.receipt
                        },
                    )
                    .map_err(slot_failure);
                if let Err(ExchangeFailure::Execution(error)) = &receipt {
                    // The slot and receiver are both unlocked before the
                    // original Task accepts its first failure or frees data.
                    #[cfg(novarocks_dev_controls)]
                    if let Some((account, limit, committed)) = work_refusal {
                        let observer = self
                            .mu
                            .lock()
                            .expect("exchange receiver lock")
                            .test_observer
                            .clone();
                        let destination = stream.destination();
                        let execution = destination.query_execution_id();
                        emit_exchange_snapshot_marker(observer.as_deref(), || {
                            format!(
                                "event=unit_work_publish_refused execution_id={}:{}:{} destination_stage={} destination_task={} node_id={} sender_task_key={} sequence={} work_account={} work_limit={limit} work_committed={committed}",
                                execution.query_id().high(),
                                execution.query_id().low(),
                                execution.attempt_id().get(),
                                destination.stage_id().get(),
                                destination.task_id().get(),
                                stream.destination_node().get(),
                                stream.source().task_key(),
                                sequence.get(),
                                account.get(),
                            )
                        });
                    }
                    #[cfg(novarocks_dev_controls)]
                    if let Some((account, refusal)) = node_refusal {
                        let event = novarocks_failpoint::observation_marker::EXCHANGE_NODE_QUERY_PUBLISH_REFUSED;
                        let observer = self
                            .mu
                            .lock()
                            .expect("exchange receiver lock")
                            .test_observer
                            .clone();
                        let destination = stream.destination();
                        let execution = destination.query_execution_id();
                        emit_exchange_snapshot_marker(observer.as_deref(), || {
                            format!(
                                "event={event} execution_id={}:{}:{} destination_stage={} destination_task={} node_id={} sender_task_key={} sequence={} work_account={} node_query_limit={} node_query_committed={} requested={} required_growth={}",
                                execution.query_id().high(),
                                execution.query_id().low(),
                                execution.attempt_id().get(),
                                destination.stage_id().get(),
                                destination.task_id().get(),
                                stream.destination_node().get(),
                                stream.source().task_key(),
                                sequence.get(),
                                account.get(),
                                refusal.limit,
                                refusal.committed,
                                refusal.requested,
                                refusal.required_growth,
                            )
                        });
                    }
                    #[cfg(test)]
                    {
                        let pause = self
                            .mu
                            .lock()
                            .expect("exchange receiver lock")
                            .units
                            .before_work_refusal
                            .take();
                        if let Some(pause) = pause {
                            pause();
                        }
                    }
                    owner.control.set_error(error.clone());
                }
                if progress || receipt.is_err() {
                    self.observable.defer_notify().arm();
                }
                #[cfg(novarocks_dev_controls)]
                if committed {
                    self.observe_unit(
                        novarocks_failpoint::observation_marker::EXCHANGE_CUSTODY_COMMITTED,
                        stream,
                        sequence,
                        || {
                            format!(
                                " wire_bytes={} wire_copied_bytes={} prepare_and_commit_ns={}",
                                frame.payload.len(),
                                frame.payload.len(),
                                preparing_at.elapsed().as_nanos(),
                            )
                        },
                    );
                }
                receipt
            }
        }
    }
}

pub(crate) struct ExchangeInputUnit {
    pub(crate) stream: ExchangeStreamIdentity,
    pub(crate) sequence: ExchangeUnitSequence,
    pub(crate) chunk: Chunk,
    pub(crate) split: Option<online_unit::ExchangeSplitFunding>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The consumer takes the decoded Unit and its original funding by value without a heap allocation per Unit."
)]
pub(crate) enum ExchangeUnitPoll {
    Unit(ExchangeInputUnit),
    Finished(ExchangeRecvStats),
    Pending,
}

/// The driver holds this with the candidate until the execution edge accepts
/// the data. Dropping an unaccepted candidate never advances a stream.
#[must_use]
pub(crate) struct ExchangeHandoffObligation {
    receiver: Arc<Receiver>,
    slots: ExchangeSlotInstance,
    consumer: u64,
    through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    _through_backing: Option<novarocks_type_contract::ValueTypeStorageLifetime>,
    #[cfg(novarocks_dev_controls)]
    observe: Option<Box<dyn FnOnce() + Send>>,
}

impl std::fmt::Debug for ExchangeHandoffObligation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeHandoffObligation")
            .field("through", &self.through)
            .finish_non_exhaustive()
    }
}

impl ExchangeHandoffObligation {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_observation(mut self, observe: impl FnOnce() + Send + 'static) -> Self {
        self.observe = Some(Box::new(observe));
        self
    }

    pub(crate) fn publish(self) -> crate::runtime::task::ExecutionResult<()> {
        self.slots
            .publish_handoffs(&self.through, || {
                self.receiver
                    .mu
                    .lock()
                    .expect("exchange receiver lock")
                    .units
                    .handoff(self.consumer, &self.through);
            })
            .map_err(slot_failure)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observe) = self.observe {
            observe();
        }
        self.receiver.observable.defer_notify().arm();
        Ok(())
    }
}

struct ReceiverControl<'a>(&'a RuntimeErrorState);
impl novarocks_functions::KernelEvaluationControl for ReceiverControl<'_> {
    fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
        if self.0.is_stopped() {
            Err(novarocks_functions::KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn wait(&self, duration: Duration) -> Result<(), novarocks_functions::KernelFailure> {
        if self.0.wait_until_stopped(duration) {
            Err(novarocks_functions::KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
}

impl ExchangeReceiverPin {
    pub(crate) fn construction_factory(
        &self,
    ) -> Result<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>, ExchangeFailure>
    {
        self.receiver
            .mu
            .lock()
            .expect("exchange receiver lock")
            .expected
            .as_ref()
            .map(|expected| Arc::clone(&expected.creation_factory))
            .ok_or_else(|| exchange_contract("exchange source has no frozen construction factory"))
    }

    pub(crate) fn poll_unit(
        &self,
        expected_senders: usize,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<ExchangeUnitPoll, ExchangeFailure> {
        let owner = self.consumer_owner()?;
        self.poll_unit_with_owner(&owner, expected_senders, source, control)
    }

    pub(crate) fn poll_drained_unit_eof(
        &self,
        expected_senders: usize,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<Option<ExchangeRecvStats>, ExchangeFailure> {
        let owner = self.consumer_owner()?;
        if let Some(original) = owner.control.error() {
            return Err(ExchangeFailure::Execution(original));
        }
        control.checkpoint(0).map_err(|error| {
            ExchangeFailure::Execution(owner.control.error().unwrap_or_else(|| error.into()))
        })?;
        self.poll_unit_eof(&owner, expected_senders)
    }

    fn consumer_owner(&self) -> Result<UnitReceiverOwner, ExchangeFailure> {
        self.receiver.unit_owner().ok_or_else(|| {
            if self
                .receiver
                .mu
                .lock()
                .expect("exchange receiver lock")
                .canceled
            {
                exchange_stopped()
            } else {
                exchange_contract("exchange source has no installed Unit owner")
            }
        })
    }

    pub(crate) fn handoff(
        &self,
        through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    ) -> Result<ExchangeHandoffObligation, ExchangeFailure> {
        self.handoff_with_backing(through, None)
    }

    pub(crate) fn handoff_with_backing(
        &self,
        through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
        backing: Option<novarocks_type_contract::ValueTypeStorageLifetime>,
    ) -> Result<ExchangeHandoffObligation, ExchangeFailure> {
        Ok(ExchangeHandoffObligation {
            receiver: Arc::clone(&self.receiver),
            slots: self.consumer_owner()?.slots,
            consumer: self.consumer,
            through,
            _through_backing: backing,
            #[cfg(novarocks_dev_controls)]
            observe: None,
        })
    }

    fn poll_unit_with_owner(
        &self,
        owner: &UnitReceiverOwner,
        expected_senders: usize,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<ExchangeUnitPoll, ExchangeFailure> {
        if let Some(original) = owner.control.error() {
            return Err(ExchangeFailure::Execution(original));
        }
        let claimed = self.claim_unit(owner, source, control)?;
        let Some(QueuedUnit {
            stream,
            sequence,
            payload,
            funding,
            ..
        }) = claimed
        else {
            control.checkpoint(0).map_err(|error| {
                ExchangeFailure::Execution(owner.control.error().unwrap_or_else(|| error.into()))
            })?;
            return self
                .poll_unit_eof(owner, expected_senders)
                .map(|eof| eof.map_or(ExchangeUnitPoll::Pending, ExchangeUnitPoll::Finished));
        };

        let actual_decode = owner.slots.observe_decoder();
        #[cfg(novarocks_dev_controls)]
        self.receiver.observe_unit(
            novarocks_failpoint::observation_marker::EXCHANGE_DECODE_BEGIN,
            stream,
            sequence,
            || format!(" wire_bytes={}", payload.as_slice().len()),
        );
        let started = Instant::now();
        let retirement = payload
            .has_charged_backing()
            .then(|| owner.slots.backing_retirement_publisher())
            .flatten();
        let decode = || {
            online_unit::decode_retained(
                &owner.expected.recipe,
                &payload,
                &owner.expected.chunk_schema,
                owner.expected.creation_factory.as_ref(),
                control,
                funding,
                online_unit::DecoderWork {
                    ordinary: owner.delivery.as_ref(),
                    retirement: retirement.as_ref(),
                },
            )
        };
        let decoded = match &owner.delivery {
            Some(account) => account
                .run_work_scope(decode)
                .map_err(publication_failure)
                .and_then(|result| result),
            None => decode(),
        };
        let checked = decoded.and_then(|unit| {
            if let Some(account) = &owner.delivery {
                account
                    .check_work_publication()
                    .map_err(publication_failure)?;
            }
            Ok(unit)
        });
        let decode_ns = started.elapsed().as_nanos();
        let retiring = owner
            .slots
            .begin_backing_retirement(payload.refunds_work_on_release() && checked.is_ok());
        let refund = payload.release_wire();
        let checked = checked.and_then(|unit| {
            refund?;
            if let Some(split) = &unit.split {
                split.release_decode_stock();
            }
            Ok(unit)
        });
        drop(retiring);
        drop(actual_decode);
        #[cfg(novarocks_dev_controls)]
        self.receiver.observe_unit(
            novarocks_failpoint::observation_marker::EXCHANGE_DECODE_EXITED,
            stream,
            sequence,
            || match &checked {
                Ok(unit) => format!(
                    " rows={} decode_ns={decode_ns} codec_body_copied_bytes={}",
                    unit.chunk.len(),
                    unit.body_copied_bytes,
                ),
                Err(_) => format!(" decode_ns={decode_ns} outcome=failed"),
            },
        );
        let mut decoded = match checked {
            Ok(unit) => unit,
            Err(failure) => {
                #[cfg(novarocks_dev_controls)]
                if let Some(account) = &owner.delivery
                    && let Some(refusal) = account.work_terminal_failure()
                {
                    self.receiver
                        .observe_consumer_work_refusal(stream, sequence, account, &refusal);
                }
                let original = owner
                    .control
                    .error()
                    .unwrap_or_else(|| failure.into_execution());
                owner.control.set_error(original.clone());
                self.receiver.observable.defer_notify().arm();
                return Err(ExchangeFailure::Execution(original));
            }
        };
        let mut st = self.receiver.mu.lock().expect("exchange receiver lock");
        if st.canceled {
            return Err(exchange_stopped());
        }
        if owner.delivery.is_none()
            && let Some(tracker) = st.mem_tracker.clone()
        {
            drop(st);
            decoded.chunk.transfer_to(&tracker);
            st = self.receiver.mu.lock().expect("exchange receiver lock");
        }
        st.recv_deserialize_ns = st.recv_deserialize_ns.saturating_add(decode_ns);
        st.recv_chunks = st.recv_chunks.saturating_add(1);
        st.recv_rows = st.recv_rows.saturating_add(decoded.chunk.len() as u128);
        Ok(ExchangeUnitPoll::Unit(ExchangeInputUnit {
            stream,
            sequence,
            chunk: decoded.chunk,
            split: decoded.split,
        }))
    }

    fn claim_unit(
        &self,
        owner: &UnitReceiverOwner,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<Option<QueuedUnit>, ExchangeFailure> {
        let observable = &self.receiver.observable;
        let checkpoint = || {
            control.checkpoint(0).map_err(|error| {
                ExchangeFailure::Execution(owner.control.error().unwrap_or_else(|| error.into()))
            })
        };
        let mut prepared: Option<(
            online_unit::ExchangeConstructionFunding,
            ConstructionProbeObligation<'_>,
        )> = None;
        loop {
            let generation = observable.generation();
            let mut probe = None;
            let claimed = owner
                .slots
                .claim_with_queue(
                    || self.receiver.mu.lock().expect("exchange receiver lock"),
                    |st| {
                        if st.canceled {
                            return None;
                        }
                        let prefix = if let Some((_, prepared)) = &prepared {
                            if owner.control.is_stopped() {
                                return None;
                            }
                            // Still the exact prefix owned by the preparation,
                            // and still eligible after requesting Work credit.
                            st.units
                                .ready_prefixes(self.consumer, source)
                                .find(|prefix| {
                                    prefix.stream == prepared.prefix.stream
                                        && prefix.sequence == prepared.prefix.sequence
                                        && st.units.queued(*prefix).construction_probe_active
                                })?
                        } else {
                            match st.units.select(
                                self.consumer,
                                source,
                                &owner.slots,
                                observable,
                                generation,
                            )? {
                                PrefixSelection::Claim(prefix) => prefix,
                                PrefixSelection::Probe(prefix) => {
                                    let slot = st.units.pending[prefix.position].1;
                                    let unit = st.units.entries[slot]
                                        .as_mut()
                                        .expect("the ready prefix owns an original Unit");
                                    unit.construction_probe_generation = Some(generation);
                                    unit.construction_probe_active = true;
                                    let claim = ConstructionProbeObligation {
                                        receiver: &self.receiver,
                                        prefix,
                                        interrupted: false,
                                    };
                                    probe = Some((claim, unit.payload.as_slice().len() as u64));
                                    return None;
                                }
                            }
                        };
                        Some((prefix.stream, prefix.sequence, prefix))
                    },
                    |st, prefix| st.units.claim(prefix, self.consumer),
                )
                .map_err(slot_failure)?;
            if let Some(mut unit) = claimed {
                if let Some((funding, _probe)) = prepared {
                    unit.payload.bind_required_construction(&funding);
                    unit.funding = Some(funding);
                }
                return Ok(Some(unit));
            }
            if let Some((funding, mut stale)) = prepared.take() {
                drop(funding);
                stale.interrupted = true;
                drop(stale);
                checkpoint()?;
                continue;
            }
            let Some((mut probe, wire_bytes)) = probe else {
                return Ok(None);
            };
            // Selecting the head subscribed before this real Work request. A
            // refund concurrent with the request can still wake the driver.
            let request = checkpoint().and_then(|()| {
                let funding = owner.slots.prepare_required_construction(wire_bytes);
                checkpoint()?;
                Ok(funding)
            });
            match request {
                Ok(Some(funding)) => prepared = Some((funding, probe)),
                Ok(None) => drop(probe),
                Err(error) => {
                    probe.interrupted = true;
                    return Err(error);
                }
            }
        }
    }

    fn poll_unit_eof(
        &self,
        owner: &UnitReceiverOwner,
        expected_senders: usize,
    ) -> Result<Option<ExchangeRecvStats>, ExchangeFailure> {
        let mut st = self.receiver.mu.lock().expect("exchange receiver lock");
        if st.canceled {
            return Err(exchange_stopped());
        }
        if !st.chunks.is_empty()
            || !st
                .units
                .exhausted(st.expected_senders.max(expected_senders))
        {
            return Ok(None);
        }
        if let Some(work) = &owner.delivery {
            let first = st.units.local_eof.is_none();
            let decision = st
                .units
                .local_eof
                .get_or_insert_with(|| work.check_work_publication());
            if let Err(error) = decision {
                let error = error.clone();
                drop(st);
                let failure = owner
                    .eof_failure
                    .get_or_init(|| publication_failure(error).into_execution())
                    .clone();
                if first {
                    owner.control.set_error(failure.clone());
                }
                return Err(ExchangeFailure::Execution(failure));
            }
        }
        Ok(Some(ExchangeRecvStats {
            request_received: st.recv_request_count,
            bytes_received: st.recv_payload_bytes,
            deserialize_ns: st.recv_deserialize_ns,
            chunks_received: st.recv_chunks,
            rows_received: st.recv_rows,
        }))
    }

    pub(super) fn try_pop_unit(
        &self,
        expected_senders: usize,
    ) -> Result<Option<SourcedExchangePopResult>, ExchangeFailure> {
        let owner = self.consumer_owner()?;
        match self.poll_unit_with_owner(
            &owner,
            expected_senders,
            None,
            &ReceiverControl(&owner.control),
        )? {
            ExchangeUnitPoll::Unit(unit) => {
                if let Some(work) = &owner.delivery {
                    work.check_work_publication().map_err(publication_failure)?;
                }
                self.handoff(vec![(unit.stream, unit.sequence)])?
                    .publish()
                    .map_err(ExchangeFailure::Execution)?;
                Ok(Some(SourcedExchangePopResult::Chunk(
                    SourcedExchangeChunk {
                        source: Some(unit.stream.source()),
                        chunk: unit.chunk,
                    },
                )))
            }
            ExchangeUnitPoll::Finished(stats) => {
                Ok(Some(SourcedExchangePopResult::Finished(stats)))
            }
            ExchangeUnitPoll::Pending => Ok(None),
        }
    }

    pub(super) fn complete_unit_input(
        &self,
        owner: &UnitReceiverOwner,
    ) -> Result<(), ExchangeFailure> {
        let completed = owner
            .slots
            .complete_all_input_consumption_with(|| {
                let st = self.receiver.mu.lock().expect("exchange receiver lock");
                !st.canceled
                    && st.chunks.is_empty()
                    && st.units.exhausted(owner.streams.len())
                    && (owner.delivery.is_none() || matches!(st.units.local_eof, Some(Ok(()))))
            })
            .map_err(ExchangeFailure::from)?;
        if !completed {
            return Err(exchange_contract(
                "exchange input has not consumed its exact End prefix",
            ));
        }
        self.receiver.observable.defer_notify().arm();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::execution_runtime::ExchangeFlowLimits;
    use crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict;
    use crate::runtime::task_control::test_support::Owner;
    use arrow::array::Int32Array;
    use arrow::datatypes::Field;
    use novarocks_execution_contract::failure::FailureProjection;
    use novarocks_execution_contract::ordered_retained_stream::exchange::ExchangeUnitDemand;
    use novarocks_execution_contract::{TaskConclusionPort, TaskFailurePhase, TaskIdentity};
    use novarocks_types::{StageId, TaskId};
    use std::sync::Barrier;

    struct Fixture {
        registry: Arc<ExecutionExchangeRegistry>,
        key: ExchangeKey,
        stream: ExchangeStreamIdentity,
        schema: ChunkSchemaRef,
        task: Arc<Owner>,
    }

    impl Fixture {
        fn new(slots: usize) -> Self {
            Self::with_grantable(slots, 64 * 1024 * 1024)
        }

        fn with_grantable(slots: usize, grantable: u64) -> Self {
            let limits =
                ExchangeFlowLimits::try_new(
                    slots,
                    slots,
                    0,
                    2,
                    Duration::from_secs(30),
                    std::num::NonZeroUsize::new(
                        novarocks_execution_contract::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
                    )
                    .expect("unit bound"),
                )
                .unwrap();
            Self::with_registry(
                Arc::new(ExecutionExchangeRegistry::with_flow_limits(limits)),
                grantable,
                None,
            )
        }

        fn with_registry(
            registry: Arc<ExecutionExchangeRegistry>,
            grantable: u64,
            observation: Option<LaneShards>,
        ) -> Self {
            Self::with_work(registry, grantable, observation, None)
        }

        fn with_work(
            registry: Arc<ExecutionExchangeRegistry>,
            grantable: u64,
            observation: Option<LaneShards>,
            work: Option<Account>,
        ) -> Self {
            Self::with_task_and_work(
                registry,
                grantable,
                observation,
                Owner::new_measured(),
                work,
            )
        }

        fn with_task_and_work(
            registry: Arc<ExecutionExchangeRegistry>,
            grantable: u64,
            observation: Option<LaneShards>,
            task: Arc<Owner>,
            work: Option<Account>,
        ) -> Self {
            let destination = task.identity();
            let key = ExchangeKey {
                task_key_hi: destination.query_execution_id().query_id().high(),
                task_key_lo: 991,
                node_id: 7,
            };
            let source = TaskIdentity::new(
                destination.query_execution_id(),
                StageId::new(2).unwrap(),
                TaskId::new(2).unwrap(),
                destination.backend_process_id(),
            );
            let stream = ExchangeStreamIdentity::try_new(
                ExchangeSource::new(source, UniqueId::new(992, 1), 0),
                destination,
                UniqueId::new(key.task_key_hi, key.task_key_lo),
                novarocks_execution_contract::FragmentNodeId::new(7),
            )
            .unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
            let schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
                &schema,
                &[SlotId::new(1)],
            )
            .unwrap();
            let schema = super::super::tests::plain_declaration(&schema);
            registry
                .try_register_expected_chunk_schema_with_binding(
                    key,
                    1,
                    (schema.clone()).clone(),
                    schema.clone(),
                    ExchangeColumnBinding::Positional,
                    crate::runtime::task::exchange::test_receiver_creation_factory(),
                )
                .unwrap();
            registry
                .bind_unit_receiver_with_work(
                    key,
                    vec![stream],
                    Arc::new(RuntimeErrorState::for_task(Arc::new(
                        task.view(TaskFailurePhase::Execution),
                    ))),
                    grantable,
                    observation,
                    work,
                )
                .unwrap();
            Self {
                registry,
                key,
                stream,
                schema,
                task,
            }
        }

        fn frame(&self, n: u64, values: &[i32], end: bool) -> ExchangeUnitReceiverFrame {
            let chunk = Chunk::try_new_with_columns(
                self.schema.clone(),
                vec![Arc::new(Int32Array::from(values.to_vec()))],
            )
            .unwrap();
            let payload = Bytes::from(super::super::tests::online_unit(&[chunk], true).unwrap());
            self.unit_frame(n, payload, end)
        }

        fn unit_frame(&self, n: u64, payload: Bytes, end: bool) -> ExchangeUnitReceiverFrame {
            ExchangeUnitReceiverFrame {
                stream: self.stream,
                sender_count: 1,
                sender_id: 0,
                backend_number: 0,
                item: ExchangeUnitItem::Unit {
                    demand: ExchangeUnitDemand {
                        sequence: ExchangeUnitSequence::try_new(n).unwrap(),
                        wire_bytes: payload.len() as u64,
                    },
                    end_after_unit: end,
                },
                payload,
                next_demand: None,
            }
        }

        fn end(&self, n: u64) -> ExchangeUnitReceiverFrame {
            let mut frame = self.unit_frame(n, Bytes::new(), false);
            frame.item = ExchangeUnitItem::End(ExchangeUnitSequence::try_new(n).unwrap());
            frame
        }

        fn register(&self, frame: &ExchangeUnitReceiverFrame) -> ExchangeStreamObservation {
            let ExchangeUnitItem::Unit { demand, .. } = frame.item else {
                panic!("data unit");
            };
            self.registry
                .register_unit_demand(
                    self.key,
                    ExchangeDemandEntry {
                        stream: self.stream,
                        operation: ExchangeDemandOperation::Register(demand),
                    },
                )
                .unwrap()
        }

        fn receiver(&self) -> ExchangeReceiverPin {
            self.registry.get_receiver_pin(self.key, 1).unwrap()
        }

        fn values(&self, receiver: &ExchangeReceiverPin) -> Vec<i32> {
            let Some(ExchangePopResult::Chunk(chunk)) =
                receiver.consume_unit_for_fixture(1).unwrap()
            else {
                panic!("data chunk");
            };
            chunk
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        }
    }

    #[test]
    fn unique_custody_attributes_to_the_receiver_and_replay_does_not_recopy() {
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::ptr::NonNull;

        let runtime = crate::runtime::execution_runtime::test_execution_runtime();
        let create_owner = || {
            runtime
                .memory_authority()
                .create_account(
                    novarocks_memory::AccountKind::Work,
                    novarocks_memory::ExternalRef::NONE,
                )
                .unwrap()
        };
        let receiver_account = create_owner();
        let outside_account = create_owner();
        let receiver = receiver_account.create_lane_shards();
        let outside = outside_account.create_lane_shards();
        let f = Fixture::with_registry(
            runtime.exchange_registry(),
            64 * 1024 * 1024,
            Some(receiver.clone()),
        );
        let frame = f.frame(1, &[17, 19], false);
        f.register(&frame);

        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        let mut scratch = None;
        outside.run(|| {
            let new = f
                .registry
                .receive_unit_observing_custody(f.key, frame.clone(), || {
                    // SAFETY: this layout is valid; the same allocator releases it below.
                    scratch = Some(NonNull::new(unsafe { allocator.alloc(layout) }).unwrap());
                })
                .unwrap();
            assert_eq!(
                new.verdict,
                crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Applied
            );
        });
        let scratch = scratch.expect("the unique custody obligation ran preparation");
        let while_live = (
            receiver.snapshot().tagged_bytes,
            outside.snapshot().tagged_bytes,
        );
        outside.run(|| {
            // SAFETY: the unique original test block uses this allocator and layout.
            unsafe { allocator.dealloc(scratch.as_ptr(), layout) };
            let replay = f
                .registry
                .receive_unit_observing_custody(f.key, frame, || {
                    panic!("replay cannot decode the unit again")
                })
                .unwrap();
            assert_eq!(
                replay.verdict,
                crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Idempotent
            );
        });
        assert_eq!(
            while_live,
            ((layout.size() + ATTRIBUTION_TOKEN_BYTES) as i128, 0)
        );
        assert_eq!(receiver.snapshot().tagged_bytes, 0);
        assert_eq!(f.values(&f.receiver()), [17, 19]);
    }

    #[test]
    fn end_admitted_during_custody_finishes_real_source_without_a_future_producer_wake() {
        use crate::exec::operators::ExchangeSourceFactory;
        use crate::exec::pipeline::{
            binding::ExchangeBinding,
            driver_step::{DEFAULT_TURN_WORK_UNITS, DriverStep, TurnWork},
            operator_factory::OperatorFactory,
            step::NextStep,
        };
        use crate::runtime::execution_runtime::{ExecutionRuntime, test_execution_runtime};
        use crate::runtime::runtime_state::RuntimeState;
        use crate::runtime::task::io::ExecutionRuntimeExchangeReceiverPort;

        let base = test_execution_runtime();
        let runtime = Arc::new(
            ExecutionRuntime::new_with_exchange_flow_limits(
                base.config().clone(),
                base.function_set().clone(),
                base.memory_authority().clone(),
                ExchangeFlowLimits::try_new(
                    1,
                    1,
                    0,
                    2,
                    Duration::from_secs(30),
                    std::num::NonZeroUsize::new(
                        novarocks_execution_contract::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
                    )
                    .expect("unit bound"),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let f = Fixture::with_registry(runtime.exchange_registry(), 64 * 1024 * 1024, None);
        let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
            f.task.view(TaskFailurePhase::Execution),
        )));
        let state = RuntimeState::new(
            None,
            None,
            Some(f.task.identity().query_execution_id().query_id()),
            Some(UniqueId::new(f.key.task_key_hi, f.key.task_key_lo)),
            Some(0),
            Some(MemTracker::new_root("late End real Source")),
            Some(runtime.clone()),
            control,
        );
        let factory = ExchangeSourceFactory::new_compiled(
            f.key.node_id,
            ExchangeBinding {
                key: f.key,
                expected_senders: 1,
                receiver_port: Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime)),
            },
        );
        let mut source = factory.create(1, 0);
        source.bind_runtime_state(&state).unwrap();
        source.prepare().unwrap();
        let mut drive = || {
            let errors = state.error_state();
            let mut work = TurnWork::new(std::num::NonZeroU64::MIN, DEFAULT_TURN_WORK_UNITS);
            let mut values = novarocks_value_arrays::decode::ValueConversionContext::default();
            let mut result = source
                .drive(&mut DriverStep::new(&errors, &mut work, &mut values))
                .unwrap();
            if let Some(handoff) = result.exchange_handoff.take() {
                handoff.publish().unwrap();
            }
            result
        };
        let NextStep::Wait(before) = drive().next else {
            panic!("the original empty Source must really wait");
        };
        assert!(!before.is_ready());

        let data = f.frame(1, &[41, 42], false);
        f.register(&data);
        let mut end = data.clone();
        end.item = ExchangeUnitItem::End(ExchangeUnitSequence::try_new(2).unwrap());
        end.payload = Bytes::new();
        let (entered, decoding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let registry = f.registry.clone();
        let key = f.key;
        let decoder = std::thread::spawn(move || {
            registry.receive_unit_observing_custody(key, data, || {
                entered.send(()).unwrap();
                released.recv().unwrap();
            })
        });
        decoding.recv().unwrap();
        let receiver = f
            .registry
            .receivers
            .lock()
            .unwrap()
            .get(&f.key)
            .unwrap()
            .clone();
        let stream = f.stream;
        receiver.mu.lock().unwrap().units.before_end_projection =
            Some(Box::new(move |receiver, admission| {
                let released = release.send(());
                let decoded = decoder.join();
                released.unwrap();
                let decoded = decoded.unwrap().unwrap();
                assert_eq!(admission.facts.custody_through, 0);
                assert_eq!(
                    admission.verdict,
                    crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Applied
                );
                assert_eq!(decoded.facts.custody_through, 2);
                let snapshot = receiver
                    .unit_owner()
                    .unwrap()
                    .slots
                    .stream_snapshot(stream)
                    .unwrap();
                assert_eq!(
                    snapshot.observed_end,
                    Some(ExchangeUnitSequence::try_new(2).unwrap())
                );
                assert_eq!(snapshot.facts.custody_through, 2);
                assert_eq!(snapshot.preparing_positions, 0);
                let queue = receiver.mu.lock().unwrap();
                assert!(
                    queue
                        .units
                        .streams
                        .values()
                        .all(|progress| progress.end.is_none())
                );
                assert_eq!(queue.units.finished_senders(), 0);
                assert_eq!(queue.units.queued_units(), 1);
            }));
        let admitted = f.registry.receive_unit(f.key, end).unwrap();
        assert_eq!(
            admitted.facts.custody_through, 0,
            "preserve the actual admission ACK facts"
        );
        assert!(
            before.is_ready(),
            "the original Source receives real ingress notifications"
        );
        assert_eq!(
            f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
            ExchangeCloseDisposition::Withdrawn,
            "custody ACK does not author Consumed"
        );

        // Both ingress calls and the original decoder have actually returned.
        // No producer, test wake or forced kernel poll can rescue a stale End.
        let data = drive();
        assert!(matches!(data.next, NextStep::Runnable));
        let chunk = data.output.expect("the original source hands off Data1");
        let values = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.values().as_ref(), &[41, 42]);
        drop(chunk);
        let end = drive();
        assert!(end.output.is_none());
        assert!(
            matches!(end.next, NextStep::Finished),
            "an already admitted exact End must finish, not freeze an unready Wait: {:?}",
            end.next
        );
        assert_eq!(
            f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
            ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(2).unwrap()
            }
        );
        assert!(state.error().is_none());
        assert!(f.task.accepted().is_none());
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        assert_eq!(slots.snapshot().in_use, 0);
        assert_eq!(slots.snapshot().preparing, 0);
        f.registry.remove_exchange_key(f.key);
        assert_eq!(f.registry.unit_slots.snapshot().registered_instances, 0);
    }

    #[test]
    fn receiver_queue_reorders_units_and_replays_without_duplicating_rows_or_consumption() {
        let f = Fixture::new(2);
        let first = f.frame(1, &[11, 12], false);
        let second = f.frame(2, &[21], true);
        let expected_bytes = u64::try_from(first.payload.len() + second.payload.len()).unwrap();
        let view = f.task.view(TaskFailurePhase::Execution);
        let measurements = view
            .execution_measurements()
            .expect("fixture Task measurements");
        assert_eq!(
            measurements.snapshot().internal_network_input_bytes,
            Some(0)
        );
        f.register(&first);
        f.register(&second);
        assert_eq!(
            f.registry
                .receive_unit(f.key, second.clone())
                .unwrap()
                .facts
                .custody_through,
            0
        );
        assert!(!f.receiver().has_output_or_finished(1));
        assert_eq!(
            f.registry
                .receive_unit(f.key, first.clone())
                .unwrap()
                .facts
                .custody_through,
            3
        );
        let replay = f.registry.receive_unit(f.key, second).unwrap();
        assert_eq!(
            replay.verdict,
            crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Idempotent
        );
        assert_eq!(replay.facts.custody_through, 3);
        assert_eq!(
            measurements.snapshot().internal_network_input_bytes,
            Some(expected_bytes)
        );
        let receiver = f.receiver();
        assert_eq!(f.values(&receiver), [11, 12]);
        assert_eq!(f.values(&receiver), [21]);
        let Some(ExchangePopResult::Finished(receiver_stats)) =
            receiver.consume_unit_for_fixture(1).unwrap()
        else {
            panic!("the original receiver is finished");
        };
        assert_eq!(receiver_stats.bytes_received, u128::from(expected_bytes));
        assert_eq!(
            f.registry.stream_close_facts(f.key, &[f.stream]).unwrap()[0].disposition,
            ExchangeCloseDisposition::Withdrawn
        );
        receiver.complete_input_consumption(1).unwrap();
        assert_eq!(
            f.registry.stream_close_facts(f.key, &[f.stream]).unwrap()[0].disposition,
            ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(3).unwrap()
            }
        );
        f.registry.remove_exchange_key(f.key);
        assert_eq!(f.registry.unit_slots.snapshot().registered_instances, 0);
    }

    #[test]
    fn unit_limit_rejection_keeps_the_receipts_resource_failure_identity() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        let limit = 96 * 1024 * 1024;
        let fixture = Fixture::with_grantable(1, limit);
        let accepted = 65 * 1024 * 1024;
        fixture
            .registry
            .register_unit_demand(
                fixture.key,
                ExchangeDemandEntry {
                    stream: fixture.stream,
                    operation: ExchangeDemandOperation::Register(ExchangeUnitDemand {
                        sequence: ExchangeUnitSequence::FIRST,
                        wire_bytes: accepted,
                    }),
                },
            )
            .expect("a demand inside the configured grant is accepted");
        let requested = limit + 1;
        let error = fixture
            .registry
            .register_unit_demand(
                fixture.key,
                ExchangeDemandEntry {
                    stream: fixture.stream,
                    operation: ExchangeDemandOperation::Register(ExchangeUnitDemand {
                        sequence: ExchangeUnitSequence::try_new(2).unwrap(),
                        wire_bytes: requested,
                    }),
                },
            )
            .unwrap_err();
        let fact = error.failure_fact();
        assert_eq!(fact.class(), FailureClass::Resource);
        assert_eq!(
            fact,
            novarocks_execution_contract::ordered_retained_stream::exchange::ExchangeReceiptError::UnitTooLarge {
                requested,
                limit,
            }
            .failure_fact()
        );
        fixture.registry.cancel_exchange_key(fixture.key);
    }

    #[test]
    fn receiver_empty_unit_is_ready_for_real_handoff_and_unblocks_the_next_demand() {
        let f = Fixture::new(1);
        // Even a zero-row Unit carries exactly one complete RecordBatch.
        let empty = f.frame(1, &[], false);
        f.register(&empty);
        f.registry.receive_unit(f.key, empty).unwrap();
        let next = f.frame(2, &[7], true);
        assert_eq!(f.register(&next).facts.granted_through, 1);
        let receiver = f.receiver();
        assert!(receiver.has_output_or_finished(1));
        assert!(
            matches!(receiver.consume_unit_for_fixture(1).unwrap(), Some(ExchangePopResult::Chunk(chunk)) if chunk.is_empty())
        );
        assert_eq!(
            f.registry
                .unit_slots
                .get(receiver_key(f.key))
                .unwrap()
                .facts(f.stream)
                .unwrap()
                .granted_through,
            2
        );
        f.registry.receive_unit(f.key, next).unwrap();
        assert_eq!(f.values(&receiver), [7]);
        receiver.complete_input_consumption(1).unwrap();
        f.registry.remove_exchange_key(f.key);
    }

    fn governed_fixture() -> (
        Fixture,
        Arc<novarocks_memory::MemoryAuthority>,
        Account,
        u64,
    ) {
        const LIMIT: u64 = 16 * 1024 * 1024;
        let authority = crate::runtime::execution_runtime::test_memory_authority();
        let (fixture, work) = governed_fixture_with(&authority, LIMIT);
        (fixture, authority, work, LIMIT)
    }

    fn governed_fixture_with(
        authority: &Arc<novarocks_memory::MemoryAuthority>,
        limit: u64,
    ) -> (Fixture, Account) {
        let work = authority
            .create_governed_work(
                novarocks_memory::ExternalRef::NONE,
                std::num::NonZeroU64::new(limit).unwrap(),
            )
            .unwrap();
        let f = Fixture::with_work(
            governed_registry(),
            64 * 1024 * 1024,
            None,
            Some(work.clone()),
        );
        (f, work)
    }

    fn governed_registry() -> Arc<ExecutionExchangeRegistry> {
        let flow = ExchangeFlowLimits::try_new(
            3,
            3,
            0,
            3,
            Duration::from_secs(30),
            std::num::NonZeroUsize::new(
                novarocks_execution_contract::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
            )
            .unwrap(),
        )
        .unwrap();
        Arc::new(ExecutionExchangeRegistry::with_flow_limits(flow))
    }

    struct HeldWorkAllocation(
        std::ptr::NonNull<u8>,
        std::alloc::Layout,
        novarocks_memory::attribution::AttributingAllocator<std::alloc::System>,
    );

    impl Drop for HeldWorkAllocation {
        fn drop(&mut self) {
            use std::alloc::GlobalAlloc as _;
            // SAFETY: The original allocator and exact layout own this block.
            unsafe { self.2.dealloc(self.0.as_ptr(), self.1) };
        }
    }

    fn hold_work_until_only_1k_remains(work: &Account, limit: u64) -> HeldWorkAllocation {
        let remaining = limit - work.work_committed_bytes().unwrap();
        hold_work_allocation(work, usize::try_from(remaining - 1024).unwrap())
    }

    fn hold_work_allocation(work: &Account, charged_bytes: usize) -> HeldWorkAllocation {
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::ptr::NonNull;

        let bytes = charged_bytes - ATTRIBUTION_TOKEN_BYTES;
        let layout = Layout::from_size_align(bytes, 8).unwrap();
        let allocator = AttributingAllocator::new(System);
        let pointer = work
            .run_work_scope(|| {
                // SAFETY: Layout is valid and the returned owner releases the block.
                NonNull::new(unsafe { allocator.alloc(layout) }).unwrap()
            })
            .unwrap();
        assert!(work.check_work_publication().is_ok());
        HeldWorkAllocation(pointer, layout, allocator)
    }

    #[test]
    fn funded_fixed_window_can_split_the_middle_unit_under_tight_and_wide_budgets() {
        use crate::exec::chunk::output_batch::{OutputBatchBuilder, OutputBatchRows};
        use crate::exec::operators::compiled_expression::RuntimeKernelControl;
        use novarocks_spi::connector::ENGINE_OUTPUT_POLICY;

        let cap = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
        for tight in [true, false] {
            let (fixture, authority, work, limit) = governed_fixture();
            let receiver = fixture.receiver();
            let owner = receiver.consumer_owner().unwrap();
            let binding = crate::runtime::query_memory::QueryMemoryBinding::try_new(
                fixture.stream.destination().query_execution_id(),
                authority,
                work.clone(),
            )
            .unwrap();
            owner.slots.install_grant_policy(
                binding.clone(),
                Arc::clone(&owner.expected.recipe),
                Arc::clone(&owner.control),
            );
            let one = fixture.frame(1, &[11], false);
            let two = fixture.frame(2, &vec![21; cap + 1], false);
            let three = fixture.frame(3, &[31; 1024], true);
            let grant = || owner.slots.facts(fixture.stream).unwrap().granted_through;
            let handed_off = || {
                owner
                    .slots
                    .stream_snapshot(fixture.stream)
                    .unwrap()
                    .handed_off_through
            };
            assert_eq!(fixture.register(&one).facts.granted_through, 1);
            assert_eq!(fixture.register(&two).facts.granted_through, 2);
            let held = tight.then(|| hold_work_until_only_1k_remains(&work, limit));
            assert_eq!(
                fixture.register(&three).facts.granted_through,
                if tight { 2 } else { 3 }
            );
            fixture.registry.receive_unit(fixture.key, one).unwrap();
            if !tight {
                let early = fixture
                    .registry
                    .receive_unit(fixture.key, three.clone())
                    .unwrap();
                assert_eq!(early.verdict, ExchangeAdmissionVerdict::Applied);
                assert_eq!(early.facts.custody_through, 1);
                assert_eq!(
                    fixture
                        .registry
                        .receive_unit(fixture.key, three.clone())
                        .unwrap()
                        .verdict,
                    ExchangeAdmissionVerdict::Idempotent
                );
            }
            assert_eq!(fixture.values(&receiver), [11]);
            assert_eq!(handed_off(), 1);
            if tight {
                assert_eq!(grant(), 2, "A1's exit alone cannot fund A3");
            }
            assert_eq!(
                fixture
                    .registry
                    .receive_unit(fixture.key, two)
                    .unwrap()
                    .facts
                    .custody_through,
                if tight { 2 } else { 4 }
            );
            let control = RuntimeKernelControl::new(owner.control.clone());
            let ExchangeUnitPoll::Unit(unit) = receiver.poll_unit(1, None, &control).unwrap()
            else {
                panic!("the previously funded A2 must be readable");
            };
            let mut split = unit.split.expect("A2 carries its original split stock");
            let mut remaining = Some(unit.chunk);
            let factory = owner.expected.creation_factory.as_ref();
            let mut builder = OutputBatchBuilder::new(ENGINE_OUTPUT_POLICY);
            let mut build_window = |range: std::ops::Range<usize>| {
                let rows = range.len();
                let accepted = split
                    .run(|| {
                        builder.append(
                            &mut remaining,
                            OutputBatchRows::ContiguousOrFlush(range),
                            factory,
                            &control,
                        )
                    })
                    .unwrap();
                assert_eq!(accepted, rows);
                let output = builder
                    .flush(factory, &control, Some(&binding))
                    .unwrap()
                    .unwrap();
                assert_eq!(output.len(), rows);
                assert_eq!(handed_off(), 1, "a candidate cannot advance the stream");
                output
            };
            let first = build_window(0..cap);
            let alias = first.columns()[0].slice(10, 1);
            drop(first);
            if let Some(held) = held {
                assert_eq!(grant(), 2);
                drop(held);
                fixture.registry.poll_waiting_work_refunds(None);
                assert_eq!(grant(), 3);
                let last = fixture.registry.receive_unit(fixture.key, three).unwrap();
                assert_eq!(last.facts.custody_through, 4);
            }
            let last = build_window(cap..cap + 1);
            assert_eq!(
                last.columns()[0]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                21
            );
            drop(remaining);
            drop(split);
            receiver
                .handoff(vec![(unit.stream, unit.sequence)])
                .unwrap()
                .publish()
                .unwrap();
            assert_eq!(handed_off(), 2);
            drop(last);
            assert_eq!(
                alias
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                21
            );
            drop(alias);
            assert_eq!(fixture.values(&receiver), vec![31; 1024]);
            assert!(matches!(
                receiver.consume_unit_for_fixture(1).unwrap(),
                Some(ExchangePopResult::Finished(_))
            ));
            receiver.complete_input_consumption(1).unwrap();
            assert_eq!(handed_off(), 4);
            fixture.registry.remove_exchange_key(fixture.key);
            assert!(work.work_terminal_failure().is_none());
        }
    }

    #[test]
    fn impossible_optional_quote_does_not_refuse_a_valid_necessary_unit() {
        use crate::runtime::exchange::online_unit::{
            ExchangeFundingUnavailable, ExchangeWireFunding,
        };
        use novarocks_memory::{AuthorityConfig, MemoryAuthority};
        use novarocks_spi::connector::ENGINE_OUTPUT_POLICY;

        let authority = Arc::new(
            MemoryAuthority::new(AuthorityConfig::new(24 << 20, 12 << 20, 12 << 20)).unwrap(),
        );
        let (fixture, work) = governed_fixture_with(&authority, 12 << 20);
        let receiver = fixture.receiver();
        let owner = receiver.consumer_owner().unwrap();
        let binding = QueryMemoryBinding::try_new(
            fixture.stream.destination().query_execution_id(),
            authority,
            work.clone(),
        )
        .unwrap();
        owner.slots.install_grant_policy(
            binding.clone(),
            owner.expected.recipe.clone(),
            owner.control.clone(),
        );
        let one = fixture.frame(1, &[11], false);
        let large = vec![23; 1 << 20];
        let two = fixture.frame(2, &large, true);
        let wire = two.payload.len() as u64;
        let (decode, split) = owner
            .expected
            .recipe
            .read_ahead(wire, ENGINE_OUTPUT_POLICY)
            .unwrap();
        let quoted = ExchangeWireFunding::request_with_decode(&binding, wire, decode, split);
        assert!(
            matches!(
                quoted,
                Err(ExchangeFundingUnavailable::Refused(
                    CapacityError::ImpossibleRequest(_)
                ))
            ),
            "{quoted:?}"
        );
        assert_eq!(fixture.register(&one).facts.granted_through, 1);
        assert_eq!(fixture.register(&two).facts.granted_through, 1);
        assert!(owner.control.error().is_none());
        assert!(work.work_terminal_failure().is_none());
        fixture.registry.receive_unit(fixture.key, one).unwrap();
        assert_eq!(fixture.values(&receiver), [11]);
        assert_eq!(
            owner.slots.facts(fixture.stream).unwrap().granted_through,
            2
        );
        fixture.registry.receive_unit(fixture.key, two).unwrap();
        assert_eq!(fixture.values(&receiver), large);
        assert!(matches!(
            receiver.consume_unit_for_fixture(1).unwrap(),
            Some(ExchangePopResult::Finished(_))
        ));
        receiver.complete_input_consumption(1).unwrap();
        fixture.registry.remove_exchange_key(fixture.key);
    }

    #[test]
    fn necessary_raw_unit_waits_for_an_independent_work_owner() {
        use novarocks_memory::{AuthorityConfig, MemoryAuthority};
        use std::sync::mpsc::sync_channel;

        let limit = 12 << 20;
        let authority =
            Arc::new(MemoryAuthority::new(AuthorityConfig::new(24 << 20, limit, limit)).unwrap());
        let (fixture, work) = governed_fixture_with(&authority, limit);
        let receiver = fixture.receiver();
        let owner = receiver.consumer_owner().unwrap();
        let binding = QueryMemoryBinding::try_new(
            fixture.stream.destination().query_execution_id(),
            authority,
            work.clone(),
        )
        .unwrap();
        owner.slots.install_grant_policy(
            binding.clone(),
            owner.expected.recipe.clone(),
            owner.control.clone(),
        );
        let values = vec![23; 1 << 20];
        let frame = fixture.frame(1, &values, true);
        assert_eq!(fixture.register(&frame).facts.granted_through, 1);
        fixture
            .registry
            .receive_unit(fixture.key, frame.clone())
            .unwrap();
        assert!(receiver.has_output_or_finished(1));
        let observer = receiver.observable();
        let generation = observer.generation();

        let initial_refund = work.work_refund_revision().unwrap();
        let before_release = std::thread::scope(|scope| {
            let (detached, witness) = sync_channel(0);
            let (resume, release) = sync_channel(0);
            let original_work = &work;
            let retirements = binding.backing_retirements();
            let retiring = scope.spawn(move || {
                let backing = hold_work_until_only_1k_remains(original_work, limit);
                let retirement = retirements.begin(None);
                detached.send(()).unwrap();
                let _ = release.recv();
                drop(backing);
                drop(retirement);
            });
            witness.recv().unwrap();
            assert!(matches!(
                work.reserve_already_funded(4 << 20),
                Err(CapacityError::QueryLimit(_))
            ));
            assert!(matches!(
                receiver
                    .poll_unit(1, None, &ReceiverControl(&owner.control))
                    .unwrap(),
                ExchangeUnitPoll::Pending
            ));
            assert!(!receiver.has_output_or_finished(1));
            assert_eq!(observer.generation(), generation);
            assert_eq!(owner.slots.snapshot().in_use, 1);
            assert_eq!(owner.slots.snapshot().decoding, 0);
            assert!(work.work_terminal_failure().is_none());
            assert!(owner.control.error().is_none());
            assert_eq!(
                fixture
                    .registry
                    .receive_unit(fixture.key, frame)
                    .unwrap()
                    .verdict,
                ExchangeAdmissionVerdict::Idempotent,
            );
            let before_release = observer.generation();
            resume.send(()).unwrap();
            retiring.join().unwrap();
            before_release
        });
        assert_eq!(observer.generation(), before_release + 1);
        assert!(work.work_refund_revision().unwrap() > initial_refund);
        assert_eq!(fixture.values(&receiver), values);
        assert!(matches!(
            receiver.consume_unit_for_fixture(1).unwrap(),
            Some(ExchangePopResult::Finished(_))
        ));
        receiver.complete_input_consumption(1).unwrap();
        assert_eq!(owner.slots.snapshot().in_use, 0);
        assert!(work.work_terminal_failure().is_none());
        fixture.registry.remove_exchange_key(fixture.key);
    }

    #[test]
    fn necessary_raw_unit_retries_real_credit_after_each_independent_refund() {
        exercise_overlapping_retirement(false);
    }

    #[test]
    fn necessary_raw_unit_returns_its_unique_probe_when_original_task_cancels() {
        exercise_overlapping_retirement(true);
    }

    fn exercise_overlapping_retirement(cancel: bool) {
        use novarocks_functions::{KernelEvaluationControl, KernelFailure};
        use novarocks_spi::connector::ENGINE_OUTPUT_POLICY;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct ProbeCheck<F>(F);
        impl<F: Fn() -> Result<(), KernelFailure> + Send + Sync> KernelEvaluationControl for ProbeCheck<F> {
            fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
                (self.0)()
            }

            fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
                unreachable!("a synchronous construction probe never waits")
            }
        }

        let (fixture, authority, work, limit) = governed_fixture();
        let receiver = fixture.receiver();
        let owner = receiver.consumer_owner().unwrap();
        let binding = QueryMemoryBinding::try_new(
            fixture.stream.destination().query_execution_id(),
            authority,
            work.clone(),
        )
        .unwrap();
        owner.slots.install_grant_policy(
            binding.clone(),
            owner.expected.recipe.clone(),
            owner.control.clone(),
        );

        let values = vec![23; 128 << 10];
        let frame = fixture.frame(1, &values, true);
        let wire_bytes = frame.payload.len() as u64;
        let (decode, split) = owner
            .expected
            .recipe
            .read_ahead(wire_bytes, ENGINE_OUTPUT_POLICY)
            .unwrap();
        let construction = decode + split.stock_bytes().unwrap();
        assert!(construction > 256 << 10);
        let small = hold_work_allocation(&work, 64 << 10);
        let sufficient = hold_work_allocation(&work, construction + (512 << 10));
        let remaining = limit - work.work_committed_bytes().unwrap();
        let last = hold_work_allocation(
            &work,
            usize::try_from(remaining - wire_bytes - (64 << 10)).unwrap(),
        );
        assert_eq!(fixture.register(&frame).facts.granted_through, 1);
        fixture.registry.receive_unit(fixture.key, frame).unwrap();
        assert!(
            receiver
                .receiver
                .mu
                .lock()
                .unwrap()
                .units
                .entries
                .iter()
                .flatten()
                .all(|unit| unit.funding.is_none())
        );
        let filler = hold_work_until_only_1k_remains(&work, limit);

        let retirements = binding.backing_retirements();
        let small_retirement = retirements.begin(None);
        let sufficient_retirement = retirements.begin(None);
        let last_retirement = retirements.begin(None);
        let observer = receiver.observable();
        let control = ReceiverControl(&owner.control);
        assert!(matches!(
            receiver.poll_unit(1, None, &control).unwrap(),
            ExchangeUnitPoll::Pending
        ));
        assert!(!receiver.has_output_or_finished(1));
        let generation = observer.generation();
        let refund = work.work_refund_revision().unwrap();
        drop(small);
        drop(small_retirement);
        assert_eq!(observer.generation(), generation + 1);
        assert!(work.work_refund_revision().unwrap() > refund);
        assert!(matches!(
            work.reserve_already_funded((values.len() * size_of::<i32>()) as u64),
            Err(CapacityError::QueryLimit(_))
        ));
        assert!(receiver.has_output_or_finished(1));
        assert!(matches!(
            receiver.poll_unit(1, None, &control).unwrap(),
            ExchangeUnitPoll::Pending
        ));
        assert_eq!(owner.slots.snapshot().in_use, 1);
        assert_eq!(owner.slots.snapshot().decoding, 0);

        let generation = observer.generation();
        let refund = work.work_refund_revision().unwrap();
        drop(sufficient);
        drop(sufficient_retirement);
        assert_eq!(observer.generation(), generation + 1);
        assert!(work.work_refund_revision().unwrap() > refund);
        assert!(retirements.is_active());
        assert!(receiver.has_output_or_finished(1));
        let checkpoints = AtomicUsize::new(0);
        let competing = fixture.receiver();
        let probe = ProbeCheck(|| {
            match checkpoints.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    // An ordinary notification can reach a competing driver
                    // while the original driver owns the lock-free probe.
                    observer.notify_observers();
                    assert!(matches!(
                        competing.poll_unit(1, None, &control).unwrap(),
                        ExchangeUnitPoll::Pending
                    ));
                    assert_eq!(owner.slots.snapshot().in_use, 1);
                }
                1 if cancel => owner.control.set_error(KernelFailure::Cancelled),
                _ => {}
            };
            control.checkpoint(0)
        });
        let result = receiver.poll_unit(1, None, &probe);
        if cancel {
            let Err(error) = result else {
                panic!("cancellation after the Work request must preserve custody");
            };
            assert!(
                error
                    .into_execution()
                    .same_occurrence(&owner.control.error().unwrap())
            );
            assert_eq!(checkpoints.load(Ordering::Relaxed), 2);
            assert_eq!(owner.slots.snapshot().in_use, 1);
            assert_eq!(owner.slots.snapshot().decoding, 0);
            assert_eq!(
                receiver.receiver.mu.lock().unwrap().units.streams[&fixture.stream].claimed,
                0
            );
            assert!(
                online_unit::ExchangeConstructionFunding::request_for_retained_wire(
                    &binding, decode, split
                )
                .is_ok(),
                "the abandoned preparation returned its actual Work funding"
            );
            drop(filler);
            drop(last);
            drop(last_retirement);
            fixture.registry.remove_exchange_key(fixture.key);
            return;
        }
        let ExchangeUnitPoll::Unit(unit) = result.unwrap() else {
            panic!("the actual refund funds the necessary Unit");
        };
        use crate::exec::chunk::output_batch::{OutputBatchBuilder, OutputBatchRows};

        let through = (unit.stream, unit.sequence);
        let mut split = unit
            .split
            .expect("the driver consumes the new Work funding");
        let mut remaining = Some(unit.chunk);
        let mut builder = OutputBatchBuilder::new(ENGINE_OUTPUT_POLICY);
        let factory = owner.expected.creation_factory.as_ref();
        let mut published_rows = 0;
        let mut outputs = Vec::new();
        while published_rows < values.len() {
            let accepted = split
                .run(|| {
                    builder.append(
                        &mut remaining,
                        OutputBatchRows::ContiguousOrFlush(published_rows..values.len()),
                        factory,
                        &control,
                    )
                })
                .unwrap();
            assert!(accepted > 0);
            let output = builder
                .flush(factory, &control, Some(&binding))
                .unwrap()
                .unwrap();
            assert_eq!(output.len(), accepted);
            let actual = output.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(
                actual.values().as_ref(),
                &values[published_rows..published_rows + accepted]
            );
            published_rows += accepted;
            outputs.push(output);
        }
        assert!(outputs.len() > 1);
        assert!(retirements.is_active());
        drop(remaining);
        drop(split);
        receiver.handoff(vec![through]).unwrap().publish().unwrap();
        assert!(matches!(
            receiver.poll_unit(1, None, &control).unwrap(),
            ExchangeUnitPoll::Finished(_)
        ));
        receiver.complete_input_consumption(1).unwrap();
        assert_eq!(owner.slots.snapshot().in_use, 0);
        assert!(work.work_terminal_failure().is_none());
        drop(filler);
        drop(last);
        drop(last_retirement);
        fixture.registry.remove_exchange_key(fixture.key);
    }

    #[test]
    fn optional_grant_resumes_on_actual_refund_while_the_prefix_is_outstanding() {
        let (fixture, authority, work, limit) = governed_fixture();
        let receiver = fixture.receiver();
        let owner = receiver.consumer_owner().unwrap();
        let binding = crate::runtime::query_memory::QueryMemoryBinding::try_new(
            fixture.stream.destination().query_execution_id(),
            authority,
            work.clone(),
        )
        .unwrap();
        owner.slots.install_grant_policy(
            binding,
            Arc::clone(&owner.expected.recipe),
            Arc::clone(&owner.control),
        );
        let one = fixture.frame(1, &[11], false);
        let two = fixture.frame(2, &[21; 32], false);
        let three = fixture.frame(3, &[31], true);
        assert_eq!(fixture.register(&one).facts.granted_through, 1);
        assert_eq!(fixture.register(&two).facts.granted_through, 2);
        let held = hold_work_until_only_1k_remains(&work, limit);
        assert_eq!(fixture.register(&three).facts.granted_through, 2);
        assert_eq!(fixture.register(&three).facts.granted_through, 2);
        assert_eq!(owner.slots.snapshot().pending_demands, 1);
        drop(held);

        fixture.registry.poll_waiting_work_refunds(None);
        assert_eq!(
            owner.slots.facts(fixture.stream).unwrap().granted_through,
            3
        );
        assert_eq!(owner.slots.snapshot().in_use, 3);
        for (frame, rows) in [(one, vec![11]), (two, vec![21; 32]), (three, vec![31])] {
            fixture.registry.receive_unit(fixture.key, frame).unwrap();
            assert_eq!(fixture.values(&receiver), rows);
        }
        assert!(matches!(
            receiver.consume_unit_for_fixture(1).unwrap(),
            Some(ExchangePopResult::Finished(_))
        ));
        receiver.complete_input_consumption(1).unwrap();
        fixture.registry.remove_exchange_key(fixture.key);
        assert!(work.work_terminal_failure().is_none());
    }

    #[test]
    fn first_local_eof_rejects_when_sibling_work_is_over_limit() {
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use std::alloc::{GlobalAlloc, Layout, System};

        for data_then_end in [false, true] {
            let (f, _authority, work, limit) = governed_fixture();
            let receiver = f.receiver();
            let frame = if data_then_end {
                let frame = f.frame(1, &[17], true);
                f.register(&frame);
                assert_eq!(
                    f.registry
                        .receive_unit(f.key, frame.clone())
                        .unwrap()
                        .facts
                        .custody_through,
                    2
                );
                assert_eq!(f.values(&receiver), [17]);
                frame
            } else {
                f.end(1)
            };
            let allocator = AttributingAllocator::new(System);
            let layout = Layout::from_size_align(512, 8).unwrap();
            let initial = work.work_committed_bytes().unwrap();
            work.prefund(limit - initial + 1 - (layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64)
                .unwrap();
            let backing = work
                .run_work_scope(|| unsafe { allocator.alloc(layout) })
                .unwrap();
            assert!(!backing.is_null());
            let expected_prefix = if data_then_end { 2 } else { 1 };
            let receipt = f.registry.receive_unit(f.key, frame.clone()).unwrap();
            assert_eq!(receipt.facts.custody_through, expected_prefix);
            assert!(receiver.has_output_or_finished(1));
            assert!(
                work.work_terminal_failure().is_none(),
                "readiness cannot decide EOF"
            );
            let result = receiver.consume_unit_for_fixture(1);
            // The original holder releases exactly the actual sibling backing.
            unsafe { allocator.dealloc(backing, layout) };
            let first = match result {
                Err(error) => error.into_execution(),
                Ok(_) => panic!("first EOF must refuse the original Work"),
            };
            let cause = work.work_terminal_failure().unwrap();
            assert!(
                matches!(cause, CapacityError::QueryLimit(refusal) if refusal.committed == limit + 1)
            );
            let repeated = match receiver.consume_unit_for_fixture(1) {
                Err(error) => error.into_execution(),
                Ok(_) => panic!("repeated EOF must preserve the first refusal"),
            };
            assert!(first.same_occurrence(&repeated));
            assert!(
                f.task
                    .accepted()
                    .unwrap()
                    .originating_failure()
                    .unwrap()
                    .same_occurrence(&first)
            );
            assert!(receiver.complete_input_consumption(1).is_err());
            let replay = f.registry.receive_unit(f.key, frame).unwrap();
            assert_eq!(replay.verdict, ExchangeAdmissionVerdict::Idempotent);
            assert_eq!(replay.facts.custody_through, expected_prefix);
            assert_eq!(
                f.registry.stream_close_facts(f.key, &[f.stream]).unwrap()[0].disposition,
                ExchangeCloseDisposition::Withdrawn,
            );
            f.registry.remove_exchange_key(f.key);
        }
    }

    #[test]
    fn accepted_local_eof_is_not_requalified_on_replay() {
        let (f, _authority, work, limit) = governed_fixture();
        let receiver = f.receiver();
        let end = f.end(1);
        assert_eq!(
            f.registry
                .receive_unit(f.key, end.clone())
                .unwrap()
                .facts
                .custody_through,
            1
        );
        assert!(matches!(
            receiver.consume_unit_for_fixture(1),
            Ok(Some(ExchangePopResult::Finished(_)))
        ));
        work.prefund(limit - work.work_committed_bytes().unwrap())
            .unwrap();
        let allocator =
            novarocks_memory::attribution::AttributingAllocator::new(std::alloc::System);
        let layout = std::alloc::Layout::from_size_align(512, 8).unwrap();
        use std::alloc::GlobalAlloc as _;
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        let repeated = receiver.consume_unit_for_fixture(1);
        let proof = receiver.complete_input_consumption(1);
        unsafe { allocator.dealloc(backing, layout) };
        assert!(matches!(repeated, Ok(Some(ExchangePopResult::Finished(_)))));
        proof.unwrap();
        assert!(work.work_terminal_failure().is_none());
        assert_eq!(
            f.registry.receive_unit(f.key, end).unwrap().verdict,
            ExchangeAdmissionVerdict::Idempotent
        );
        f.registry.remove_exchange_key(f.key);
    }

    #[test]
    fn refused_data_keeps_its_observed_end_and_the_earlier_prefix() {
        use std::alloc::{GlobalAlloc, Layout, System};

        let (f, _authority, work, limit) = governed_fixture();
        let prefix = f.frame(1, &[11], false);
        f.register(&prefix);
        f.registry.receive_unit(f.key, prefix.clone()).unwrap();
        let final_data = f.frame(2, &[29], true);
        f.register(&final_data);
        work.prefund(limit - work.work_committed_bytes().unwrap())
            .unwrap();
        let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
        let layout = Layout::from_size_align(512, 8).unwrap();
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        let rejected = f
            .registry
            .receive_unit(f.key, final_data.clone())
            .unwrap_err();
        unsafe { allocator.dealloc(backing, layout) };
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        let stream = slots.stream_snapshot(f.stream).unwrap();
        assert_eq!(
            stream.observed_end,
            Some(ExchangeUnitSequence::try_new(3).unwrap())
        );
        assert_eq!(slots.facts(f.stream).unwrap().custody_through, 1);
        assert_eq!(
            f.registry
                .receive_unit(f.key, prefix)
                .unwrap()
                .facts
                .custody_through,
            1
        );
        assert_eq!(
            f.registry
                .receive_unit(f.key, final_data)
                .unwrap_err()
                .failure_fact(),
            rejected.failure_fact(),
        );
        assert!(f.receiver().complete_input_consumption(1).is_err());
        f.registry.remove_exchange_key(f.key);
    }

    #[test]
    fn retained_arrow_slices_use_one_work_origin_and_do_not_hold_exchange_slots() {
        let (f, authority, work, _) = governed_fixture();
        let receiver = f.receiver();
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        let binding = crate::runtime::query_memory::QueryMemoryBinding::try_new(
            f.stream.destination().query_execution_id(),
            authority,
            work,
        )
        .unwrap();
        let owner = receiver.consumer_owner().unwrap();
        slots.install_grant_policy(binding, Arc::clone(&owner.expected.recipe), owner.control);
        let mut slices = Vec::new();
        for n in 1..=16 {
            let frame = f.frame(n, &[n as i32, 0], false);
            assert_eq!(f.register(&frame).facts.granted_through, n);
            f.registry.receive_unit(f.key, frame).unwrap();
            let Some(ExchangePopResult::Chunk(chunk)) =
                receiver.consume_unit_for_fixture(1).unwrap()
            else {
                panic!("ready Unit must deliver its Chunk");
            };
            slices.push(chunk.record_batch().column(0).slice(0, 1));
            assert_eq!(slots.snapshot().in_use, 0);
        }
        f.registry.remove_exchange_key(f.key);
        std::thread::spawn(move || {
            for (i, buffer) in slices.into_iter().enumerate() {
                assert_eq!(
                    buffer
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(0),
                    (i + 1) as i32
                );
            }
        })
        .join()
        .unwrap();
    }

    #[test]
    fn work_refusal_returns_one_slot_and_preserves_original_replay_facts() {
        use novarocks_memory::attribution::AttributingAllocator;
        use std::alloc::{GlobalAlloc, Layout, System};

        let (f, _authority, work, limit) = governed_fixture();
        let first = f.frame(1, &[1], false);
        let rejected = f.frame(2, &[2], false);
        let next = f.frame(3, &[3], false);
        f.register(&first);
        assert_eq!(
            f.registry
                .receive_unit(f.key, first.clone())
                .unwrap()
                .facts
                .custody_through,
            1
        );
        f.register(&rejected);
        f.register(&next);
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        assert_eq!(slots.facts(f.stream).unwrap().granted_through, 3);
        let committed = work.work_committed_bytes().unwrap();
        work.prefund(limit - committed).unwrap();
        let receiver = f.receiver();
        let (report_waiting, wait_for_report) = std::sync::mpsc::channel();
        let (resume_report, report_resume) = std::sync::mpsc::channel();
        receiver
            .receiver
            .mu
            .lock()
            .unwrap()
            .units
            .before_work_refusal = Some(Box::new(move || {
            report_waiting.send(()).unwrap();
            report_resume.recv_timeout(Duration::from_secs(5)).unwrap();
        }));
        let registry = f.registry.clone();
        let key = f.key;
        let original_frame = rejected.clone();
        let deliver = std::thread::spawn(move || {
            let allocator = AttributingAllocator::new(System);
            let layout = Layout::from_size_align(1024, 8).unwrap();
            let mut scratch = std::ptr::null_mut();
            let original = registry.receive_unit_observing_custody(key, original_frame, || {
                // SAFETY: this block uses the same allocator and layout for its release.
                scratch = unsafe { allocator.alloc(layout) };
                assert!(!scratch.is_null());
            });
            assert!(!scratch.is_null(), "the unique custody preparation ran");
            // SAFETY: the unique layout and allocator are the ones used above.
            unsafe { allocator.dealloc(scratch, layout) };
            original.unwrap_err().into_execution()
        });
        wait_for_report
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let capacity = work.work_terminal_failure().expect("query work sealed");
        let refused = publication_failure(capacity).failure_fact();
        assert!(f.task.accepted().is_none());
        assert_eq!(slots.snapshot().preparing, 0);
        assert_eq!(slots.snapshot().in_use, 2);
        for frame in [rejected, next] {
            let reply = f
                .registry
                .receive_unit_observing_custody(f.key, frame, || panic!("query work is sealed"))
                .unwrap_err();
            assert_eq!(reply.failure_fact(), refused);
            assert_eq!(slots.snapshot().in_use, 2);
        }
        let replay = f
            .registry
            .receive_unit_observing_custody(f.key, first, || {
                panic!("accepted replay cannot make another copy")
            })
            .unwrap();
        assert_eq!(replay.verdict, ExchangeAdmissionVerdict::Idempotent);
        assert_eq!(replay.facts.custody_through, 1);
        resume_report.send(()).unwrap();
        let original = deliver.join().unwrap();
        assert_eq!(original.failure_fact(), refused);
        assert!(
            f.task
                .accepted()
                .unwrap()
                .originating_failure()
                .unwrap()
                .same_occurrence(&original)
        );
        assert!(f.receiver().consume_unit_for_fixture(1).is_err());
        assert_eq!(slots.snapshot().in_use, 2);
        f.registry.cancel_exchange_key(f.key);
        assert_eq!(slots.snapshot().in_use, 0);
    }

    #[test]
    fn unit_ingress_refuses_shared_node_query_growth_and_preserves_accepted_prefix() {
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use novarocks_memory::{ExternalRef, NodeQueryMemoryLimit, NodeQueryRefusal};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::num::NonZeroU64;

        const NODE_LIMIT: u64 = 8 * 1024 * 1024;
        let authority = crate::runtime::execution_runtime::test_memory_authority();
        let task = Owner::new();
        let query = task.identity().query_execution_id().query_id();
        let query = ExternalRef::new(query.high() as u64, query.low() as u64);
        let private_limit = NonZeroU64::new(2 * NODE_LIMIT).unwrap();
        let node_limit = NodeQueryMemoryLimit::new(private_limit.get(), Some(NODE_LIMIT));
        let work = authority
            .create_node_query_work(query, private_limit, node_limit)
            .unwrap();
        let sibling = authority
            .create_node_query_work(query, private_limit, node_limit)
            .unwrap();
        let f = Fixture::with_task_and_work(
            governed_registry(),
            64 * 1024 * 1024,
            None,
            task,
            Some(work.clone()),
        );

        let first = f.frame(1, &[1], false);
        let rejected = f.frame(2, &[2], false);
        let next = f.frame(3, &[3], false);
        f.register(&first);
        assert_eq!(
            f.registry
                .receive_unit(f.key, first.clone())
                .unwrap()
                .facts
                .custody_through,
            1
        );
        f.register(&rejected);
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        assert_eq!(f.register(&next).facts.granted_through, 3);
        let held = sibling
            .reserve_already_funded(NODE_LIMIT - work.work_committed_bytes().unwrap())
            .unwrap();
        let receiver = f.receiver();

        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        let requested = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64;
        let mut scratch = std::ptr::null_mut();
        let result = f
            .registry
            .receive_unit_observing_custody(f.key, rejected, || {
                // SAFETY: the test frees the live allocation with this allocator and layout.
                scratch = unsafe { allocator.alloc(layout) };
            });
        assert!(!scratch.is_null(), "the original custody scope allocated");
        // SAFETY: the original allocation used this allocator and layout.
        unsafe { allocator.dealloc(scratch, layout) };
        let expected = CapacityError::NodeQueryLimit(NodeQueryRefusal {
            query,
            account: work.id(),
            requested,
            required_growth: requested,
            committed: NODE_LIMIT,
            limit: NODE_LIMIT,
        });
        assert_eq!(work.work_terminal_failure(), Some(expected.clone()));
        let origin = result.unwrap_err().into_execution();
        assert_eq!(
            origin.failure_fact(),
            publication_failure(expected).failure_fact()
        );
        assert!(
            f.task
                .accepted()
                .unwrap()
                .originating_failure()
                .unwrap()
                .same_occurrence(&origin)
        );
        assert!(sibling.work_terminal_failure().is_none());
        assert_eq!(slots.snapshot().decoding, 0);
        assert_eq!(slots.snapshot().in_use, 2);
        let replay = f
            .registry
            .receive_unit_observing_custody(f.key, first, || {
                panic!("accepted replay cannot prepare backing")
            })
            .unwrap();
        assert_eq!(replay.verdict, ExchangeAdmissionVerdict::Idempotent);
        assert_eq!(replay.facts.custody_through, 1);
        assert_eq!(
            f.registry
                .snapshot_receiver_state(f.key)
                .unwrap()
                .queued_units,
            1
        );
        let rejected_consume = receiver.consume_unit_for_fixture(1).err().unwrap();
        assert!(rejected_consume.into_execution().same_occurrence(&origin));
        assert_eq!(slots.snapshot().in_use, 2);
        f.registry.cancel_exchange_key(f.key);
        assert_eq!(slots.snapshot().in_use, 0);
        drop(held);
        sibling.retire_after_owner_exit().unwrap();
        work.retire_after_owner_exit().unwrap();
    }

    #[test]
    fn actual_receiver_retirement_wins_over_post_custody_work_refusal() {
        use novarocks_memory::attribution::AttributingAllocator;
        use std::alloc::{GlobalAlloc, Layout, System};

        let (f, _authority, work, limit) = governed_fixture();
        let frame = f.frame(1, &[41], true);
        f.register(&frame);
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        work.prefund(limit - work.work_committed_bytes().unwrap())
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        let mut scratch = std::ptr::null_mut();
        let receipt = f
            .registry
            .receive_unit_observing_custody(f.key, frame, || {
                // SAFETY: this block uses the same allocator and layout for its release.
                scratch = unsafe { allocator.alloc(layout) };
                assert!(!scratch.is_null());
                f.registry.cancel_exchange_key(f.key);
                assert_eq!(slots.snapshot().preparing, 1);
            })
            .unwrap();
        assert!(!scratch.is_null(), "the unique custody preparation ran");
        // SAFETY: the unique layout and allocator are the ones used above.
        unsafe { allocator.dealloc(scratch, layout) };
        assert_eq!(receipt.facts.custody_through, 0);
        assert_eq!(
            receipt.facts.receiver_closed,
            Some(ExchangeCloseDisposition::Withdrawn)
        );
        assert_eq!(work.work_terminal_failure(), None);
        assert_eq!(slots.snapshot().in_use, 0);
        assert!(f.task.accepted().is_none());
    }

    #[test]
    fn malformed_content_is_reported_by_the_consumer_after_custody_and_replay() {
        let f = Fixture::new(1);
        let frame = f.unit_frame(1, Bytes::from_static(b"invalid NRU1 body"), true);
        f.register(&frame);
        let first = f.registry.receive_unit(f.key, frame.clone()).unwrap();
        assert_eq!(first.facts.custody_through, 2);
        assert!(f.task.accepted().is_none());
        let duplicate = f.registry.receive_unit(f.key, frame.clone()).unwrap();
        assert_eq!(duplicate.verdict, ExchangeAdmissionVerdict::Idempotent);
        assert_eq!(duplicate.facts, first.facts);
        let receiver = f.receiver();
        let refusal = match receiver.consume_unit_for_fixture(1) {
            Err(failure) => failure.into_execution(),
            Ok(_) => panic!("malformed content was published"),
        };
        let accepted = f
            .task
            .accepted()
            .expect("consumer reported original content failure");
        assert!(
            accepted
                .originating_failure()
                .unwrap()
                .same_occurrence(&refusal)
        );
        assert!(receiver.complete_input_consumption(1).is_err());
        assert_eq!(
            f.registry.receive_unit(f.key, frame).unwrap().facts,
            first.facts
        );
        f.registry.fail_exchange_key(f.key);
    }

    #[test]
    fn receiver_retirement_keeps_preparing_responsibility_until_actual_work_exit() {
        for failed in [false, true] {
            assert_receiver_retirement_keeps_preparation(failed);
        }
    }

    fn assert_receiver_retirement_keeps_preparation(failed: bool) {
        let f = Fixture::new(1);
        let frame = f.frame(1, &[4], true);
        f.register(&frame);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let registry = f.registry.clone();
        let key = f.key;
        let child_entered = entered.clone();
        let child_release = release.clone();
        let work = std::thread::spawn(move || {
            registry.receive_unit_observing_custody(key, frame, || {
                child_entered.wait();
                child_release.wait();
            })
        });
        entered.wait();
        let owner = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        if failed {
            f.registry.fail_exchange_key(f.key);
        } else {
            f.registry.cancel_exchange_key(f.key);
        }
        assert_eq!(owner.snapshot().preparing, 1);
        assert_eq!(owner.snapshot().in_use, 1);
        assert_eq!(
            owner.facts(f.stream).unwrap().receiver_closed,
            (!failed).then_some(ExchangeCloseDisposition::Withdrawn)
        );
        release.wait();
        work.join().unwrap().unwrap();
        assert_eq!(owner.snapshot().in_use, 0);
        assert_eq!(owner.snapshot().preparing, 0);
        assert!(
            f.task.accepted().is_none(),
            "normal cleanup does not author a decode failure"
        );
    }
}
