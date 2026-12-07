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

//! The original receiver queue composed with its structural slot owner.
//! Admission, decode commit, transfer and cleanup all take instance then queue.
//! Out-of-order chunks stay in their already reserved unit until its prefix is
//! admitted; boundaries describe that same queue and never store another copy.

use super::*;
use crate::runtime::exchange_slots::{
    ExchangeSlotAdmission, ExchangeSlotError, ExchangeSlotInstance, ExchangeSlotRegistration,
};
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::io::exchange_receiver::ExchangeReceiverKey;
use crate::runtime::task::io::exchange_unit::{
    ExchangeDemandEntry, ExchangeDemandOperation, ExchangeStreamObservation, ExchangeUnitReceipt,
    ExchangeUnitReceiverFrame, ExchangeUnitStateListener,
};
use novarocks_execution_contract::ordered_retained_stream::exchange::{
    ExchangeDecodeCommit, ExchangeStreamFacts, ExchangeUnitItem, ExchangeUnitSequence,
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
    eof_failure: Arc<std::sync::OnceLock<crate::runtime::task::ExecutionFailure>>,
}

#[cfg(test)]
type EndProjectionPause = Box<dyn FnOnce(&Receiver, ExchangeUnitReceipt) + Send>;

#[derive(Default)]
pub(super) struct UnitQueue {
    entries: Vec<Option<QueuedUnit>>,
    vacant: Vec<usize>,
    pending: Vec<((ExchangeStreamIdentity, u64), usize)>,
    ready: VecDeque<usize>,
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
    chunks: std::vec::IntoIter<Chunk>,
}

#[derive(Default)]
struct UnitProgress {
    enqueued: u64,
    end: Option<ExchangeUnitSequence>,
    finished: bool,
}

impl UnitQueue {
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
            .try_reserve_exact(max_slots)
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

    pub(super) fn has_pending_transfers(&self) -> bool {
        !self.ready.is_empty()
    }

    pub(super) fn finished_senders(&self) -> usize {
        self.finished_senders
    }

    pub(super) fn ready_extent(&self) -> (usize, usize) {
        let chunks = self.ready.iter().flat_map(|index| {
            self.entries[*index]
                .as_ref()
                .expect("queued unit")
                .chunks
                .as_slice()
        });
        chunks.fold((0, 0), |(count, rows), chunk| {
            (count + 1, rows + chunk.len())
        })
    }

    pub(super) fn transfer_to(&mut self, tracker: &Arc<MemTracker>) {
        for entry in self.entries.iter_mut().flatten() {
            for chunk in entry.chunks.as_mut_slice() {
                chunk.transfer_to(tracker);
            }
        }
    }

    fn observe_end(&mut self, stream: ExchangeStreamIdentity, end: ExchangeUnitSequence) {
        // A close may already have moved the entire queue to its cleanup owner.
        if let Some(progress) = self.streams.get_mut(&stream) {
            progress.end = Some(end);
        }
    }

    fn enqueue(
        &mut self,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
        chunks: Vec<Chunk>,
    ) {
        // The still-live unique decode slot is included in max_slots.
        let index = self
            .vacant
            .pop()
            .expect("a live decode owns one preallocated position");
        self.entries[index] = Some(QueuedUnit {
            stream,
            sequence,
            chunks: chunks.into_iter(),
        });
        let key = (stream, sequence.get());
        let position = self
            .pending
            .binary_search_by_key(&key, |(key, _)| *key)
            .expect_err("only the unique unit can enter its slot");
        self.pending.insert(position, (key, index));
    }

    fn expose_prefix(&mut self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        let Some(progress) = self.streams.get_mut(&stream) else {
            return;
        };
        while let Some(next) = progress.enqueued.checked_add(1) {
            if next > facts.custody_through {
                break;
            }
            let Ok(position) = self
                .pending
                .binary_search_by_key(&(stream, next), |(key, _)| *key)
            else {
                break;
            };
            let (_, index) = self.pending.remove(position);
            self.ready.push_back(index);
            progress.enqueued = next;
        }
        if !progress.finished
            && progress
                .end
                .is_some_and(|end| end.get() <= facts.custody_through)
        {
            progress.finished = true;
            self.finished_senders += 1;
        }
    }

    fn handoff_marker(&self) -> Option<(ExchangeStreamIdentity, ExchangeUnitSequence)> {
        let index = *self.ready.front()?;
        let unit = self.entries[index].as_ref().expect("ready unit");
        (unit.chunks.len() <= 1).then_some((unit.stream, unit.sequence))
    }

    // Preserve the exhausted unit's allocation in the caller's custody until
    // the slot transaction has unlocked. No user backing is dropped here.
    fn pop_chunk(&mut self) -> (Option<SourcedExchangeChunk>, Option<QueuedUnit>) {
        let index = *self.ready.front().expect("nonempty ready queue");
        let unit = self.entries[index].as_mut().expect("ready unit");
        let chunk = unit.chunks.next().map(|chunk| SourcedExchangeChunk {
            source: Some(unit.stream.source()),
            chunk,
        });
        let exhausted = if unit.chunks.len() == 0 {
            self.ready.pop_front();
            self.vacant.push(index);
            self.entries[index].take()
        } else {
            None
        };
        (chunk, exhausted)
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
    fn observe_unit_decode(&self, event: &str, sequence: ExchangeUnitSequence) {
        // Observers may synchronize a bounded test. Never invoke one while
        // holding the queue or slot lock needed by an independent replay.
        let observer = self
            .mu
            .lock()
            .expect("exchange receiver lock")
            .test_observer
            .clone();
        emit_exchange_snapshot_marker(observer.as_deref(), || {
            format!("event={event} sequence={}", sequence.get())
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
        let mut discarded = None;
        let clear_queue = || {
            let mut st = self.mu.lock().expect("exchange receiver lock");
            st.canceled = true;
            discarded = Some((
                std::mem::take(&mut st.chunks),
                std::mem::take(&mut st.units),
            ));
        };
        if failed {
            owner
                .slots
                .retire_failed_with(clear_queue)
                .map_err(ExchangeFailure::from)?;
            drop(discarded);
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
        drop(discarded);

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

    pub(crate) fn bind_unit_receiver_with_work(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<LaneShards>,
        delivery: Option<Account>,
    ) -> Result<(), ExchangeFailure> {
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
        {
            let st = receiver.mu.lock().expect("exchange receiver lock");
            if st.canceled
                || st.expected.is_none()
                || st.expected_senders != streams.len()
                || !st.chunks.is_empty()
            {
                return Err(exchange_contract(
                    "exchange unit roster differs from its registered queue",
                ));
            }
        }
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
        let slots = self
            .unit_slots
            .register(ExchangeSlotRegistration {
                task,
                task_key: UniqueId::new(key.task_key_hi, key.task_key_lo),
                node: novarocks_execution_contract::FragmentNodeId::new(key.node_id),
                streams: streams.clone(),
                grantable_unit_bytes,
            })
            .map_err(ExchangeFailure::from)?;
        receiver.mu.lock().expect("exchange receiver lock").units = queue;
        *binding = Some(UnitReceiverOwner {
            slots,
            control,
            streams,
            observation,
            delivery,
            eof_failure: Arc::new(std::sync::OnceLock::new()),
        });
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
                slots.register_demand(entry.stream, demand)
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
        self.receive_unit_with(key, frame, |sender, bytes| {
            self.decode_chunks_for_sender(key, sender, bytes)
        })
    }

    fn receive_unit_with(
        &self,
        key: ExchangeKey,
        frame: ExchangeUnitReceiverFrame,
        decode: impl FnOnce(ExchangeSenderIdentity, &[u8]) -> Result<Vec<Chunk>, ExchangeFailure>,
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
        let deliver = || receiver.deliver_admitted_unit(&owner, frame, admission, decode);
        // The RPC caller still holds the exact live route. A replay never
        // acquires a decode permit; only the Decode arm creates new chunks.
        match &owner.observation {
            Some(observation) => observation.run(deliver),
            None => deliver(),
        }
    }
}

impl Receiver {
    fn deliver_admitted_unit(
        &self,
        owner: &UnitReceiverOwner,
        frame: ExchangeUnitReceiverFrame,
        admission: ExchangeSlotAdmission,
        decode: impl FnOnce(ExchangeSenderIdentity, &[u8]) -> Result<Vec<Chunk>, ExchangeFailure>,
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
                // A decode finishing later sees that End; one finishing earlier
                // is covered here. Admission facts can predate both transitions.
                let facts = owner.slots.facts(stream).map_err(ExchangeFailure::from)?;
                let mut state = self.mu.lock().expect("exchange receiver lock");
                if matches!(frame.item, ExchangeUnitItem::End(_))
                    && receipt.verdict
                        == crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Applied
                {
                    state.recv_request_count = state.recv_request_count.saturating_add(1);
                }
                state.units.expose_prefix(stream, facts);
                drop(state);
                self.observable.defer_notify().arm();
                Ok(receipt)
            }
            ExchangeSlotAdmission::Decode(lease) => {
                let sequence = lease.sequence();
                #[cfg(novarocks_dev_controls)]
                self.observe_unit_decode("unit_decode_begin", sequence);
                let sender = ExchangeSenderIdentity::remote_task(
                    stream.source().task_key(),
                    stream.source().sender_ordinal(),
                );
                let start = Instant::now();
                let decoded = match owner.delivery.as_ref() {
                    Some(account) => account.run_work_scope(|| decode(sender, &frame.payload)),
                    None => Ok(decode(sender, &frame.payload)),
                };
                let (mut chunks, qualification) = match decoded {
                    Ok(Ok(chunks)) => (Some(chunks), Ok(())),
                    Ok(Err(error)) => {
                        // Publish through the original Task even after a lost
                        // RPC reply. Lease destruction only returns its slot.
                        let error = error.into_execution();
                        owner.control.set_error(error.clone());
                        lease.abandon();
                        #[cfg(novarocks_dev_controls)]
                        self.observe_unit_decode("unit_decode_exited", sequence);
                        self.observable.defer_notify().arm();
                        return Err(ExchangeFailure::Execution(error));
                    }
                    Err(error) => (None, Err(error)),
                };
                #[cfg(novarocks_dev_controls)]
                let mut work_refusal = None;
                #[cfg(novarocks_dev_controls)]
                let mut node_refusal = None;
                let receipt = lease
                    .finish_publication(
                        || {
                            let account = owner.delivery.as_ref();
                            #[cfg(novarocks_dev_controls)]
                            let scope_qualified = qualification.is_ok();
                            // The original decode scope and the final Work check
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
                            if result.disposition != ExchangeDecodeCommit::Discarded {
                                let mut st = self.mu.lock().expect("exchange receiver lock");
                                let mut chunks = chunks.take().expect("authorized decoded chunks");
                                if owner.delivery.is_none()
                                    && let Some(tracker) = st.mem_tracker.as_ref()
                                {
                                    for chunk in &mut chunks {
                                        chunk.transfer_to(tracker);
                                    }
                                }
                                st.recv_request_count = st.recv_request_count.saturating_add(1);
                                let payload_bytes = frame.payload.len() as u64;
                                st.recv_payload_bytes = st
                                    .recv_payload_bytes
                                    .saturating_add(u128::from(payload_bytes));
                                if let Some(measurements) = owner.control.execution_measurements() {
                                    measurements.record_exchange_bytes(payload_bytes);
                                }
                                st.recv_deserialize_ns = st
                                    .recv_deserialize_ns
                                    .saturating_add(start.elapsed().as_nanos());
                                st.recv_chunks =
                                    st.recv_chunks.saturating_add(chunks.len() as u128);
                                st.recv_rows = st.recv_rows.saturating_add(
                                    chunks.iter().map(|chunk| chunk.len() as u128).sum::<u128>(),
                                );
                                st.units.enqueue(stream, sequence, chunks);
                                st.units.expose_prefix(stream, result.receipt.facts);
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
                                "event=unit_node_query_publish_refused execution_id={}:{}:{} destination_stage={} destination_task={} node_id={} sender_task_key={} sequence={} work_account={} node_query_limit={} node_query_committed={} requested={} required_growth={}",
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
                #[cfg(novarocks_dev_controls)]
                self.observe_unit_decode("unit_decode_exited", sequence);
                self.observable.defer_notify().arm();
                receipt
            }
        }
    }
}

impl ExchangeReceiverPin {
    pub(super) fn try_pop_unit(
        &self,
        owner: &UnitReceiverOwner,
        expected_senders: usize,
    ) -> Result<Option<SourcedExchangePopResult>, ExchangeFailure> {
        loop {
            let mut rejected_eof = None;
            let (item, exhausted) = owner
                .slots
                .consume_with_queue(
                    || self.receiver.mu.lock().expect("exchange receiver lock"),
                    |st| st.units.handoff_marker(),
                    |st| {
                        if st.canceled {
                            return Err(exchange_stopped());
                        }
                        if st.units.has_pending_transfers() {
                            let (chunk, exhausted) = st.units.pop_chunk();
                            let item =
                                chunk.map(|chunk| Some(SourcedExchangePopResult::Chunk(chunk)));
                            return Ok((item, exhausted));
                        }
                        let expected = st.expected_senders.max(expected_senders);
                        let item = (st.units.finished_senders() >= expected).then(|| {
                            SourcedExchangePopResult::Finished(ExchangeRecvStats {
                                request_received: st.recv_request_count,
                                bytes_received: st.recv_payload_bytes,
                                deserialize_ns: st.recv_deserialize_ns,
                                chunks_received: st.recv_chunks,
                                rows_received: st.recv_rows,
                            })
                        });
                        if item.is_some()
                            && let Some(work) = &owner.delivery
                        {
                            let first = st.units.local_eof.is_none();
                            let decision = st
                                .units
                                .local_eof
                                .get_or_insert_with(|| work.check_work_publication());
                            if let Err(error) = decision {
                                rejected_eof = Some((error.clone(), first));
                                return Ok((Some(None), None));
                            }
                        }
                        Ok((Some(item), None))
                    },
                )
                .map_err(ExchangeFailure::from)??;
            drop(exhausted);
            if let Some((error, first)) = rejected_eof {
                // Failure projection and Task notification can allocate or
                // enter application code, so both follow the slot transaction.
                let failure = owner
                    .eof_failure
                    .get_or_init(|| publication_failure(error).into_execution())
                    .clone();
                if first {
                    owner.control.set_error(failure.clone());
                }
                return Err(ExchangeFailure::Execution(failure));
            }
            if let Some(item) = item {
                return Ok(item);
            }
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
                    && !st.units.has_pending_transfers()
                    && st.units.pending.is_empty()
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
                receiver.try_pop_next_with_stats(1).unwrap()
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
    fn unique_decoder_attributes_to_the_receiver_and_replay_does_not_decode() {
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
                .receive_unit_with(f.key, frame.clone(), |sender, payload| {
                    // SAFETY: this layout is valid; the same allocator releases it below.
                    scratch = Some(NonNull::new(unsafe { allocator.alloc(layout) }).unwrap());
                    f.registry.decode_chunks_for_sender(f.key, sender, payload)
                })
                .unwrap();
            assert_eq!(
                new.verdict,
                crate::runtime::task::io::exchange_unit::ExchangeAdmissionVerdict::Applied
            );
        });
        let scratch = scratch.expect("the unique decode permit ran the decoder");
        let while_live = (
            receiver.snapshot().tagged_bytes,
            outside.snapshot().tagged_bytes,
        );
        outside.run(|| {
            // SAFETY: the unique original test block uses this allocator and layout.
            unsafe { allocator.dealloc(scratch.as_ptr(), layout) };
            let replay = f
                .registry
                .receive_unit_with(f.key, frame, |_, _| {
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
    fn end_admitted_during_decode_finishes_real_source_without_a_future_producer_wake() {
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
            source
                .drive(&mut DriverStep::new(&errors, &mut work, &mut values))
                .unwrap()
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
            registry.receive_unit_with(key, data, |sender, payload| {
                entered.send(()).unwrap();
                released.recv().unwrap();
                registry.decode_chunks_for_sender(key, sender, payload)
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
                assert_eq!(snapshot.decoding_positions, 0);
                let queue = receiver.mu.lock().unwrap();
                assert!(
                    queue
                        .units
                        .streams
                        .values()
                        .all(|progress| progress.end.is_none())
                );
                assert_eq!(queue.units.finished_senders(), 0);
                assert_eq!(queue.units.ready_extent().0, 1);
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
        assert_eq!(slots.snapshot().decoding, 0);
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
            receiver.try_pop_next_with_stats(1).unwrap()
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
            matches!(receiver.try_pop_next_with_stats(1).unwrap(), Some(ExchangePopResult::Chunk(chunk)) if chunk.is_empty())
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
        let work = authority
            .create_governed_work(
                novarocks_memory::ExternalRef::NONE,
                std::num::NonZeroU64::new(LIMIT).unwrap(),
            )
            .unwrap();
        let f = Fixture::with_work(
            governed_registry(),
            64 * 1024 * 1024,
            None,
            Some(work.clone()),
        );
        (f, authority, work, LIMIT)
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
            let result = receiver.try_pop_next_with_stats(1);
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
            let repeated = match receiver.try_pop_next_with_stats(1) {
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
            receiver.try_pop_next_with_stats(1),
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
        let repeated = receiver.try_pop_next_with_stats(1);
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
        assert_eq!(f.values(&f.receiver()), [11]);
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
        use arrow::buffer::{Buffer, ScalarBuffer};
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::ptr::NonNull;

        struct Body {
            pointer: NonNull<u8>,
            layout: Layout,
            allocator: Arc<AttributingAllocator<System>>,
        }
        // SAFETY: the initialized bytes are immutable after publication. The
        // owner can move and release its unique allocation on any thread.
        unsafe impl Send for Body {}
        impl AsRef<[u8]> for Body {
            fn as_ref(&self) -> &[u8] {
                // SAFETY: this owner holds the initialized bytes of this layout.
                unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.layout.size()) }
            }
        }
        impl Drop for Body {
            fn drop(&mut self) {
                // SAFETY: this is the last owner of the exact allocator layout.
                unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
            }
        }

        let (f, authority, work, limit) = governed_fixture();
        let layout = Layout::from_size_align(512, 64).unwrap();
        let actual_bytes = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as i128;
        let allocator = Arc::new(AttributingAllocator::new(System));
        let before = authority.work_memory_sample();
        let receiver = f.receiver();
        let slots = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        let mut slices = Vec::new();
        for n in 1..=128 {
            let frame = f.frame(n, &[n as i32, 0], false);
            f.register(&frame);
            f.registry
                .receive_unit_with(f.key, frame, |_, _| {
                    // SAFETY: the aligned and zero-initialized backing enters
                    // unique Body custody before any alias can be created.
                    let pointer = NonNull::new(unsafe { allocator.alloc_zeroed(layout) }).unwrap();
                    unsafe { pointer.cast::<i32>().as_ptr().write(n as i32) };
                    let bytes = Bytes::from_owner(Body {
                        pointer,
                        layout,
                        allocator: allocator.clone(),
                    });
                    let values = ScalarBuffer::new(Buffer::from(bytes), 0, 2);
                    Ok(vec![
                        Chunk::try_new_with_columns(
                            f.schema.clone(),
                            vec![Arc::new(Int32Array::new(values, None))],
                        )
                        .unwrap(),
                    ])
                })
                .unwrap();
            let Some(ExchangePopResult::Chunk(chunk)) =
                receiver.try_pop_next_with_stats(1).unwrap()
            else {
                panic!("ready unit must transfer its chunk");
            };
            slices.push(chunk.record_batch().column(0).slice(0, 1));
            assert_eq!(slots.snapshot().in_use, 0);
            if matches!(n, 8 | 128) {
                let sample = authority.work_memory_sample();
                assert_eq!(sample.active_records, before.active_records);
                assert_eq!(
                    sample.query_ordinary,
                    before.query_ordinary + i128::from(n) * actual_bytes
                );
            }
        }
        let sibling = authority
            .create_governed_work(
                novarocks_memory::ExternalRef::NONE,
                std::num::NonZeroU64::new(limit).unwrap(),
            )
            .unwrap();
        let other = Fixture::with_work(
            Arc::new(ExecutionExchangeRegistry::default()),
            64 * 1024 * 1024,
            None,
            Some(sibling.clone()),
        );
        let frame = other.frame(1, &[123], true);
        other.register(&frame);
        other.registry.receive_unit(other.key, frame).unwrap();
        assert_eq!(other.values(&other.receiver()), [123]);
        other.registry.remove_exchange_key(other.key);
        sibling.retire_after_owner_exit().unwrap();
        f.registry.remove_exchange_key(f.key);
        work.retire_after_owner_exit().unwrap();
        assert_eq!(
            authority.work_memory_sample().residual_ordinary,
            128 * actual_bytes
        );
        std::thread::spawn(move || {
            for (i, buffer) in slices.into_iter().enumerate() {
                assert_eq!(
                    buffer
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(0),
                    (i + 1) as i32,
                );
            }
        })
        .join()
        .unwrap();
        assert_eq!(allocator.snapshot().live_bytes, 0);
        let after = authority.work_memory_sample();
        assert_eq!(after.residual_ordinary, 0);
        assert_eq!(after.residual_records, 0);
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
            let original = registry.receive_unit_with(key, original_frame, |sender, payload| {
                // SAFETY: this block uses the same allocator and layout for its release.
                scratch = unsafe { allocator.alloc(layout) };
                assert!(!scratch.is_null());
                registry.decode_chunks_for_sender(key, sender, payload)
            });
            assert!(!scratch.is_null(), "the unique decoder ran");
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
        assert_eq!(slots.snapshot().decoding, 0);
        assert_eq!(slots.snapshot().in_use, 2);
        for frame in [rejected, next] {
            let reply = f
                .registry
                .receive_unit_with(f.key, frame, |_, _| panic!("query work is sealed"))
                .unwrap_err();
            assert_eq!(reply.failure_fact(), refused);
            assert_eq!(slots.snapshot().in_use, 2);
        }
        let replay = f
            .registry
            .receive_unit_with(f.key, first, |_, _| panic!("accepted replay cannot decode"))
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
        assert_eq!(f.values(&f.receiver()), [1]);
        assert_eq!(slots.snapshot().in_use, 1);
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
            .receive_unit_with(f.key, rejected, |sender, payload| {
                // SAFETY: the test frees the live allocation with this allocator and layout.
                scratch = unsafe { allocator.alloc(layout) };
                f.registry.decode_chunks_for_sender(f.key, sender, payload)
            });
        assert!(!scratch.is_null(), "the original Unit decoder allocated");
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
            .receive_unit_with(f.key, first, |_, _| panic!("accepted replay cannot decode"))
            .unwrap();
        assert_eq!(replay.verdict, ExchangeAdmissionVerdict::Idempotent);
        assert_eq!(replay.facts.custody_through, 1);
        assert_eq!(f.values(&receiver), [1]);
        assert!(receiver.try_pop_next_with_stats(1).unwrap().is_none());
        assert_eq!(slots.snapshot().in_use, 1);
        f.registry.cancel_exchange_key(f.key);
        assert_eq!(slots.snapshot().in_use, 0);
        drop(held);
        sibling.retire_after_owner_exit().unwrap();
        work.retire_after_owner_exit().unwrap();
    }

    #[test]
    fn actual_receiver_retirement_wins_over_post_decode_work_refusal() {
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
            .receive_unit_with(f.key, frame, |sender, payload| {
                // SAFETY: this block uses the same allocator and layout for its release.
                scratch = unsafe { allocator.alloc(layout) };
                assert!(!scratch.is_null());
                let chunks = f
                    .registry
                    .decode_chunks_for_sender(f.key, sender, payload)?;
                f.registry.cancel_exchange_key(f.key);
                assert_eq!(slots.snapshot().decoding, 1);
                Ok(chunks)
            })
            .unwrap();
        assert!(!scratch.is_null(), "the unique decoder ran");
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
    fn original_decode_failure_reaches_task_owner_after_unknown_reply_and_decoding_replay() {
        let f = Fixture::new(1);
        let frame = f.frame(1, &[4], false);
        f.register(&frame);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let registry = f.registry.clone();
        let key = f.key;
        let first = frame.clone();
        let child_entered = entered.clone();
        let child_release = release.clone();
        let work = std::thread::spawn(move || {
            registry.receive_unit_with(key, first, |_, _| {
                child_entered.wait();
                child_release.wait();
                Err(exchange_payload(
                    "original decoder rejected its Arrow input",
                ))
            })
        });
        entered.wait();
        // The original transport may already be unknown. The duplicate must
        // observe Decoding immediately, never run a second decoder or wait.
        let duplicate = f
            .registry
            .receive_unit_with(f.key, frame, |_, _| panic!("duplicate decoder"))
            .unwrap();
        assert_eq!(duplicate.facts.custody_through, 0);
        assert!(f.task.accepted().is_none());
        release.wait();
        let error = work.join().unwrap().unwrap_err().into_execution();
        let accepted = f
            .task
            .accepted()
            .expect("originating failure is independent of the lost reply");
        assert!(
            accepted
                .originating_failure()
                .unwrap()
                .same_occurrence(&error)
        );
        assert_eq!(
            f.registry
                .unit_slots
                .get(receiver_key(f.key))
                .unwrap()
                .snapshot()
                .decoding,
            0
        );
        f.registry.cancel_exchange_key(f.key);
    }

    #[test]
    fn receiver_retirement_keeps_decoding_responsibility_until_actual_work_exit() {
        for failed in [false, true] {
            assert_receiver_retirement_keeps_real_decode(failed);
        }
    }

    fn assert_receiver_retirement_keeps_real_decode(failed: bool) {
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
            registry.receive_unit_with(key, frame, |_, _| {
                child_entered.wait();
                child_release.wait();
                Ok(Vec::new())
            })
        });
        entered.wait();
        let owner = f.registry.unit_slots.get(receiver_key(f.key)).unwrap();
        if failed {
            f.registry.fail_exchange_key(f.key);
        } else {
            f.registry.cancel_exchange_key(f.key);
        }
        assert_eq!(owner.snapshot().decoding, 1);
        assert_eq!(owner.snapshot().in_use, 1);
        assert_eq!(
            owner.facts(f.stream).unwrap().receiver_closed,
            (!failed).then_some(ExchangeCloseDisposition::Withdrawn)
        );
        release.wait();
        work.join().unwrap().unwrap();
        assert_eq!(owner.snapshot().in_use, 0);
        assert_eq!(owner.snapshot().decoding, 0);
        assert!(
            f.task.accepted().is_none(),
            "normal cleanup does not author a decode failure"
        );
    }
}
