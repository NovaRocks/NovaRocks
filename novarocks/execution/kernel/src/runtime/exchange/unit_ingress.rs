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

//! Receive exact Unit custody and borrow its backing in the consuming driver.

use super::*;
use crate::runtime::exchange_slots::{ClaimedUnit, ExchangeSlotInstance, ExchangeSlotRegistration};
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::ExecutionFailure;
use crate::runtime::task::io::exchange_unit::{
    ExchangeDemandEntry, ExchangeDemandOperation, ExchangeStreamObservation, ExchangeUnitReceipt,
    ExchangeUnitReceiverFrame, ExchangeUnitStateListener,
};
use novarocks_execution_types::failure::{FailureProjection, memory_reason};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBatchRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{
    CancelReason, ExchangeInputOrder, FragmentNodeId, TaskConclusion, TerminationDetail,
};
use novarocks_memory::lane::LaneShards;

#[derive(Clone)]
pub(super) struct UnitReceiverOwner {
    pub(super) slots: ExchangeSlotInstance,
    control: Arc<RuntimeErrorState>,
    measurement: Option<Arc<crate::runtime::task_measurements::OperatorMeasurement>>,
    streams: Vec<ExchangeStreamIdentity>,
    expected: ExpectedReceiverSchema,
    local_eof: Arc<std::sync::OnceLock<Result<(), crate::runtime::task::ExecutionFailure>>>,
}

impl UnitReceiverOwner {
    pub(super) fn failed(&self) -> bool {
        self.control.error().is_some()
    }

    fn check_ingress(&self) -> Result<(), ExchangeFailure> {
        let Some(error) = self.control.error() else {
            return Ok(());
        };
        if self.control.task_conclusion().is_some_and(|accepted| {
            matches!(
                accepted.neutral().conclusion(),
                TaskConclusion::Terminated(TerminationDetail::Canceled(
                    CancelReason::UpstreamNoLongerNeeded
                ))
            )
        }) {
            // A normal cancellation stops the driver. The registration's
            // own signal still governs ingress and observes any later abort.
            return self
                .expected
                .creation_factory
                .observe_input_work(0)
                .map_err(ExchangeFailure::from);
        }
        Err(self.ingress_rejection(error))
    }

    pub(super) fn report_failure(&self, failure: ExchangeFailure) -> ExecutionFailure {
        let failure = failure.into_execution();
        self.control.set_error(failure.clone());
        failure
    }

    fn ingress_rejection(&self, failure: ExecutionFailure) -> ExchangeFailure {
        if failure.failure_fact().reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
            && self.control.task_identity().is_some()
        {
            // The receiving Task already has the proposal or published failure.
            // Its publication can lag this reply. Keep the originating failure
            // with that Task while the sender waits for its own Task stop.
            return super::failure::failed_route();
        }
        ExchangeFailure::Execution(failure)
    }
}

#[cfg(novarocks_dev_controls)]
pub(in crate::runtime) struct ExchangeProgress {
    observer: Arc<dyn TestEventObserver>,
    pub(in crate::runtime) origin: Instant,
}

#[cfg(novarocks_dev_controls)]
impl ExchangeProgress {
    pub(in crate::runtime) fn record(
        &self,
        event: &str,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
        details: impl FnOnce() -> String,
    ) {
        emit_unit(self.observer.as_ref(), event, stream, sequence, details);
    }
}

#[cfg(novarocks_dev_controls)]
fn emit_unit(
    observer: &dyn TestEventObserver,
    event: &str,
    stream: ExchangeStreamIdentity,
    sequence: ExchangeUnitSequence,
    details: impl FnOnce() -> String,
) {
    let destination = stream.destination();
    let execution = destination.query_execution_id();
    emit_exchange_snapshot_marker(Some(observer), || {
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
        if let Some(observer) = observer {
            emit_unit(observer.as_ref(), event, stream, sequence, details);
        }
    }

    pub(super) fn unit_owner(&self) -> Option<UnitReceiverOwner> {
        self.unit_owner
            .lock()
            .expect("exchange unit owner lock")
            .clone()
    }
    pub(super) fn retire_units(&self, failed: bool) -> Result<(), ExchangeFailure> {
        let owner = self.unit_owner();
        let chunks = {
            let mut state = self.mu.lock().expect("exchange receiver lock");
            state.canceled = true;
            std::mem::take(&mut state.chunks)
        };
        if let Some(owner) = owner {
            owner.slots.retire(failed);
            #[cfg(novarocks_dev_controls)]
            if !failed {
                let observer = self
                    .mu
                    .lock()
                    .expect("exchange receiver lock")
                    .test_observer
                    .clone();
                for stream in owner.streams {
                    if let Some(ExchangeCloseDisposition::Consumed { final_sequence }) =
                        owner.slots.stream_snapshot(stream)?.facts.receiver_closed
                    {
                        let source = stream.source().task();
                        let destination = stream.destination();
                        let execution = destination.query_execution_id();
                        emit_exchange_snapshot_marker(observer.as_deref(), || {
                            format!(
                                "event=receiver_consumed execution_id={}:{}:{} source={} source_stage={} source_task={} destination={} destination_stage={} destination_task={} node_id={} sender_ordinal={} sequence={}",
                                execution.query_id().high(),
                                execution.query_id().low(),
                                execution.attempt_id().get(),
                                source.worker_process_id(),
                                source.stage_id().get(),
                                source.task_id().get(),
                                destination.worker_process_id(),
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
        }
        drop(chunks);
        self.observable.defer_notify().arm();
        Ok(())
    }
}

impl ExecutionExchangeRegistry {
    pub fn bind_unit_receiver(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<LaneShards>,
    ) -> Result<(), ExchangeFailure> {
        self.bind_unit_receiver_with_order(
            key,
            streams,
            control,
            grantable_unit_bytes,
            observation,
            ExchangeInputOrder::Unordered,
        )
    }

    pub fn bind_unit_receiver_with_order(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        _observation: Option<LaneShards>,
        order: ExchangeInputOrder,
    ) -> Result<(), ExchangeFailure> {
        self.bind_units(key, streams, control, grantable_unit_bytes, None, order)
    }

    pub(crate) fn bind_unit_receiver_with_memory(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        memory: QueryMemoryBinding,
        order: ExchangeInputOrder,
    ) -> Result<(), ExchangeFailure> {
        self.bind_units(
            key,
            streams,
            control,
            grantable_unit_bytes,
            Some(memory),
            order,
        )
    }

    fn bind_units(
        &self,
        key: ExchangeKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<RuntimeErrorState>,
        grantable_unit_bytes: u64,
        memory: Option<QueryMemoryBinding>,
        order: ExchangeInputOrder,
    ) -> Result<(), ExchangeFailure> {
        let receiver = self
            .receivers
            .lock()
            .expect("exchange directory")
            .get(&key)
            .cloned()
            .ok_or_else(|| {
                exchange_contract("exchange Unit binding requires its registered queue")
            })?;
        let task = streams
            .first()
            .ok_or_else(|| exchange_contract("exchange Unit roster is empty"))?
            .destination();
        if control
            .task_identity()
            .is_some_and(|identity| identity != task)
        {
            return Err(exchange_contract(
                "exchange decode control names another Task",
            ));
        }
        let mut binding = receiver.unit_owner.lock().expect("exchange Unit owner");
        if binding.is_some() {
            return Err(exchange_contract(
                "exchange Unit owner is already installed",
            ));
        }
        let expected = {
            let state = receiver.mu.lock().expect("exchange receiver");
            if state.canceled || state.expected_senders != streams.len() || !state.chunks.is_empty()
            {
                return Err(exchange_contract(
                    "exchange Unit roster differs from its registered queue",
                ));
            }
            state
                .expected
                .clone()
                .ok_or_else(|| exchange_contract("exchange Unit roster has no frozen recipe"))?
        };
        let scope = memory
            .as_ref()
            .map(QueryMemoryBinding::memory_context)
            .cloned();
        let install = || {
            self.unit_slots.register(
                ExchangeSlotRegistration {
                    task,
                    task_key: UniqueId::new(key.task_key_hi, key.task_key_lo),
                    node: FragmentNodeId::new(key.node_id),
                    streams: streams.clone(),
                    grantable_unit_bytes,
                    order,
                },
                memory,
                Arc::clone(&expected.recipe),
                Arc::clone(&receiver.observable),
            )
        };
        let slots = if let Some(scope) = scope.as_ref() {
            scope.run(install).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            })?
        } else {
            install()
        }?;
        #[cfg(novarocks_dev_controls)]
        let slots = {
            let mut slots = slots;
            let state = receiver.mu.lock().expect("exchange receiver");
            if let (Some(observer), Some(origin)) = (&state.test_observer, state.observation_origin)
            {
                slots.progress = Some(Arc::new(ExchangeProgress {
                    observer: observer.clone(),
                    origin,
                }));
            }
            slots
        };
        let measurement = control
            .execution_measurements()
            .and_then(|task| task.receiver_measurement(key.node_id));
        *binding = Some(UnitReceiverOwner {
            slots,
            control,
            measurement,
            streams,
            expected,
            local_eof: Arc::default(),
        });
        drop(binding);
        let publication = if let Some(scope) = scope.as_ref() {
            scope
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause).into())
        } else {
            Ok(())
        };
        if let Err(failure) = publication {
            receiver.retire_units(true)?;
            return Err(failure);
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
        sender: novarocks_cluster_types::WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        self.unit_slots.sender_states(sender, after, limit)
    }

    fn receiver_for_unit(
        &self,
        key: ExchangeKey,
    ) -> Result<(Arc<Receiver>, UnitReceiverOwner), ExchangeFailure> {
        let receiver = self
            .receivers
            .lock()
            .expect("exchange directory")
            .get(&key)
            .cloned()
            .ok_or_else(exchange_stopped)?;
        let owner = receiver
            .unit_owner()
            .ok_or_else(|| exchange_contract("exchange Unit receiver is not installed"))?;
        Ok((receiver, owner))
    }

    pub fn register_unit_demand(
        &self,
        key: ExchangeKey,
        entry: ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, ExchangeFailure> {
        let (_receiver, owner) = self.receiver_for_unit(key)?;
        #[cfg(novarocks_dev_controls)]
        let head = match &entry.operation {
            ExchangeDemandOperation::Register(backlog) => Some((
                backlog.next_sequence,
                backlog.start_offset,
                backlog.head_wire_bytes,
            )),
            _ => None,
        };
        if !matches!(entry.operation, ExchangeDemandOperation::StopSender) {
            owner.check_ingress()?;
        }
        let result = match entry.operation {
            ExchangeDemandOperation::Register(backlog) => {
                owner.slots.register_backlog(entry.stream, backlog)
            }
            ExchangeDemandOperation::TerminalEnd(end) => owner.slots.observe_end(entry.stream, end),
            ExchangeDemandOperation::StopSender => owner.slots.stop_sender(entry.stream),
        };
        let facts = match result {
            Err(ExchangeFailure::Execution(failure)) => {
                let original = owner.report_failure(failure.into());
                return Err(owner.ingress_rejection(original));
            }
            result => result?,
        };
        #[cfg(novarocks_dev_controls)]
        if let Some((sequence, start, bytes)) = head
            && bytes > 0
            && facts
                .credit_end_offset
                .checked_sub(start)
                .is_some_and(|credit| credit >= bytes)
            && !facts.sender_stopped
            && facts.receiver_closed.is_none()
        {
            _receiver.observe_unit(
                novarocks_observation_markers::EXCHANGE_DEMAND_GRANTED,
                entry.stream,
                sequence,
                || {
                    format!(
                        " credit_end_offset={} wire_bytes={bytes}",
                        facts.credit_end_offset
                    )
                },
            );
        }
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
        let (receiver, owner) = self.receiver_for_unit(key)?;
        if frame.sender_count as usize != owner.streams.len() {
            return Err(exchange_contract(
                "exchange Unit batch sender count differs from its frozen input",
            ));
        }
        let stream = frame.stream;
        let first = frame
            .units
            .first()
            .ok_or_else(|| exchange_contract("exchange Unit batch must be nonempty"))?
            .range
            .sequence;
        let last = frame.units.last().expect("nonempty batch").range.sequence;
        let before = owner.slots.facts(stream)?;
        owner.slots.observe_received_batch(
            frame.units.len(),
            frame
                .units
                .iter()
                .map(|unit| unit.payload.len() as u64)
                .sum(),
        );
        if last.get() > before.custody_through {
            owner.check_ingress()?;
        }
        let received = || -> Result<_, ExchangeFailure> {
            if let Some(end) = frame.terminal_end {
                owner.slots.observe_end(stream, end)?;
            }
            if let Some(backlog) = frame.backlog {
                owner.slots.register_backlog(stream, backlog)?;
            }
            let mut verdict = ExchangeAdmissionVerdict::Idempotent;
            let mut bytes = 0_u64;
            let measurements = owner.control.execution_measurements();
            for unit in frame.units {
                #[cfg(novarocks_dev_controls)]
                let start = Instant::now();
                if owner
                    .slots
                    .receive(stream, unit.range, &unit.payload, measurements)?
                    == ExchangeAdmissionVerdict::Applied
                {
                    verdict = ExchangeAdmissionVerdict::Applied;
                    bytes += unit.range.wire_bytes;
                    #[cfg(novarocks_dev_controls)]
                    receiver.observe_unit(
                        novarocks_observation_markers::EXCHANGE_CUSTODY_COMMITTED,
                        stream,
                        unit.range.sequence,
                        || {
                            format!(
                                " wire_bytes={} wire_copied_bytes={} prepare_and_commit_ns={}",
                                unit.range.wire_bytes,
                                unit.range.wire_bytes,
                                start.elapsed().as_nanos()
                            )
                        },
                    );
                }
            }
            Ok((verdict, bytes))
        };
        let (verdict, bytes) = received().map_err(|failure| {
            let original = owner.report_failure(failure);
            owner.ingress_rejection(original)
        })?;
        {
            let mut state = receiver.mu.lock().expect("exchange receiver");
            state.recv_request_count = state
                .recv_request_count
                .saturating_add(u128::from(verdict == ExchangeAdmissionVerdict::Applied));
            state.recv_payload_bytes = state.recv_payload_bytes.saturating_add(u128::from(bytes));
        }
        Ok(ExchangeUnitReceipt {
            request_range: ExchangeBatchRange { first, last },
            verdict,
            facts: owner.slots.stream_snapshot(stream)?.facts,
        })
    }
}

pub(crate) struct ExchangeInputUnit {
    pub(crate) stream: ExchangeStreamIdentity,
    pub(crate) sequence: ExchangeUnitSequence,
    pub(crate) chunk: Chunk,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The consumer takes the decoded Unit and its storage by value without a heap allocation per Unit."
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
            .publish_handoffs(self.consumer, &self.through)
            .map_err(ExchangeFailure::from)?;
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

enum UnitClaim {
    Service,
    DataStep { first_poll: bool },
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
        self.poll_unit_with_owner(
            &owner,
            expected_senders,
            source,
            control,
            UnitClaim::Service,
        )
        .map(|(poll, _)| poll)
    }

    pub(crate) fn poll_data_step_unit(
        &self,
        expected_senders: usize,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
        first_poll: bool,
    ) -> Result<(ExchangeUnitPoll, bool), ExchangeFailure> {
        let owner = self.consumer_owner()?;
        self.poll_unit_with_owner(
            &owner,
            expected_senders,
            source,
            control,
            UnitClaim::DataStep { first_poll },
        )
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
        Ok(ExchangeHandoffObligation {
            receiver: Arc::clone(&self.receiver),
            slots: self.consumer_owner()?.slots,
            consumer: self.consumer,
            through,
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
        claim: UnitClaim,
    ) -> Result<(ExchangeUnitPoll, bool), ExchangeFailure> {
        if let Some(original) = owner.control.error() {
            return Err(ExchangeFailure::Execution(original));
        }
        control.checkpoint(0).map_err(|error| {
            ExchangeFailure::Execution(owner.control.error().unwrap_or_else(|| error.into()))
        })?;
        let claimed = match claim {
            UnitClaim::DataStep { first_poll } => {
                owner
                    .slots
                    .claim_for_data_step(self.consumer, source, first_poll)
            }
            UnitClaim::Service => owner
                .slots
                .claim(self.consumer, source)
                .map(|unit| (unit, false)),
        };
        if let Err(ExchangeFailure::Execution(failure)) = &claimed {
            owner.control.set_error(failure.clone());
        }
        let (unit, end_data_step) = claimed?;
        let Some(ClaimedUnit {
            stream,
            sequence,
            payload,
        }) = unit
        else {
            if end_data_step {
                return Ok((ExchangeUnitPoll::Pending, true));
            }
            return self.poll_unit_eof(owner, expected_senders).map(|end| {
                (
                    end.map_or(ExchangeUnitPoll::Pending, ExchangeUnitPoll::Finished),
                    false,
                )
            });
        };
        let actual_decode = owner.slots.observe_decoder();
        #[cfg(novarocks_dev_controls)]
        self.receiver.observe_unit(
            novarocks_observation_markers::EXCHANGE_DECODE_BEGIN,
            stream,
            sequence,
            || format!(" wire_bytes={}", payload.as_slice().len()),
        );
        let started = Instant::now();
        let decode = || {
            online_unit::decode_aligned(
                &owner.expected.recipe,
                &payload,
                &owner.expected.chunk_schema,
                owner.expected.creation_factory.as_ref(),
                control,
            )
        };
        let decoded = owner.slots.in_task_memory(decode).and_then(|result| result);
        let decode_ns = started.elapsed().as_nanos();
        drop(payload);
        drop(actual_decode);
        #[cfg(novarocks_dev_controls)]
        self.receiver.observe_unit(
            novarocks_observation_markers::EXCHANGE_DECODE_EXITED,
            stream,
            sequence,
            || match &decoded {
                Ok(unit) => format!(
                    " rows={} decode_ns={decode_ns} codec_body_copied_bytes={}",
                    unit.chunk.len(),
                    unit.body_copied_bytes
                ),
                Err(_) => format!(" decode_ns={decode_ns} outcome=failed"),
            },
        );
        let decoded = match decoded {
            Ok(unit) => unit,
            Err(failure) => {
                let original = owner
                    .control
                    .error()
                    .unwrap_or_else(|| failure.into_execution());
                #[cfg(novarocks_dev_controls)]
                if let Some(scope) = owner.slots.memory_context() {
                    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
                    let fact = original.failure_fact();
                    let detail = original.safe_detail_for_fact(fact);
                    if let Some(limit) = LocalMemoryLimitFacts::from_failure(fact, detail.as_str())
                    {
                        self.receiver.observe_unit(
                            novarocks_observation_markers::EXCHANGE_QUERY_MEMORY_REFUSED,
                            stream,
                            sequence,
                            || {
                                let mut detail = format!(
                                    " query_generation={} query_memory_limit_per_node={} allocated={} requested={}",
                                    scope.query().generation(),
                                    limit.limit_bytes,
                                    limit.allocated_bytes,
                                    fact.resource().and_then(|facts| facts.requested).expect("decoded memory request"),
                                );
                                if let Some(growth) = fact.resource().and_then(|facts| facts.required_growth) {
                                    use std::fmt::Write;
                                    write!(&mut detail, " required_growth={growth}").expect("format numeric growth");
                                }
                                detail
                            },
                        );
                    }
                }
                owner.control.set_error(original.clone());
                self.receiver.observable.defer_notify().arm();
                return Err(ExchangeFailure::Execution(original));
            }
        };
        let mut state = self.receiver.mu.lock().expect("exchange receiver");
        if state.canceled {
            return Err(exchange_stopped());
        }

        state.recv_deserialize_ns = state.recv_deserialize_ns.saturating_add(decode_ns);
        state.recv_chunks = state.recv_chunks.saturating_add(1);
        state.recv_rows = state.recv_rows.saturating_add(decoded.chunk.len() as u128);
        if let Some(measurement) = &owner.measurement {
            measurement.received_rows(decoded.chunk.len() as u64);
        }
        Ok((
            ExchangeUnitPoll::Unit(ExchangeInputUnit {
                stream,
                sequence,
                chunk: decoded.chunk,
            }),
            end_data_step,
        ))
    }

    fn poll_unit_eof(
        &self,
        owner: &UnitReceiverOwner,
        expected_senders: usize,
    ) -> Result<Option<ExchangeRecvStats>, ExchangeFailure> {
        let (_, finished, _, _) = owner.slots.status(self.consumer);
        let state = self.receiver.mu.lock().expect("exchange receiver");
        if state.canceled {
            return Err(exchange_stopped());
        }
        if !state.chunks.is_empty() || finished != state.expected_senders.max(expected_senders) {
            return Ok(None);
        }
        let eof = owner.local_eof.get_or_init(|| {
            if let Some(scope) = owner.slots.memory_context() {
                return scope
                    .check_limit()
                    .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause));
            }
            Ok(())
        });
        if let Err(failure) = eof {
            drop(state);
            owner.control.set_error(failure.clone());
            return Err(ExchangeFailure::Execution(failure.clone()));
        }
        Ok(Some(ExchangeRecvStats {
            request_received: state.recv_request_count,
            bytes_received: state.recv_payload_bytes,
            deserialize_ns: state.recv_deserialize_ns,
            chunks_received: state.recv_chunks,
            rows_received: state.recv_rows,
        }))
    }

    pub(super) fn try_pop_unit(
        &self,
        expected_senders: usize,
    ) -> Result<Option<SourcedExchangePopResult>, ExchangeFailure> {
        let owner = self.consumer_owner()?;
        match self
            .poll_unit_with_owner(
                &owner,
                expected_senders,
                None,
                &ReceiverControl(&owner.control),
                UnitClaim::Service,
            )?
            .0
        {
            ExchangeUnitPoll::Unit(unit) => {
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
        if !matches!(owner.local_eof.get(), Some(Ok(()))) {
            return Err(exchange_contract(
                "exchange input has not returned EOF for its exact End prefix",
            ));
        }
        owner.slots.complete()
    }
}
