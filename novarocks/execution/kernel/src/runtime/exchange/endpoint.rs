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
//! One Task input's receive endpoint: roster, credit window, custody and close.
//!
//! The node execution owns it. It is complete when built, and it alone answers
//! deliveries and demand registrations for its streams, before and after the
//! Task retires.

// Design: ADR-0311 (docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use novarocks_execution_types::exchange_stream::{
    ExchangeAdmissionVerdict, ExchangeBatchRange, ExchangeStreamFacts, ExchangeUnitCloseDisposition,
};
use novarocks_execution_types::failure::{FailureProjection, memory_reason};
use novarocks_execution_types::{
    CancelReason, ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeInputOrder,
    ExchangeStreamClose, ExchangeStreamIdentity, FragmentNodeId, InboundExchangeIndex,
    TaskConclusion, TerminationDetail,
};
use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};

use super::failure::{contract as exchange_contract, failed_route};
use super::{ExchangeFailure, ExchangeKey, ExchangeRecvStats, online_unit};
use crate::exec::chunk::ChunkSchemaRef;
use crate::exec::pipeline::operator::InputConstructionFactory;
use crate::runtime::exchange_slots::{Window, WindowPolicy};
use crate::runtime::observable::Observable;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::ExecutionFailure;
use crate::runtime::task::io::exchange_unit::{
    EXCHANGE_ROUTE_FAILURE_STOP, ExchangeDemandEntry, ExchangeDemandOperation,
    ExchangeStreamObservation, ExchangeUnitReceipt, ExchangeUnitReceiverFrame,
};
use crate::runtime::task_measurements::OperatorMeasurement;

mod consumer;
#[cfg(novarocks_dev_controls)]
mod events;
mod factory;
#[cfg(test)]
pub(crate) mod fixture;
pub use consumer::ExchangeReceiverPin;
pub(crate) use consumer::{ExchangeInputHandoff, ExchangeInputUnit, ExchangeUnitPoll};
#[cfg(novarocks_dev_controls)]
pub use events::ExchangeEndpointObserver;
use factory::FactoryCore;
pub use factory::{ExchangeEndpointFactory, ExchangeFlowSnapshot};

/// The state of one merge stream whose cursor has been spent. A pending
/// head can require publication of the current page before it can be funded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MergeHead {
    Ready,
    End,
    Pending { handoff_needed: bool },
}

/// How the execution job closes its Task's inputs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointClose {
    Normal,
    FailureStop,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::runtime) enum Gate {
    Open,
    Closed,
    FailureStopped,
}

/// Why the endpoint refused a request.
#[derive(Clone, Debug)]
pub enum ExchangeRefusal {
    /// The stream or its sender count is not in this input's frozen roster.
    Route,
    /// The receiving Task or its node execution stopped without a normal end.
    FailureStopped,
    /// This very request failed; the receiving Task already has the failure.
    Failed(ExchangeFailure),
}

/// No receiver holds the named route.
pub const EXCHANGE_ROUTE_NOT_HELD: FailureFact = FailureFact::new(
    FailureClass::Invariant,
    FailureReason::new(domain::EXCHANGE, std::num::NonZeroU16::new(460).unwrap()),
);

impl FailureProjection for ExchangeRefusal {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Route => EXCHANGE_ROUTE_NOT_HELD,
            Self::FailureStopped => EXCHANGE_ROUTE_FAILURE_STOP,
            Self::Failed(failure) => failure.failure_fact(),
        }
    }
}

impl std::fmt::Display for ExchangeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Route => f.write_str("exchange stream is not in the receiver's frozen roster"),
            Self::FailureStopped => f.write_str("exchange receiver stopped without a normal end"),
            Self::Failed(failure) => failure.fmt(f),
        }
    }
}

impl std::error::Error for ExchangeRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(failure) => Some(failure),
            _ => None,
        }
    }
}

/// Everything one endpoint is built from.
pub struct ExchangeEndpointInput {
    pub key: ExchangeKey,
    pub inbound: Arc<InboundExchangeIndex>,
    pub order: ExchangeInputOrder,
    pub wire_schema: ChunkSchemaRef,
    pub local_schema: ChunkSchemaRef,
    pub creation_factory: Arc<dyn InputConstructionFactory>,
    pub control: Arc<RuntimeErrorState>,
    pub memory: Option<QueryMemoryBinding>,
    #[cfg(novarocks_dev_controls)]
    pub observer: Option<ExchangeEndpointObserver>,
}

/// What only a receiving endpoint needs. Closing drops the endpoint's own
/// reference; a copy already in progress keeps its reference until it ends.
pub(in crate::runtime) struct Intake {
    pub(in crate::runtime) recipe: Arc<online_unit::ExchangeRecipe>,
    pub(super) local_schema: ChunkSchemaRef,
    pub(super) creation_factory: Arc<dyn InputConstructionFactory>,
    pub(in crate::runtime) control: Arc<RuntimeErrorState>,
    memory: Option<QueryMemoryBinding>,
}

impl Intake {
    pub(in crate::runtime) fn in_task_memory<T>(
        &self,
        step: impl FnOnce() -> T,
    ) -> Result<T, ExchangeFailure> {
        if let Some(binding) = &self.memory {
            let value = binding.run_attributed(step)?;
            return binding
                .check_live_limit()
                .map(|()| value)
                .map_err(Into::into);
        }
        Ok(step())
    }

    pub(super) fn memory_context(&self) -> Option<&novarocks_memory::MemoryTrackingContext> {
        Some(self.memory.as_ref()?.memory_context())
    }

    /// Whether the Task ended in a way that takes no more input. A Task that
    /// is merely no longer needed keeps receiving until its job closes it.
    fn stopped_by_failure(&self) -> bool {
        self.control.error().is_some()
            && !self.control.task_conclusion().is_some_and(|accepted| {
                matches!(
                    accepted.neutral().conclusion(),
                    TaskConclusion::Terminated(TerminationDetail::Canceled(
                        CancelReason::UpstreamNoLongerNeeded
                    ))
                )
            })
    }

    /// Give the Task the failure this request caused, then answer the sender.
    pub(in crate::runtime) fn refuse(&self, failure: ExchangeFailure) -> ExchangeRefusal {
        let failure = failure.into_execution();
        self.control.set_error(failure.clone());
        if failure.failure_fact().reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
            && self.control.task_identity().is_some()
        {
            // The receiving Task owns this failure and may publish it after
            // this reply. The sender waits for its own Task to be stopped.
            return ExchangeRefusal::Failed(failed_route());
        }
        ExchangeRefusal::Failed(ExchangeFailure::Execution(failure))
    }

    /// Answer a sender that only announced what it holds. A broken contract
    /// is the sender's to report, as this Task has not lost any input by it.
    /// A failure of this Task's own work still ends the Task.
    pub(in crate::runtime) fn refuse_announcement(
        &self,
        failure: ExchangeFailure,
    ) -> ExchangeRefusal {
        match failure {
            ExchangeFailure::Source(_) => ExchangeRefusal::Failed(failure),
            ExchangeFailure::Execution(_) => self.refuse(failure),
        }
    }

    /// A delivery is refused as a whole, including what it announced.
    fn refuse_delivery(&self, refusal: ExchangeRefusal) -> ExchangeRefusal {
        match refusal {
            ExchangeRefusal::Failed(failure @ ExchangeFailure::Source(_)) => self.refuse(failure),
            refusal => refusal,
        }
    }
}

pub(in crate::runtime) struct EndpointState {
    pub(in crate::runtime) gate: Gate,
    pub(in crate::runtime) window: Window,
    intake: Option<Arc<Intake>>,
    /// Final facts in roster order, meaningful once the gate is Closed.
    finals: Box<[ExchangeStreamFacts]>,
    pub(super) stats: ExchangeRecvStats,
}

impl EndpointState {
    pub(in crate::runtime) fn check_consumer(&self) -> Result<(), ExchangeFailure> {
        if self.gate != Gate::Open {
            return Err(super::exchange_stopped());
        }
        let intake = self.intake.as_ref().expect("an open endpoint has intake");
        if let Some(failure) = intake.control.error() {
            return Err(ExchangeFailure::Execution(failure));
        }
        if intake.control.is_stopped() {
            return Err(super::exchange_stopped());
        }
        self.window.check_refusal()
    }

    /// The intake of an open endpoint.
    pub(in crate::runtime) fn open_intake(&self) -> Option<Arc<Intake>> {
        (self.gate == Gate::Open)
            .then(|| self.intake.clone())
            .flatten()
    }
}

/// A unique transfer from the endpoint to either blocking Task cleanup or
/// the local merge source. A copy already in flight keeps its own intake.
struct DetachedInput {
    queue: Window,
    _intake: Arc<Intake>,
}

struct ClosedInput {
    retired: DetachedInput,
    changed: Vec<(ExchangeStreamIdentity, ExchangeStreamFacts)>,
    copying: Option<usize>,
    how: EndpointClose,
}

pub(in crate::runtime) enum Admission {
    Open(Arc<Intake>),
    Closed(ExchangeStreamFacts),
}

pub struct ExchangeReceiveEndpoint {
    key: ExchangeKey,
    delivery: ExchangeDeliveryRequirement,
    inbound: Arc<InboundExchangeIndex>,
    state: Mutex<EndpointState>,
    pub(in crate::runtime) max_unit_bytes: u64,
    pub(in crate::runtime) window_bytes: u64,
    pub(in crate::runtime) policy: WindowPolicy,
    pub(in crate::runtime) preparing: AtomicUsize,
    pub(in crate::runtime) decoding: AtomicUsize,
    pub(super) next_consumer: AtomicU64,
    pub(super) local_eof: OnceLock<Result<(), ExecutionFailure>>,
    pub(super) measurement: Option<Arc<OperatorMeasurement>>,
    pub(in crate::runtime) observable: Arc<Observable>,
    factory: Weak<FactoryCore>,
    #[cfg(novarocks_dev_controls)]
    pub(in crate::runtime) observer: Option<ExchangeEndpointObserver>,
}

impl std::fmt::Debug for ExchangeReceiveEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeReceiveEndpoint")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl Drop for ExchangeReceiveEndpoint {
    fn drop(&mut self) {
        if let Some(factory) = self.factory.upgrade() {
            factory.forget(self);
        }
    }
}

impl ExchangeEndpointFactory {
    /// Build one complete endpoint. Nobody else can reach it until the caller
    /// hands it on, so a failure leaves nothing to withdraw.
    pub fn create(
        &self,
        input: ExchangeEndpointInput,
    ) -> Result<Arc<ExchangeReceiveEndpoint>, ExchangeFailure> {
        let ExchangeEndpointInput {
            key,
            inbound,
            order,
            wire_schema,
            local_schema,
            creation_factory,
            control,
            memory,
            #[cfg(novarocks_dev_controls)]
            observer,
        } = input;
        if control
            .task_identity()
            .is_some_and(|identity| identity != key.task)
        {
            return Err(exchange_contract(
                "exchange decode control names another Task",
            ));
        }
        check_schemas(&wire_schema, &local_schema, creation_factory.as_ref())?;
        let recipe = online_unit::prepare_recipe(&wire_schema, &[], creation_factory.as_ref())?;
        let (node, _) = inbound
            .find(FragmentNodeId::new(key.node_id))
            .ok_or_else(|| exchange_contract("exchange input has no frozen source roster"))?;
        let streams = node
            .sources()
            .iter()
            .map(|source| ExchangeStreamIdentity::try_new(*source, key.task, node.node_id()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(exchange_contract)?;
        let senders = streams.len();
        let delivery = node.delivery();
        let measurement = control
            .execution_measurements()
            .and_then(|task| task.receiver_measurement(key.node_id));
        let context = memory
            .as_ref()
            .map(|memory| memory.memory_context().clone());
        let build = || {
            let intake = Intake {
                recipe,
                local_schema,
                creation_factory,
                control,
                memory,
            };
            (Window::new(streams), Arc::new(intake))
        };
        let (window, intake) = match context {
            Some(context) => context.run(build).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            })?,
            None => build(),
        };
        #[cfg(novarocks_dev_controls)]
        let initial = window.initial_occupancy();
        // The answers after closing belong to the process, not to the Task.
        let endpoint = self.core.run_service(|| {
            Arc::new(ExchangeReceiveEndpoint {
                key,
                delivery,
                inbound,
                state: Mutex::new(EndpointState {
                    gate: Gate::Open,
                    window,
                    intake: Some(Arc::clone(&intake)),
                    finals: vec![ExchangeStreamFacts::default(); senders].into_boxed_slice(),
                    stats: ExchangeRecvStats::default(),
                }),
                max_unit_bytes: self.core.limits.max_unit_payload_bytes() as u64,
                window_bytes: self.core.limits.receive_window_bytes() as u64,
                policy: WindowPolicy::for_order(order),
                preparing: AtomicUsize::new(0),
                decoding: AtomicUsize::new(0),
                next_consumer: AtomicU64::new(0),
                local_eof: OnceLock::new(),
                measurement,
                observable: Arc::new(Observable::new()),
                factory: Arc::downgrade(&self.core),
                #[cfg(novarocks_dev_controls)]
                observer,
            })
        });
        #[cfg(novarocks_dev_controls)]
        endpoint.observe_open(senders, initial);
        self.core.observe(&endpoint);
        if let Some(context) = intake.memory_context() {
            context
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(context, cause))?;
        }
        Ok(endpoint)
    }
}

/// Wire and local layouts pair columns by position. Only the root may widen
/// from non-null on the wire to nullable locally.
fn check_schemas(
    wire: &ChunkSchemaRef,
    local: &ChunkSchemaRef,
    creation: &dyn InputConstructionFactory,
) -> Result<(), ExchangeFailure> {
    if !wire.is_typed() || !local.is_typed() {
        return Err(exchange_contract(
            "exchange receiver requires complete frozen wire and local schemas",
        ));
    }
    if wire.slots().len() != local.slots().len() {
        return Err(exchange_contract(
            "exchange wire and local schema widths differ",
        ));
    }
    for (wire, local) in wire.slots().iter().zip(local.slots()) {
        creation.observe_input_work(1)?;
        if wire.slot_id() != local.slot_id()
            || (wire.nullable() && !local.nullable())
            || !wire
                .typed_binding()
                .borrowed()
                .same_physical_binding_ignoring_root_nullability_observed(
                    local.typed_binding().borrowed(),
                    || {
                        creation
                            .observe_input_work(1)
                            .map_err(ExchangeFailure::from)
                    },
                )?
        {
            return Err(exchange_contract(
                "exchange wire and local bindings differ beyond root nullability widening",
            ));
        }
    }
    Ok(())
}

impl ExchangeReceiveEndpoint {
    pub fn key(&self) -> ExchangeKey {
        self.key
    }

    pub fn delivery(&self) -> ExchangeDeliveryRequirement {
        self.delivery
    }

    fn roster(&self) -> &novarocks_execution_types::ExchangeInbound {
        self.inbound
            .find(FragmentNodeId::new(self.key.node_id))
            .expect("the endpoint was built from this roster")
            .0
    }

    pub fn expected_senders(&self) -> usize {
        self.roster().sources().len()
    }

    pub fn sources(&self) -> &[novarocks_execution_types::ExchangeSource] {
        self.roster().sources()
    }

    pub fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.observable)
    }

    pub(in crate::runtime) fn state(&self) -> MutexGuard<'_, EndpointState> {
        self.state.lock().expect("exchange endpoint")
    }

    pub(in crate::runtime) fn count(&self, record: impl FnOnce(&FactoryCore)) {
        if let Some(factory) = self.factory.upgrade() {
            record(&factory);
        }
    }

    /// The caller has released the state lock.
    pub(in crate::runtime) fn publish(
        &self,
        stream: ExchangeStreamIdentity,
        facts: ExchangeStreamFacts,
    ) {
        self.count(|factory| factory.publish(stream, facts));
        self.observable.defer_notify().arm();
    }

    /// Match the request against the frozen roster before looking at any
    /// state, so a stranger never learns how a stream ended.
    fn check_roster(
        &self,
        stream: ExchangeStreamIdentity,
        sender_count: Option<u32>,
    ) -> Result<(), ExchangeRefusal> {
        let source = stream.source();
        let roster = self.roster();
        if stream.destination() != self.key.task
            || stream.destination_node() != roster.node_id()
            || roster.source_by_task(source.task()) != Some(source)
            || sender_count.is_some_and(|count| count != roster.expected_sender_count().get())
        {
            return Err(ExchangeRefusal::Route);
        }
        Ok(())
    }

    /// State comes before every check of the request's content.
    pub(in crate::runtime) fn admit(
        &self,
        state: &EndpointState,
        stream: ExchangeStreamIdentity,
    ) -> Result<Admission, ExchangeRefusal> {
        match state.gate {
            Gate::Closed => Ok(Admission::Closed(
                state.finals[stream.source().sender_ordinal() as usize],
            )),
            Gate::FailureStopped => Err(ExchangeRefusal::FailureStopped),
            Gate::Open => {
                let intake = state.intake.as_ref().expect("an open endpoint has intake");
                if intake.stopped_by_failure() {
                    return Err(ExchangeRefusal::FailureStopped);
                }
                Ok(Admission::Open(Arc::clone(intake)))
            }
        }
    }

    fn current_facts(
        &self,
        stream: ExchangeStreamIdentity,
    ) -> Result<ExchangeStreamFacts, ExchangeRefusal> {
        let state = self.state();
        Ok(match self.admit(&state, stream)? {
            Admission::Closed(facts) => facts,
            Admission::Open(_) => state.window.facts(stream),
        })
    }

    /// Take custody of what the frame carries and answer with the state the
    /// stream has once that is done.
    pub fn deliver(
        &self,
        frame: ExchangeUnitReceiverFrame,
    ) -> Result<ExchangeUnitReceipt, ExchangeRefusal> {
        let stream = frame.stream;
        self.check_roster(stream, Some(frame.sender_count))?;
        let intake = {
            let state = self.state();
            match self.admit(&state, stream)? {
                Admission::Open(intake) => Some(intake),
                Admission::Closed(_) => None,
            }
        };
        let Some((first, last)) = frame
            .units
            .first()
            .zip(frame.units.last())
            .map(|(first, last)| (first.range.sequence, last.range.sequence))
        else {
            let failure = exchange_contract("exchange Unit batch must be nonempty");
            return Err(match intake {
                Some(intake) => intake.refuse(failure),
                None => ExchangeRefusal::Failed(failure),
            });
        };
        self.count(|factory| {
            let bytes = frame.units.iter().map(|unit| unit.payload.len() as u64);
            factory.data_calls.fetch_add(1, Ordering::Relaxed);
            factory
                .data_units
                .fetch_add(frame.units.len() as u64, Ordering::Relaxed);
            factory
                .data_wire_bytes
                .fetch_add(bytes.sum(), Ordering::Relaxed);
        });
        let mut verdict = ExchangeAdmissionVerdict::Idempotent;
        if let Some(intake) = intake {
            // Check what the frame announces before copying any of its data.
            if let Some(end) = frame.terminal_end {
                self.observe_end(stream, end)
                    .map_err(|refusal| intake.refuse_delivery(refusal))?;
            }
            if let Some(backlog) = frame.backlog {
                self.register_backlog(stream, backlog)
                    .map_err(|refusal| intake.refuse_delivery(refusal))?;
            }
            let mut bytes = 0_u64;
            for unit in frame.units {
                #[cfg(novarocks_dev_controls)]
                let start = std::time::Instant::now();
                if !self.take_custody(stream, unit.range, &unit.payload)? {
                    continue;
                }
                verdict = ExchangeAdmissionVerdict::Applied;
                bytes += unit.range.wire_bytes;
                #[cfg(novarocks_dev_controls)]
                self.observe_unit(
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
            if verdict == ExchangeAdmissionVerdict::Applied {
                let mut state = self.state();
                state.stats.request_received += 1;
                state.stats.bytes_received += u128::from(bytes);
            }
        }
        Ok(ExchangeUnitReceipt {
            request_range: ExchangeBatchRange { first, last },
            verdict,
            facts: self.current_facts(stream)?,
        })
    }

    /// Record announced data or the stream's End without carrying a Unit.
    pub fn register(
        &self,
        entry: ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, ExchangeRefusal> {
        let stream = entry.stream;
        self.check_roster(stream, None)?;
        #[cfg(novarocks_dev_controls)]
        let head = match &entry.operation {
            ExchangeDemandOperation::Register(backlog) if backlog.head_wire_bytes > 0 => Some((
                backlog.next_sequence,
                backlog.start_offset,
                backlog.head_wire_bytes,
            )),
            _ => None,
        };
        match entry.operation {
            ExchangeDemandOperation::Register(backlog) => self.register_backlog(stream, backlog)?,
            ExchangeDemandOperation::TerminalEnd(end) => self.observe_end(stream, end)?,
        }
        let facts = self.current_facts(stream)?;
        #[cfg(novarocks_dev_controls)]
        if let Some((sequence, start, bytes)) = head
            && facts
                .credit_end_offset
                .checked_sub(start)
                .is_some_and(|credit| credit >= bytes)
            && facts.receiver_closed.is_none()
        {
            self.observe_unit(
                novarocks_observation_markers::EXCHANGE_DEMAND_GRANTED,
                stream,
                sequence,
                || {
                    format!(
                        " credit_end_offset={} wire_bytes={bytes}",
                        facts.credit_end_offset
                    )
                },
            );
        }
        Ok(ExchangeStreamObservation { stream, facts })
    }

    /// List this input's open streams from one source process.
    pub fn visit_open_streams(
        &self,
        source: novarocks_cluster_types::WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        mut visit: impl FnMut(ExchangeStreamObservation),
    ) {
        let state = self.state();
        if state.gate != Gate::Open {
            return;
        }
        for (stream, facts) in state.window.stream_facts() {
            if stream.source().task().worker_process_id() == source
                && after.is_none_or(|after| stream > after)
            {
                visit(ExchangeStreamObservation { stream, facts });
            }
        }
    }

    /// The first stream of a strict input that was not consumed to its End.
    /// `None` also when the input never demanded all its data.
    pub fn unconsumed_required_stream(&self) -> Option<ExchangeStreamClose> {
        if self.delivery != ExchangeDeliveryRequirement::MustDrain {
            return None;
        }
        self.stream_closes()
            .into_iter()
            .find(|close| close.disposition == ExchangeCloseDisposition::Withdrawn)
    }

    /// How each stream ended, or would end if the input closed now.
    pub fn stream_closes(&self) -> Vec<ExchangeStreamClose> {
        let state = self.state();
        self.sources()
            .iter()
            .enumerate()
            .map(|(ordinal, source)| {
                let stream = ExchangeStreamIdentity::try_new(
                    *source,
                    self.key.task,
                    FragmentNodeId::new(self.key.node_id),
                )
                .expect("the endpoint was built from this roster");
                let facts = match state.gate {
                    Gate::Closed => state.finals[ordinal],
                    _ if state.intake.is_none() => ExchangeStreamFacts::default(),
                    _ => state.window.facts(stream),
                };
                ExchangeStreamClose {
                    stream,
                    disposition: match facts.receiver_closed {
                        Some(ExchangeUnitCloseDisposition::Consumed { final_sequence }) => {
                            ExchangeCloseDisposition::Consumed { final_sequence }
                        }
                        _ => ExchangeCloseDisposition::Withdrawn,
                    },
                }
            })
            .collect()
    }

    pub fn is_open(&self) -> bool {
        self.state().gate == Gate::Open
    }

    pub fn is_normally_closed(&self) -> bool {
        self.state().gate == Gate::Closed
    }

    /// Fixed-size fields that a closed endpoint keeps to answer replays.
    /// Allocator overhead is not included.
    pub fn retained_bytes_estimate(&self) -> usize {
        size_of::<Self>()
            + self.expected_senders()
                * (size_of::<novarocks_execution_types::ExchangeSource>()
                    + size_of::<ExchangeStreamFacts>())
    }

    /// Close on behalf of the Task's execution job. This may run long
    /// destructors, so it belongs in the job's blocking cleanup.
    pub fn shut(&self, how: EndpointClose) {
        let closed = self.detach(&mut self.state(), how);
        if let Some(closed) = closed {
            drop(self.publish_close(closed));
        }
    }

    /// Taking the intake and queue is one decision. A prior local withdrawal
    /// owns both already, including when the Task closes during a late copy.
    fn detach(&self, state: &mut EndpointState, how: EndpointClose) -> Option<ClosedInput> {
        let intake = state.intake.take()?;
        let opened = state.gate == Gate::Open;
        if opened {
            state.gate = match how {
                EndpointClose::Normal => Gate::Closed,
                EndpointClose::FailureStop => Gate::FailureStopped,
            };
        }
        let changed = if opened && how == EndpointClose::Normal {
            state.window.settle_finals(&mut state.finals)
        } else {
            Vec::new()
        };
        Some(ClosedInput {
            retired: DetachedInput {
                queue: state.window.take_queue(),
                _intake: intake,
            },
            changed,
            copying: opened.then(|| self.preparing.load(Ordering::Acquire)),
            how,
        })
    }

    /// Publish before releasing the first queued payload, outside the lock.
    fn publish_close(&self, closed: ClosedInput) -> DetachedInput {
        if let Some(copying) = closed.copying {
            self.log_close(closed.how, copying);
        }
        self.observable.defer_notify().arm();
        for (stream, facts) in closed.changed {
            self.publish(stream, facts);
            #[cfg(novarocks_dev_controls)]
            self.observe_consumed(stream, facts);
        }
        closed.retired
    }

    /// Stop the endpoint because its node execution ended without a normal
    /// close. The execution job still owes the queue's destruction.
    pub fn fail_stop(&self) {
        let copying = {
            let mut state = self.state();
            if state.gate == Gate::FailureStopped {
                return;
            }
            state.gate = Gate::FailureStopped;
            self.preparing.load(Ordering::Acquire)
        };
        self.log_close(EndpointClose::FailureStop, copying);
        self.observable.defer_notify().arm();
    }

    fn log_close(&self, how: EndpointClose, copying: usize) {
        tracing::info!(
            task = %self.key.task,
            node_id = self.key.node_id,
            reason = match how {
                EndpointClose::Normal => "normal",
                EndpointClose::FailureStop => "failure_stop",
            },
            streams = self.expected_senders(),
            copying,
            "exchange receive endpoint closed"
        );
    }

    /// `None` when the endpoint is busy; the caller reports no snapshot then.
    pub(super) fn try_add_flow(&self, snapshot: &mut ExchangeFlowSnapshot) -> Option<()> {
        let state = self.state.try_lock().ok()?;
        let (granted, queued) = state.window.held_bytes();
        snapshot.live_instances += 1;
        snapshot.closed_instances += usize::from(state.gate != Gate::Open);
        snapshot.granted_not_received_bytes =
            snapshot.granted_not_received_bytes.checked_add(granted)?;
        snapshot.received_not_claimed_bytes =
            snapshot.received_not_claimed_bytes.checked_add(queued)?;
        snapshot.max_instance_window_used_bytes = snapshot
            .max_instance_window_used_bytes
            .max(granted + queued);
        snapshot.decoding += self.decoding.load(Ordering::Acquire);
        snapshot.preparing += self.preparing.load(Ordering::Acquire);
        snapshot.pending_demands += state.window.pending_demands();
        Some(())
    }

    /// Diagnostic only: the source operator prints it while it waits.
    pub fn snapshot(&self) -> ExchangeEndpointSnapshot {
        let state = self.state();
        ExchangeEndpointSnapshot {
            expected_senders: self.expected_senders(),
            finished_senders: state.window.drained_streams(),
            queued_units: state.window.ready_units(),
            canceled: state.gate != Gate::Open,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ExchangeEndpointSnapshot {
    pub expected_senders: usize,
    pub finished_senders: usize,
    pub queued_units: usize,
    pub canceled: bool,
}

#[cfg(test)]
mod tests;
