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
//! Decodes claimed Units in the receiving driver. Each candidate keeps its
//! per-stream prefix until the execution edge publishes it.

use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::ExecutionResult;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use novarocks_execution_contract::ordered_retained_stream::exchange::ExchangeUnitSequence;
use novarocks_execution_contract::{ExchangeSource, ExchangeStreamIdentity};
use novarocks_spi::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_type_contract::ValueTypeStorageLifetime;

use crate::exec::chunk::{
    Chunk,
    output_batch::{OutputBatchBuilder, OutputBatchRows, optionally_funded},
};
use crate::exec::node::table_writer::PositionShardWriterSources;
use crate::exec::pipeline::binding::ExchangeBinding;
use crate::exec::pipeline::operator::{InputConstructionFactory, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::shape::{Source, SourceDrain, SourceKernel};
use crate::exec::pipeline::step::{NextStep, StepResult, WaitFact, WaitReason};
use crate::runtime::exchange::{self, ExchangeUnitPoll};
use crate::runtime::profile::{OperatorProfiles, RuntimeProfile};
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::ExchangeReceiverKey;
use novarocks_types::UniqueId;
use tracing::debug;

struct ExchangeReceiverProgressState {
    receiver_observable: Option<std::sync::Weak<Observable>>,
    listeners: Vec<std::sync::Weak<Observable>>,
    profile: Option<RuntimeProfile>,
}

/// Forward the shared receiver's progress to every driver's construction signal.
struct ExchangeReceiverProgress {
    state: Mutex<ExchangeReceiverProgressState>,
}

impl ExchangeReceiverProgress {
    fn new() -> Self {
        Self {
            state: Mutex::new(ExchangeReceiverProgressState {
                receiver_observable: None,
                listeners: Vec::new(),
                profile: None,
            }),
        }
    }

    fn register(&self, observable: &Arc<Observable>) {
        self.state
            .lock()
            .expect("exchange receiver progress lock")
            .listeners
            .push(Arc::downgrade(observable));
    }

    fn attach_receiver(self: &Arc<Self>, receiver_observable: &Arc<Observable>) {
        let should_attach = {
            let mut state = self.state.lock().expect("exchange receiver progress lock");
            match state.receiver_observable.as_ref() {
                Some(current) if current.ptr_eq(&Arc::downgrade(receiver_observable)) => false,
                Some(_) => {
                    debug_assert!(false, "exchange source factory changed receiver observable");
                    false
                }
                None => {
                    state.receiver_observable = Some(Arc::downgrade(receiver_observable));
                    true
                }
            }
        };
        if !should_attach {
            return;
        }
        let progress = Arc::downgrade(self);
        receiver_observable.add_observer(Arc::new(move || {
            if let Some(progress) = progress.upgrade() {
                progress.publish();
            }
        }));
    }

    fn bind_profile(&self, profile: RuntimeProfile) {
        self.state
            .lock()
            .expect("exchange receiver progress lock")
            .profile
            .get_or_insert(profile);
    }

    fn project_received_bytes(&self, bytes: u128) {
        let profile = self
            .state
            .lock()
            .expect("exchange receiver progress lock")
            .profile
            .clone();
        if let Some(profile) = profile {
            // The original receiver owns the bytes. All sharing drivers
            // update its one profile with the same absolute observation.
            profile.counter_set_bytes(
                "ExchangeReceivedBytes",
                i64::try_from(bytes).unwrap_or(i64::MAX),
            );
        }
    }

    fn publish(&self) {
        let listeners = {
            let mut state = self.state.lock().expect("exchange receiver progress lock");
            let mut listeners = Vec::with_capacity(state.listeners.len());
            state.listeners.retain(|listener| {
                let Some(observable) = listener.upgrade() else {
                    return false;
                };
                listeners.push(observable);
                true
            });
            listeners
        };
        // A packet belongs to the shared receiver. Wake every driver even if
        // one sibling consumes it before the others get scheduled. Invoke
        // callbacks outside the lock because they can reenter scheduling.
        for observable in listeners {
            observable.notify_observers();
        }
    }
}

/// Factory for exchange source operators that fetch and decode remote stream pages.
pub struct ExchangeSourceFactory {
    name: String,
    node: ExchangeSourceIdentity,
    binding: ExchangeBinding,
    receiver_progress: Arc<ExchangeReceiverProgress>,
    position_shards: Option<Arc<PositionShardWriterSources>>,
    output_policy: ScanOutputPolicy,
    #[cfg(novarocks_dev_controls)]
    observed_edge: Option<(u32, u32)>,
}

/// The receiver registry owns the exact schema and retains immutable Units.
/// Each source driver uses that schema to decode the Units it claims.
#[derive(Clone, Copy)]
struct ExchangeSourceIdentity {
    node_id: i32,
}

impl ExchangeSourceFactory {
    /// Build the source for a compiled ExchangeSource (local-compiler
    /// output). Its builder validates the frozen local node's supported shape.
    /// The receiver registry supplies the frozen decode contract; the driver
    /// constructs neither an expression arena nor a second expected schema.
    pub(crate) fn new_compiled(node_id: i32, binding: ExchangeBinding) -> Self {
        Self {
            name: format!("EXCHANGE_SOURCE (id={node_id})"),
            node: ExchangeSourceIdentity { node_id },
            binding,
            receiver_progress: Arc::new(ExchangeReceiverProgress::new()),
            position_shards: None,
            output_policy: ENGINE_OUTPUT_POLICY,
            #[cfg(novarocks_dev_controls)]
            observed_edge: None,
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_observed_edge(mut self, edge: u32, source_fragment: u32) -> Self {
        self.observed_edge = Some((edge, source_fragment));
        self
    }

    pub(crate) fn with_output_policy(mut self, policy: ScanOutputPolicy) -> Self {
        self.output_policy = policy;
        self
    }

    pub(crate) fn with_position_shards(
        mut self,
        roster: Option<Arc<PositionShardWriterSources>>,
    ) -> Self {
        self.position_shards = roster;
        self
    }
}

impl ExchangeSourceFactory {
    // The signal is construction metadata, not a readiness predicate. Tests
    // observe this same signal without polling work.
    pub(super) fn create_source(&self, driver_id: i32) -> (Box<dyn Operator>, Arc<Observable>) {
        let source_observable = Arc::new(Observable::new());
        self.receiver_progress.register(&source_observable);
        let operator: Box<dyn Operator> = Box::new(Source::new(ExchangeSourceOperator {
            name: self.name.clone(),
            node: self.node,
            binding: self.binding.clone(),
            driver_id,
            position_shards: self.position_shards.clone(),
            receiver: None,
            construction: None,
            memory: None,
            builder: OutputBatchBuilder::new(self.output_policy),
            pending: None,
            contributions: VecDeque::with_capacity(1),
            contribution_backing: None,
            handoff_buffer: Vec::new(),
            handoff_backing: None,
            position_source: None,
            receiver_progress: Arc::clone(&self.receiver_progress),
            source_observable: Arc::clone(&source_observable),
            logged_first_pull: false,
            logged_first_none: false,
            #[cfg(novarocks_dev_controls)]
            last_partial_eos_marker_count: 0,
            #[cfg(novarocks_dev_controls)]
            empty_polls: 0,
            receiver_mem_tracker_ready: false,
            receiver_mem_tracker_root: None,
            #[cfg(novarocks_dev_controls)]
            test_observer: None,
            #[cfg(novarocks_dev_controls)]
            destination_task: None,
            #[cfg(novarocks_dev_controls)]
            observed_edge: self.observed_edge,
            #[cfg(novarocks_dev_controls)]
            witnessed_data_sources: Arc::new(Mutex::new(std::collections::BTreeSet::new())),
        }));
        (operator, source_observable)
    }
}

impl OperatorFactory for ExchangeSourceFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, driver_id: i32) -> Box<dyn Operator> {
        self.create_source(driver_id).0
    }

    fn is_source(&self) -> bool {
        true
    }

    fn counts_task_input(&self) -> bool {
        true
    }
}

struct ExchangeSourceOperator {
    name: String,
    node: ExchangeSourceIdentity,
    binding: ExchangeBinding,
    driver_id: i32,
    position_shards: Option<Arc<PositionShardWriterSources>>,
    receiver: Option<exchange::ExchangeReceiverPin>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    memory: Option<QueryMemoryBinding>,
    builder: OutputBatchBuilder,
    pending: Option<PendingUnit>,
    contributions: VecDeque<Contribution>,
    contribution_backing: Option<ValueTypeStorageLifetime>,
    handoff_buffer: Vec<StreamHandoff>,
    handoff_backing: Option<ValueTypeStorageLifetime>,
    position_source: Option<ExchangeSource>,
    source_observable: Arc<Observable>,
    receiver_progress: Arc<ExchangeReceiverProgress>,
    logged_first_pull: bool,
    logged_first_none: bool,
    #[cfg(novarocks_dev_controls)]
    last_partial_eos_marker_count: usize,
    #[cfg(novarocks_dev_controls)]
    empty_polls: u64,
    receiver_mem_tracker_ready: bool,
    receiver_mem_tracker_root: Option<Arc<crate::runtime::mem_tracker::MemTracker>>,
    #[cfg(novarocks_dev_controls)]
    test_observer: Option<Arc<dyn exchange::TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    destination_task: Option<novarocks_execution_contract::TaskIdentity>,
    #[cfg(novarocks_dev_controls)]
    observed_edge: Option<(u32, u32)>,
    #[cfg(novarocks_dev_controls)]
    witnessed_data_sources:
        Arc<Mutex<std::collections::BTreeSet<novarocks_execution_contract::TaskIdentity>>>,
}

struct PendingUnit {
    stream: ExchangeStreamIdentity,
    sequence: ExchangeUnitSequence,
    chunk: Option<Chunk>,
    split: Option<exchange::online_unit::ExchangeSplitFunding>,
    next_row: usize,
    rows: usize,
}

struct Contribution {
    stream: ExchangeStreamIdentity,
    sequence: ExchangeUnitSequence,
    rows: usize,
    completes: bool,
}

impl ExchangeSourceOperator {
    fn waiting(&self, observed_generation: u64) -> StepResult {
        StepResult::new(
            None,
            NextStep::Wait(WaitFact {
                reason: WaitReason::Input,
                observable: Arc::clone(&self.source_observable),
                observed_generation,
                deadline: None,
            }),
            0,
        )
    }
}

#[derive(Debug)]
enum ExchangeSourceFailure {
    NotPrepared,
}
impl std::fmt::Display for ExchangeSourceFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrepared => f.write_str("exchange source operator not prepared"),
        }
    }
}
impl std::error::Error for ExchangeSourceFailure {}
impl novarocks_failure_types::FailureProjection for ExchangeSourceFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let (class, reason) = match self {
            Self::NotPrepared => (FailureClass::Invariant, 2),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::EXCHANGE, std::num::NonZeroU16::new(reason).unwrap()),
        )
    }
}

impl OperatorLifecycle for ExchangeSourceOperator {
    fn name(&self) -> &str {
        &self.name
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.receiver.is_some() {
            return Ok(());
        }
        let receiver = self.binding.receiver_port.receiver_pin(
            receiver_key(self.binding.key),
            self.binding.expected_senders,
        )?;
        self.receiver_progress
            .attach_receiver(&receiver.observable());
        self.construction = Some(receiver.construction_factory()?);
        self.receiver = Some(receiver);
        debug!(
            "ExchangeSource prepared: task_key={} node_id={} expected_senders={}",
            self.binding.key.task_key_uuid(),
            self.node.node_id,
            self.binding.expected_senders
        );
        Ok(())
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.receiver_progress.bind_profile(profiles.unique);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.receiver_mem_tracker_root = state.mem_tracker();
        self.memory = state.query_memory().cloned();
        #[cfg(novarocks_dev_controls)]
        {
            self.test_observer = state.exchange_test_observer();
            self.destination_task = state.error_state().task_identity();
        }
        Ok(())
    }
}

impl SourceKernel for ExchangeSourceOperator {
    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        let receiver = self.receiver.as_ref().ok_or_else(|| {
            crate::runtime::task::ExecutionFailure::from_domain(ExchangeSourceFailure::NotPrepared)
        })?;
        if self.pending.is_some() || !self.builder.is_empty() {
            return Ok(SourceDrain::Ready);
        }
        let observed_generation = self.source_observable.generation();
        Ok(
            match receiver.observe_input_drain(self.binding.expected_senders)? {
                exchange::InputDrain::Intake => SourceDrain::Intake,
                exchange::InputDrain::Finished => SourceDrain::Settle,
                exchange::InputDrain::Pending => SourceDrain::Wait {
                    fact: WaitFact {
                        reason: WaitReason::Input,
                        observable: self.source_observable.clone(),
                        observed_generation,
                        deadline: None,
                    },
                    retained_work: false,
                },
            },
        )
    }

    fn poll_output(
        &mut self,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<StepResult> {
        if self.receiver.is_none() {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                ExchangeSourceFailure::NotPrepared,
            ));
        }
        if !self.receiver_mem_tracker_ready {
            self.receiver_mem_tracker_ready = true;
            if let Some(root) = self.receiver_mem_tracker_root.as_ref() {
                self.receiver
                    .as_ref()
                    .expect("prepared receiver")
                    .ensure_mem_tracker(root)?;
            }
        }
        let observed_generation = self.source_observable.generation();
        if !self.logged_first_pull {
            self.logged_first_pull = true;
            debug!(
                node_id = self.node.node_id,
                driver_id = self.driver_id,
                "ExchangeSource first pull"
            );
        }
        let factory = Arc::clone(
            self.construction
                .as_ref()
                .expect("prepared construction factory"),
        );

        loop {
            if self.builder.is_full() {
                return self.flush_candidate(ctx, factory.as_ref());
            }
            if let Some(pending) = &mut self.pending {
                if pending.rows == 0 {
                    if !self.builder.is_empty() {
                        return self.flush_candidate(ctx, factory.as_ref());
                    }
                    let empty = self
                        .pending
                        .take()
                        .expect("the zero-row Unit is in custody");
                    let obligation = self
                        .receiver
                        .as_ref()
                        .expect("prepared receiver")
                        .handoff(vec![(empty.stream, empty.sequence)])?;
                    return Ok(StepResult::new(None, NextStep::Runnable, 0)
                        .with_exchange_handoff(obligation));
                }
                let metadata = if self.builder.is_empty() {
                    PreparedPublicationMetadata::default()
                } else {
                    let Some(metadata) = PreparedPublicationMetadata::request(
                        &self.contributions,
                        &self.handoff_buffer,
                        self.memory.as_ref(),
                    )?
                    else {
                        return self.flush_candidate(ctx, factory.as_ref());
                    };
                    metadata
                };
                let selection = OutputBatchRows::ContiguousOrFlush(pending.next_row..pending.rows);
                let control = ctx.kernel_control();
                // A buffered predecessor can only take a whole input. Its
                // sizing scratch may be funded without spending a window.
                let accepted = match &mut pending.split {
                    Some(funding) if self.builder.is_empty() => funding.run(|| {
                        self.builder.append(
                            &mut pending.chunk,
                            selection,
                            factory.as_ref(),
                            &control,
                        )
                    }),
                    Some(funding) => self.builder.append_with_sizing(
                        &mut pending.chunk,
                        selection,
                        factory.as_ref(),
                        &control,
                        self.memory.as_ref(),
                        |sizing| funding.run_buffered_sizing(sizing),
                    ),
                    None => self.builder.append_with_sizing(
                        &mut pending.chunk,
                        selection,
                        factory.as_ref(),
                        &control,
                        self.memory.as_ref(),
                        |sizing| sizing(),
                    ),
                }?;
                if accepted == 0 {
                    drop(metadata);
                    return self.flush_candidate(ctx, factory.as_ref());
                }
                pending.next_row += accepted;
                let completes = pending.next_row == pending.rows;
                if let Some(mut contributions) = metadata.contributions {
                    contributions.append(&mut self.contributions);
                    self.contributions = contributions;
                    self.contribution_backing = metadata.backing.clone();
                }
                if let Some(handoff) = metadata.handoff {
                    self.handoff_buffer = handoff;
                    self.handoff_backing = metadata.backing;
                }
                self.contributions.push_back(Contribution {
                    stream: pending.stream,
                    sequence: pending.sequence,
                    rows: accepted,
                    completes,
                });
                if self.position_shards.is_some() {
                    self.position_source = Some(pending.stream.source());
                }
                if completes {
                    self.pending = None;
                }
                continue;
            }
            if ctx.drains_source() {
                if !self.builder.is_empty() {
                    return self.flush_candidate(ctx, factory.as_ref());
                }
                let receiver = self.receiver.as_ref().expect("prepared receiver");
                return match receiver
                    .poll_drained_unit_eof(self.binding.expected_senders, &ctx.kernel_control())?
                {
                    Some(stats) => self.finish_source(stats),
                    None => Ok(self.wait_for_input(observed_generation)),
                };
            }
            if !ctx.work().try_consume(1) {
                return Ok(StepResult::new(None, NextStep::Yield, 0));
            }
            let receiver = self.receiver.as_ref().expect("prepared receiver");
            match receiver.poll_unit(
                self.binding.expected_senders,
                if self.builder.is_empty() {
                    None
                } else {
                    self.position_source
                },
                &ctx.kernel_control(),
            )? {
                ExchangeUnitPoll::Unit(unit) => {
                    let mut chunk = unit.chunk;
                    if let Some(roster) = &self.position_shards {
                        chunk.set_position_shard_source(roster.authenticate(unit.stream.source())?);
                    }
                    self.pending = Some(PendingUnit {
                        stream: unit.stream,
                        sequence: unit.sequence,
                        rows: chunk.len(),
                        chunk: Some(chunk),
                        split: unit.split,
                        next_row: 0,
                    });
                }
                ExchangeUnitPoll::Finished(stats) => return self.finish_source(stats),
                ExchangeUnitPoll::Pending if !self.builder.is_empty() => {
                    return self.flush_candidate(ctx, factory.as_ref());
                }
                ExchangeUnitPoll::Pending => return Ok(self.wait_for_input(observed_generation)),
            }
        }
    }
}

type StreamHandoff = (ExchangeStreamIdentity, ExchangeUnitSequence);

/// New optional metadata stays private until the whole Unit is accepted.
#[derive(Default)]
struct PreparedPublicationMetadata {
    contributions: Option<VecDeque<Contribution>>,
    handoff: Option<Vec<StreamHandoff>>,
    backing: Option<ValueTypeStorageLifetime>,
}

impl PreparedPublicationMetadata {
    fn request(
        contributions: &VecDeque<Contribution>,
        handoff: &Vec<StreamHandoff>,
        memory: Option<&QueryMemoryBinding>,
    ) -> ExecutionResult<Option<Self>> {
        use crate::exec::pipeline::operator::ConstructionFailure;
        use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
        use std::alloc::Layout;
        let arithmetic = || ConstructionFailure::from(LayoutResourceError::Arithmetic);
        let count = contributions.len().checked_add(1).ok_or_else(arithmetic)?;
        let grow = |capacity: usize| {
            if capacity < count {
                capacity
                    .checked_mul(2)
                    .map(|target| Some(target.max(count)))
            } else {
                Some(None)
            }
        };
        let contribution_capacity = grow(contributions.capacity()).ok_or_else(arithmetic)?;
        let handoff_capacity = grow(handoff.capacity()).ok_or_else(arithmetic)?;
        if contribution_capacity.is_none() && handoff_capacity.is_none() {
            return Ok(Some(Self::default()));
        }
        let contribution_peak = Layout::array::<Contribution>(contribution_capacity.unwrap_or(0))
            .map_err(|_| arithmetic())?
            .size();
        let handoff_peak = Layout::array::<StreamHandoff>(handoff_capacity.unwrap_or(0))
            .map_err(|_| arithmetic())?
            .size();
        let peak = contribution_peak
            .checked_add(handoff_peak)
            .ok_or_else(arithmetic)?;
        // Replace original buffers only after both allocations have succeeded.
        // Reallocating either old buffer would charge its original owner.
        let create = || {
            let mut prepared = Self::default();
            if let Some(capacity) = contribution_capacity {
                let mut ring = VecDeque::new();
                if ring.try_reserve_exact(capacity).is_err() {
                    return Ok(None);
                }
                prepared.contributions = Some(ring);
            }
            if let Some(capacity) = handoff_capacity {
                let mut through = Vec::new();
                if through.try_reserve_exact(capacity).is_err() {
                    return Ok(None);
                }
                prepared.handoff = Some(through);
            }
            Ok(Some(prepared))
        };
        let Some((Some(mut prepared), backing)) = optionally_funded(memory, peak, create)? else {
            return Ok(None);
        };
        prepared.backing = backing;
        Ok(Some(prepared))
    }
}

impl ExchangeSourceOperator {
    fn flush_candidate(
        &mut self,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        factory: &dyn InputConstructionFactory,
    ) -> ExecutionResult<StepResult> {
        #[cfg(novarocks_dev_controls)]
        let mut observed_units = self
            .test_observer
            .as_ref()
            .filter(|observer| observer.is_active())
            .map(|_| {
                self.builder.observe_next_flush();
                0usize
            });
        let chunk = self
            .builder
            .flush(factory, &ctx.kernel_control(), self.memory.as_ref())?
            .expect("only a nonempty prefix can flush");
        if self.builder.is_empty() && self.pending.is_none() {
            self.position_source = None;
        }

        let (mut through, through_backing) =
            if self.builder.is_empty() && self.contributions.len() > 1 {
                (
                    std::mem::take(&mut self.handoff_buffer),
                    self.handoff_backing.take(),
                )
            } else {
                (Vec::with_capacity(1), None)
            };
        #[cfg(novarocks_dev_controls)]
        let mut sources = Vec::<(ExchangeSource, usize)>::new();
        let mut remaining = chunk.len();
        while remaining != 0 {
            let part = self
                .contributions
                .front_mut()
                .expect("the output retains its Unit contributions");
            let rows = remaining.min(part.rows);
            part.rows -= rows;
            remaining -= rows;
            #[cfg(novarocks_dev_controls)]
            if let Some(count) = &mut observed_units {
                *count += 1;
                if let Some((_, count)) = sources
                    .iter_mut()
                    .find(|(source, _)| *source == part.stream.source())
                {
                    *count += rows;
                } else {
                    sources.push((part.stream.source(), rows));
                }
            }
            if part.rows == 0 {
                let complete = self
                    .contributions
                    .pop_front()
                    .expect("the exhausted contribution remains in order");
                if complete.completes {
                    if let Some((_, sequence)) = through
                        .iter_mut()
                        .find(|(stream, _)| *stream == complete.stream)
                    {
                        *sequence = complete.sequence;
                    } else {
                        through.push((complete.stream, complete.sequence));
                    }
                }
            }
        }
        let obligation = self
            .receiver
            .as_ref()
            .expect("prepared receiver")
            .handoff_with_backing(through, through_backing)?;
        #[cfg(novarocks_dev_controls)]
        let obligation = {
            let details = self.builder.take_flush_observation();
            self.observe_candidate(obligation, sources, observed_units.zip(details))
        };
        let rows = chunk.len() as u64;
        Ok(
            StepResult::new(Some(chunk), NextStep::Runnable, rows)
                .with_exchange_handoff(obligation),
        )
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_candidate(
        &self,
        obligation: exchange::ExchangeHandoffObligation,
        sources: Vec<(ExchangeSource, usize)>,
        batch: Option<(
            usize,
            crate::exec::chunk::output_batch::OutputBatchObservation,
        )>,
    ) -> exchange::ExchangeHandoffObligation {
        let (Some(destination), Some(observer), Some((edge, source_fragment))) = (
            self.destination_task,
            self.test_observer
                .as_ref()
                .filter(|observer| observer.is_active()),
            self.observed_edge,
        ) else {
            return obligation;
        };
        let observer = Arc::clone(observer);
        let witnessed = Arc::clone(&self.witnessed_data_sources);
        let driver_id = self.driver_id;
        let key = self.binding.key;
        let rows: usize = sources.iter().map(|(_, rows)| rows).sum();
        obligation.with_observation(move || {
            if let Some((units, batch)) = batch {
                let event = novarocks_failpoint::observation_marker::EXCHANGE_SOURCE_BATCH;
                let execution = destination.query_execution_id();
                exchange::emit_exchange_snapshot_marker(Some(observer.as_ref()), || {
                    format!(
                        "event={event} execution_id={}:{}:{} edge={edge} destination_stage={} destination_task={} node_id={} driver_id={driver_id} units={units} rows={rows} builder_logical_bytes={} path={:?} copied_value_bytes={:?} materialized_backing_upper_bytes={:?}",
                        execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
                        destination.stage_id().get(), destination.task_id().get(), key.node_id,
                        batch.logical_bytes, batch.path, batch.copied_value_bytes, batch.materialized_backing_upper_bytes,
                    )
                });
            }
            for (source, rows) in sources {
                let sender = source.task();
                if sender.query_execution_id() != destination.query_execution_id()
                    || !witnessed.lock().expect("exchange diagnostics").insert(sender)
                {
                    continue;
                }
                let execution = destination.query_execution_id();
                let event = novarocks_failpoint::observation_marker::EXCHANGE_SOURCE_HANDOFF;
                exchange::emit_exchange_snapshot_marker(Some(observer.as_ref()), || {
                    format!(
                        "event={event} execution_id={}:{}:{} edge={edge} source_fragment={source_fragment} source={} source_stage={} source_task={} destination={} destination_stage={} destination_task={} node_id={} driver_id={} task_key={} sender_ordinal={} rows={rows}",
                        execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
                        sender.backend_process_id(), sender.stage_id().get(), sender.task_id().get(),
                        destination.backend_process_id(), destination.stage_id().get(), destination.task_id().get(),
                        key.node_id, driver_id, key.task_key_uuid(), source.sender_ordinal(),
                    )
                });
            }
        })
    }

    fn finish_source(&self, stats: exchange::ExchangeRecvStats) -> ExecutionResult<StepResult> {
        self.receiver
            .as_ref()
            .expect("prepared receiver")
            .complete_input_consumption(self.binding.expected_senders)?;
        self.receiver_progress
            .project_received_bytes(stats.bytes_received);
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = self
            .test_observer
            .as_ref()
            .filter(|observer| observer.is_active())
        {
            let snapshot = self
                .binding
                .receiver_port
                .snapshot(receiver_key(self.binding.key));
            exchange::emit_exchange_snapshot_marker(Some(observer.as_ref()), || {
                format!(
                    "event=source_finished task_key={} node_id={} driver_id={} expected_senders={} snapshot={:?} source_generation={} empty_polls={}",
                    self.binding.key.task_key_uuid(),
                    self.node.node_id,
                    self.driver_id,
                    self.binding.expected_senders,
                    snapshot,
                    self.source_observable.generation(),
                    self.empty_polls,
                )
            });
        }
        debug!(
            "ExchangeSource finished: task_key={} node_id={} driver_id={} request_received={} bytes_received={} deserialize_ns={} chunks_received={} rows_received={}",
            self.binding.key.task_key_uuid(),
            self.node.node_id,
            self.driver_id,
            stats.request_received,
            stats.bytes_received,
            stats.deserialize_ns,
            stats.chunks_received,
            stats.rows_received
        );
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn wait_for_input(&mut self, observed_generation: u64) -> StepResult {
        let first_none = !self.logged_first_none;
        if first_none {
            self.logged_first_none = true;
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = self
            .test_observer
            .as_ref()
            .filter(|observer| observer.is_active())
        {
            self.empty_polls = self.empty_polls.saturating_add(1);
            let snapshot = self
                .binding
                .receiver_port
                .snapshot(receiver_key(self.binding.key));
            if first_none {
                let first_snapshot = snapshot.clone();
                exchange::emit_exchange_snapshot_marker(Some(observer.as_ref()), || {
                    format!(
                        "event=source_first_block task_key={} node_id={} driver_id={} expected_senders={} snapshot={:?} source_generation={}",
                        self.binding.key.task_key_uuid(),
                        self.node.node_id,
                        self.driver_id,
                        self.binding.expected_senders,
                        first_snapshot,
                        self.source_observable.generation(),
                    )
                });
            }
            if let Some(snapshot) = snapshot
                && snapshot.finished_senders > self.last_partial_eos_marker_count
                && snapshot.finished_senders < self.binding.expected_senders
            {
                self.last_partial_eos_marker_count = snapshot.finished_senders;
                exchange::emit_exchange_snapshot_marker(Some(observer.as_ref()), || {
                    format!(
                        "event=source_partial_eos_block task_key={} node_id={} driver_id={} expected_senders={} snapshot={:?} source_generation={}",
                        self.binding.key.task_key_uuid(),
                        self.node.node_id,
                        self.driver_id,
                        self.binding.expected_senders,
                        snapshot,
                        self.source_observable.generation(),
                    )
                });
            }
        }
        if first_none {
            debug!(
                "ExchangeSource no output yet: node_id={} driver_id={}",
                self.node.node_id, self.driver_id
            );
        }
        self.waiting(observed_generation)
    }
}

fn receiver_key(key: exchange::ExchangeKey) -> ExchangeReceiverKey {
    ExchangeReceiverKey {
        task_key: UniqueId::new(key.task_key_hi, key.task_key_lo),
        node_id: key.node_id,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod test_support;
