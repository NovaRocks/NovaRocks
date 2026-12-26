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

//! Short-lived driver capabilities. Operator-private construction, profiles and
//! containers are installed on the operator, never indexed through this view.

use crate::runtime::{
    runtime_state::RuntimeErrorState,
    task::{ExecutionFailure, ExecutionResult, OperatorFailureSite, PipelineOperation},
};
use novarocks_connector_api::connector::{
    ENGINE_OUTPUT_POLICY, ScanOutputPolicy,
    read_stack::{ConnectorTurn, ConnectorTurnPort},
};
use novarocks_functions::KernelFailure;
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

pub(super) fn memory_wait(
    notification: crate::runtime::node_memory::MemoryNotification,
) -> super::step::WaitFact {
    super::step::WaitFact {
        reason: super::step::WaitReason::Memory,
        observable: notification.observable,
        observed_generation: notification.observed_generation,
        deadline: None,
    }
}

/// Work page sizes derived from the output policy frozen by Task preparation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WorkPages(ScanOutputPolicy);

impl WorkPages {
    pub(crate) const ENGINE: Self = Self(ENGINE_OUTPUT_POLICY);

    pub(crate) const fn new(policy: ScanOutputPolicy) -> Self {
        Self(policy)
    }

    pub(crate) const fn output_policy(self) -> ScanOutputPolicy {
        self.0
    }

    pub(crate) const fn output_rows(self) -> NonZeroU32 {
        self.0.max_rows
    }

    pub(crate) fn rows(self) -> usize {
        self.output_rows().get() as usize
    }

    pub(crate) fn words<T>(self) -> NonZeroUsize {
        let element_bytes = size_of::<T>().max(1) as u64;
        let words = usize::try_from(self.0.soft_target_new_column_bytes / element_bytes)
            .unwrap_or(usize::MAX);
        NonZeroUsize::new(words).unwrap_or(NonZeroUsize::MIN)
    }
}

/// Visits in the current call, shared by every nested continuation.
#[derive(Default)]
pub(crate) struct StepWork {
    visited: usize,
}

impl StepWork {
    pub(crate) fn visits(&self) -> usize {
        self.visited
    }

    pub(crate) fn remaining(&self, limit: usize) -> usize {
        limit.saturating_sub(self.visited)
    }

    pub(crate) fn take(&mut self, limit: usize, requested: usize) -> usize {
        let taken = self.remaining(limit).min(requested);
        self.visited += taken;
        taken
    }
}

/// Host-owned time limit and cooperation counter for one driver's streams.
struct ConnectorTurnState {
    epoch: Instant,
    turn_end_nanos: AtomicU64,
    yields: AtomicU64,
}

impl ConnectorTurnState {
    fn elapsed_nanos(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX)
    }
}

impl ConnectorTurnPort for ConnectorTurnState {
    fn is_elapsed(&self) -> bool {
        self.elapsed_nanos(Instant::now()) >= self.turn_end_nanos.load(Ordering::Acquire)
    }

    fn try_yield(&self, already_elapsed: bool) -> bool {
        if already_elapsed || self.is_elapsed() {
            self.yields.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }
}

// Design: ADR-0313 (docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)
/// The host's unique authority to start a turn for a set of connector streams.
pub struct ConnectorTurnControl(Arc<ConnectorTurnState>);

impl ConnectorTurnControl {
    pub fn new() -> (Self, ConnectorTurn) {
        let state = Arc::new(ConnectorTurnState {
            epoch: Instant::now(),
            turn_end_nanos: AtomicU64::new(u64::MAX),
            yields: AtomicU64::new(0),
        });
        (Self(Arc::clone(&state)), ConnectorTurn::new(state))
    }

    /// Set the end time used by an independently driven test stream.
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn begin(&mut self, turn_end: Instant) {
        self.0
            .turn_end_nanos
            .store(self.0.elapsed_nanos(turn_end), Ordering::Release);
    }

    /// Freeze a duration without overflowing the host clock's Instant range.
    pub fn begin_slice(&mut self, started_at: Instant, slice: Duration) {
        let end = started_at
            .checked_add(slice)
            .map_or(u64::MAX, |end| self.0.elapsed_nanos(end));
        self.0.turn_end_nanos.store(end, Ordering::Release);
    }

    pub fn observation(&self) -> ConnectorTurnObservation {
        ConnectorTurnObservation(Arc::clone(&self.0))
    }
}

/// Host-side observation used to distinguish a CPU yield from an I/O wait.
#[derive(Clone)]
pub struct ConnectorTurnObservation(Arc<ConnectorTurnState>);

impl ConnectorTurnObservation {
    pub fn yields(&self) -> u64 {
        self.0.yields.load(Ordering::Acquire)
    }
}

/// Timing, notification identity and local work pages for a single driver turn.
pub struct DriverTurn {
    // All outstanding growth and intake waits of this Task share one source.
    // A weak reference keeps neither a registration nor a Task alive.
    pub(super) memory_source: std::sync::Weak<crate::runtime::node_memory::TaskWakeSource>,
    runtime: Option<Arc<crate::runtime::runtime_state::RuntimeState>>,
    #[cfg(novarocks_dev_controls)]
    growth: Vec<std::sync::Weak<GrowthTrace>>,
    generation: NonZeroU64,
    connector_control: ConnectorTurnControl,
    connector_turn: ConnectorTurn,
    pages: WorkPages,
    step_work: StepWork,
    started_at: Instant,
    slice: Duration,
    steps: usize,
}
impl DriverTurn {
    pub(crate) fn bind_runtime(
        &mut self,
        runtime: Arc<crate::runtime::runtime_state::RuntimeState>,
    ) {
        self.runtime = Some(runtime);
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn pending_growth(&self) -> Vec<Arc<GrowthTrace>> {
        self.growth
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect()
    }

    pub(crate) fn step_count(&self) -> usize {
        self.steps
    }

    pub(crate) fn record_step(&mut self) {
        self.steps = self.steps.saturating_add(1);
    }

    pub(crate) fn slice_expired_after_step(&self, now: Instant) -> bool {
        self.steps != 0 && now.saturating_duration_since(self.started_at) >= self.slice
    }

    #[cfg(test)]
    pub(crate) fn new(generation: NonZeroU64) -> Self {
        Self::with_pages(generation, WorkPages::ENGINE)
    }

    pub(crate) fn with_pages(generation: NonZeroU64, pages: WorkPages) -> Self {
        let (connector_control, connector_turn) = ConnectorTurnControl::new();
        Self {
            runtime: None,
            memory_source: std::sync::Weak::new(),
            #[cfg(novarocks_dev_controls)]
            growth: Vec::new(),
            generation,
            connector_control,
            connector_turn,
            pages,
            step_work: StepWork::default(),
            started_at: Instant::now(),
            slice: Duration::ZERO,
            steps: 0,
        }
    }
    pub(crate) fn connector_binding(&self) -> (ConnectorTurn, ConnectorTurnObservation) {
        (
            self.connector_turn.clone(),
            self.connector_control.observation(),
        )
    }

    #[cfg(test)]
    pub(crate) fn begin_turn(&mut self) -> ExecutionResult<()> {
        self.begin_turn_at(Instant::now(), Duration::ZERO)
    }

    pub(crate) fn begin_turn_at(
        &mut self,
        started_at: Instant,
        slice: Duration,
    ) -> ExecutionResult<()> {
        self.generation = self
            .generation
            .get()
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| {
                KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
                    "driver turn generation exhausted",
                ))
            })?;
        self.connector_control.begin_slice(started_at, slice);
        self.started_at = started_at;
        self.slice = slice;
        self.steps = 0;
        Ok(())
    }

    pub(crate) fn pages(&self) -> WorkPages {
        self.pages
    }

    pub fn generation(&self) -> NonZeroU64 {
        self.generation
    }
}

pub struct StepKernelControl<'a> {
    control: &'a RuntimeErrorState,
}
impl novarocks_functions::KernelEvaluationControl for StepKernelControl<'_> {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        if self.control.is_stopped() {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
        self.checkpoint(0)?;
        crate::runtime::host_clock::monotonic_seconds()
    }
    fn wait(&self, duration: std::time::Duration) -> Result<(), KernelFailure> {
        if self.control.wait_until_stopped(duration) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// The caller holds the original queue lock and has checked closure. Any
/// replacement storage must be ready before deciding first visibility.
pub(crate) fn publish_to_queue<T>(
    step: Option<&DriverStep<'_>>,
    queue: &mut std::collections::VecDeque<T>,
    value: T,
) -> ExecutionResult<()> {
    let mut replacement = None;
    if queue.len() == queue.capacity() {
        let mut next = std::collections::VecDeque::new();
        let capacity = queue.len().saturating_mul(2).max(4);
        next.try_reserve_exact(capacity).map_err(|source| {
            ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
                requested: capacity.saturating_mul(size_of::<T>()),
                source,
            })
        })?;
        replacement = Some(next);
    }
    if let Some(step) = step {
        step.check_publication()?;
    }
    if let Some(mut next) = replacement {
        next.append(queue);
        *queue = next;
    }
    queue.push_back(value);
    Ok(())
}

/// The original Task's memory check carried to the point of publication.
#[derive(Clone, Copy, Default)]
pub(crate) struct PublicationMemory<'a> {
    context: Option<&'a novarocks_memory::MemoryTrackingContext>,
}

impl<'a> PublicationMemory<'a> {
    pub(crate) fn for_stage(context: Option<&'a novarocks_memory::MemoryTrackingContext>) -> Self {
        Self { context }
    }
    #[cfg(test)]
    pub(crate) fn for_task(context: &'a novarocks_memory::MemoryTrackingContext) -> Self {
        Self {
            context: Some(context),
        }
    }

    pub(crate) fn check(self) -> ExecutionResult<()> {
        match self.context {
            Some(context) => context
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(context, cause)),
            None => Ok(()),
        }
    }

    pub(crate) fn run<T>(self, run: impl FnOnce() -> ExecutionResult<T>) -> ExecutionResult<T> {
        match self.context {
            Some(context) => context.run(run).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            })?,
            None => run(),
        }
    }
}

type CheckGrowth<'a> =
    dyn FnMut(&mut PendingGrowth) -> ExecutionResult<Option<super::step::WaitFact>> + 'a;

/// Short reborrow shared by the cursors in one build step. Synchronous
/// consumers still post growth but have no driver at which to suspend.
#[derive(Default)]
pub(crate) struct GrowthGate<'a> {
    pub(crate) context: Option<&'a novarocks_memory::MemoryTrackingContext>,
    check: Option<&'a mut CheckGrowth<'a>>,
    wait: Option<super::step::WaitFact>,
}

impl<'a> GrowthGate<'a> {
    pub(crate) fn synchronous(publication: PublicationMemory<'a>) -> Self {
        Self {
            context: publication.context,
            ..Default::default()
        }
    }

    pub(crate) fn check(&mut self, growth: &mut PendingGrowth) -> ExecutionResult<bool> {
        if let Some(check) = &mut self.check {
            self.wait = check(growth)?;
        }
        Ok(self.waiting())
    }

    pub(crate) fn waiting(&self) -> bool {
        self.wait.is_some()
    }
}

/// Held alongside the caller's business cursor. Neither the driver nor the
/// thread binding is retained while the original balance is parked.
pub(crate) struct PendingGrowth {
    wait: Option<GrowthWait>,
    pub(crate) balance: novarocks_memory::MemoryGrowth,
}

impl PendingGrowth {
    pub(crate) fn post(
        context: &novarocks_memory::MemoryTrackingContext,
        target: u64,
    ) -> ExecutionResult<Self> {
        let mut balance = context.growth();
        balance
            .set_bytes(target)
            .map_err(|cause| ExecutionFailure::growth_refusal(context, cause))?;
        Ok(Self {
            wait: None,
            balance,
        })
    }

    pub(crate) fn poll(
        &mut self,
        step: &mut DriverStep<'_>,
    ) -> ExecutionResult<Option<super::step::WaitFact>> {
        step.wait_for_growth(&mut self.wait, &self.balance)
    }

    /// Global allocator requests consume this balance only during construction.
    pub(crate) fn finish<T>(
        mut self,
        build: impl FnOnce() -> ExecutionResult<T>,
    ) -> ExecutionResult<T> {
        self.balance.run(build).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })?
    }
}

/// Retained by the original operation alongside its single outstanding balance.
pub(crate) struct GrowthWait {
    wait: crate::runtime::node_memory::TaskPoolWait,
    #[cfg(novarocks_dev_controls)]
    trace: Option<Arc<GrowthTrace>>,
}

#[cfg(novarocks_dev_controls)]
pub(crate) struct GrowthTrace {
    observer: Arc<dyn crate::runtime::exchange::TestEventObserver>,
    identity: String,
    parks: AtomicU64,
    origin: Instant,
}

#[cfg(novarocks_dev_controls)]
impl GrowthTrace {
    pub(crate) fn record_park(&self) -> u64 {
        self.parks.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub(crate) fn park(&self, driver: i32, epoch: u64, at: Instant, count: u64) {
        crate::runtime::exchange::emit_exchange_snapshot_marker(Some(&*self.observer), || {
            format!(
                "event=growth_park {} driver_id={driver} block_epoch={epoch} parks={count} at_ns={}",
                self.identity,
                at.duration_since(self.origin).as_nanos()
            )
        });
    }

    pub(super) fn event(&self, event: &str) {
        crate::runtime::exchange::emit_exchange_snapshot_marker(Some(&*self.observer), || {
            format!(
                "event=growth_{event} {} parks={} at_ns={}",
                self.identity,
                self.parks.load(Ordering::Relaxed),
                self.origin.elapsed().as_nanos()
            )
        });
    }
}

#[cfg(novarocks_dev_controls)]
impl Drop for GrowthWait {
    fn drop(&mut self) {
        if let Some(trace) = self.trace.take() {
            trace.event("abandoned");
        }
    }
}

#[cfg(novarocks_dev_controls)]
type RootObservation = Arc<dyn crate::runtime::memory_test_control::RootInputObservation>;

pub struct DriverStep<'a> {
    control: &'a RuntimeErrorState,
    work: &'a mut DriverTurn,
    value_conversions: &'a mut ValueConversionContext,
    site: Option<OperatorFailureSite>,
    memory_context: Option<&'a novarocks_memory::MemoryTrackingContext>,
    control_page_allowed: bool,
    draining_source: bool,
}
impl<'a> DriverStep<'a> {
    pub(crate) fn new(
        control: &'a RuntimeErrorState,
        work: &'a mut DriverTurn,
        value_conversions: &'a mut ValueConversionContext,
    ) -> Self {
        work.step_work = StepWork::default();
        Self {
            control,
            work,
            value_conversions,
            site: None,
            memory_context: None,
            control_page_allowed: true,
            draining_source: false,
        }
    }

    pub(crate) fn with_control_page_allowed(mut self, allowed: bool) -> Self {
        self.control_page_allowed = allowed;
        self
    }

    pub(crate) fn visited_work(&self) -> bool {
        self.work.step_work.visits() != 0
    }

    pub(crate) fn take_control_visit(&mut self) -> bool {
        let limit = self.pages().rows();
        self.control_page_allowed && self.step_work().take(limit, 1) != 0
    }

    pub(crate) fn with_memory_context(
        mut self,
        context: Option<&'a novarocks_memory::MemoryTrackingContext>,
    ) -> Self {
        self.memory_context = context;
        self
    }

    pub(in crate::exec) fn with_source_drain(mut self, draining: bool) -> Self {
        self.draining_source = draining;
        self
    }

    /// A source may advance an original continuation, but may not start a
    /// new intake operation while the driver drains.
    pub fn drains_source(&self) -> bool {
        self.draining_source
    }

    /// Temporarily split the shared visit counter from the growth check.
    /// The check only uses control, memory and wakeup state, never the page.
    pub(crate) fn with_growth<T>(
        &mut self,
        owner: Option<&novarocks_memory::MemoryTrackingContext>,
        advance: impl FnOnce(&mut StepWork, &mut GrowthGate<'_>) -> ExecutionResult<T>,
    ) -> ExecutionResult<(T, Option<super::step::WaitFact>)> {
        let context = owner.or(self.memory_context);
        let mut step = std::mem::take(&mut self.work.step_work);
        let mut check = |growth: &mut PendingGrowth| growth.poll(self);
        let mut gate = GrowthGate {
            context,
            check: Some(&mut check),
            wait: None,
        };
        let result = advance(&mut step, &mut gate);
        let wait = gate.wait;
        self.work.step_work = step;
        Ok((result?, wait))
    }

    pub(crate) fn publication_memory(&self) -> PublicationMemory<'a> {
        PublicationMemory {
            context: self.memory_context,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn root_input_control(
        &self,
    ) -> Option<
        impl FnOnce(&crate::exec::chunk::Chunk) -> ExecutionResult<Option<RootObservation>> + '_,
    > {
        let runtime = self.work.runtime.as_ref()?;
        let control = runtime.memory_test_control.as_ref()?;
        let memory = self.memory_context?;
        let operator = self.site?.operator_ordinal;
        let origin = runtime
            .execution_runtime()?
            .node_memory()
            .observation_origin();
        Some(move |input: &crate::exec::chunk::Chunk| {
            control.accepted_root(input, operator, memory, origin)
        })
    }

    // Design: ADR-0345 (docs/adr/ADR-0345-park-growing-tasks-and-protect-the-worker-process.md)
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn hold_memory_position(
        &self,
        position: crate::runtime::memory_test_control::Position,
    ) -> ExecutionResult<Option<super::step::WaitFact>> {
        let (Some(control), Some(memory), Some(site)) = (
            self.work
                .runtime
                .as_ref()
                .and_then(|runtime| runtime.memory_test_control.as_ref()),
            self.memory_context,
            self.site,
        ) else {
            return Ok(None);
        };
        self.checkpoint()?;
        control.reach(position, site.operator_ordinal, memory)
    }

    /// Re-entry checks the original restriction even on a zero-growth step.
    pub(crate) fn wait_for_growth(
        &mut self,
        saved: &mut Option<GrowthWait>,
        balance: &novarocks_memory::MemoryGrowth,
    ) -> ExecutionResult<Option<super::step::WaitFact>> {
        self.check_growth_control()?;
        let Some(context) = self.memory_context else {
            return Ok(None);
        };
        if saved.is_none() {
            if balance.remaining_bytes() == 0
                || context.peek_step_growth() <= 0
                || !context.is_task_restricted()
            {
                return Ok(None);
            }
            let runtime = self.work.runtime.as_ref().ok_or_else(|| {
                KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(
                    "required growth wait needs the original Task runtime",
                ))
            })?;
            let node = runtime
                .execution_runtime()
                .ok_or_else(|| {
                    KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(
                        "required growth wait needs an installed memory pool",
                    ))
                })?
                .node_memory();
            let Some(wait) = node.restrict_task(context) else {
                return Ok(None);
            };
            #[cfg(novarocks_dev_controls)]
            let trace = if let (Some(observer), Some(task), Some(site)) = (
                runtime
                    .exchange_test_observer()
                    .filter(|observer| observer.is_active()),
                self.control.task_identity(),
                self.site,
            ) {
                let execution = task.query_execution_id();
                let query = execution.query_id();
                let pool = context.query().pool();
                let trace = Arc::new(GrowthTrace {
                    observer,
                    identity: format!(
                        "growth_id={} remaining_bytes={} query_high={} query_low={} attempt={} stage={} task={} operator={} registration_q={} registration_e={} step_growth={} task_restricted={} process={}",
                        node.allocate_identity(),
                        balance.remaining_bytes(),
                        query.high(),
                        query.low(),
                        execution.attempt_id().get(),
                        task.stage_id().get(),
                        task.task_id().get(),
                        site.operator_ordinal,
                        pool.accounted_bytes(),
                        pool.capacity_bytes(),
                        context.peek_step_growth(),
                        context.is_task_restricted(),
                        task.worker_process_id()
                    ),
                    parks: AtomicU64::new(0),
                    origin: node.observation_origin(),
                });
                self.work.growth.retain(|trace| trace.strong_count() != 0);
                self.work.growth.push(Arc::downgrade(&trace));
                Some(trace)
            } else {
                None
            };
            self.work.memory_source = Arc::downgrade(wait.source());
            *saved = Some(GrowthWait {
                wait,
                #[cfg(novarocks_dev_controls)]
                trace,
            });
        }
        let registration = saved.as_mut().expect("registered required growth");
        let notification = registration.wait.notification();
        self.check_growth_control()?;
        if context.is_task_restricted() {
            return Ok(Some(memory_wait(notification)));
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(trace) = registration.trace.take() {
            self.work
                .growth
                .retain(|weak| !weak.ptr_eq(&Arc::downgrade(&trace)));
            trace.event("allowed");
        }
        *saved = None;
        Ok(None)
    }

    fn check_growth_control(&self) -> ExecutionResult<()> {
        self.checkpoint()?;
        if let Some(error) = self
            .work
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.query_options())
            .and_then(|options| options.elapsed_query_failure())
        {
            return Err(error);
        }
        self.check_publication()
    }

    pub(crate) fn check_publication(&self) -> ExecutionResult<()> {
        self.publication_memory()
            .check()
            .map_err(|error| self.locate(error))
    }

    /// Current-call metadata is a short reborrow, never an indexed capability
    /// table or a second allowance. Nested work shares this call's page and the same turn.
    pub(crate) fn operator_step(
        &mut self,
        operator_ordinal: usize,
        operation: PipelineOperation,
    ) -> DriverStep<'_> {
        DriverStep {
            control: self.control,
            work: &mut *self.work,
            value_conversions: &mut *self.value_conversions,
            memory_context: self.memory_context,
            control_page_allowed: self.control_page_allowed,
            draining_source: self.draining_source,
            site: Some(OperatorFailureSite {
                operator_ordinal,
                operation,
            }),
        }
    }
    /// Start an independent synchronous operation inside this turn. Work
    /// allowance and failure location remain with the current step.
    pub(crate) fn with_new_conversions<T>(
        &mut self,
        action: impl FnOnce(&mut DriverStep<'_>) -> T,
    ) -> T {
        action(&mut DriverStep {
            control: self.control,
            work: &mut *self.work,
            value_conversions: &mut ValueConversionContext::default(),
            memory_context: self.memory_context,
            control_page_allowed: self.control_page_allowed,
            draining_source: self.draining_source,
            site: self.site,
        })
    }

    /// Preserve the semantic phase while a shape performs work through drive.
    /// The ordinal, work page and reporting owner remain the same short borrow.
    pub(crate) fn perform<T>(
        &mut self,
        operation: PipelineOperation,
        action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<T>,
    ) -> ExecutionResult<T> {
        let mut scoped = DriverStep {
            control: self.control,
            work: &mut *self.work,
            value_conversions: &mut *self.value_conversions,
            memory_context: self.memory_context,
            control_page_allowed: self.control_page_allowed,
            draining_source: self.draining_source,
            site: self
                .site
                .map(|site| OperatorFailureSite { operation, ..site }),
        };
        action(&mut scoped).map_err(|failure| scoped.locate(failure))
    }
    pub(crate) fn locate(&self, failure: ExecutionFailure) -> ExecutionFailure {
        match self.site {
            Some(site) => failure.at_operator(site.operator_ordinal, site.operation),
            None => failure,
        }
    }
    /// Submit a known cause before synchronous or asynchronous cleanup starts.
    /// The bound control/reporting owner decides acceptance; the kernel only
    /// submits the cause.
    pub fn report_failure(&self, failure: ExecutionFailure) {
        self.control.set_error(self.locate(failure));
    }
    pub(crate) fn failure_port(&self) -> &RuntimeErrorState {
        self.control
    }
    pub fn kernel_control(&self) -> StepKernelControl<'_> {
        StepKernelControl {
            control: self.control,
        }
    }
    /// Borrow the conversion preparations for this operation.
    /// The borrow cannot escape the step or cross an asynchronous boundary.
    pub fn value_conversions(&mut self) -> &mut ValueConversionContext {
        self.value_conversions
    }
    /// Borrow the failure port and conversions for one synchronous value operation.
    pub(crate) fn value_conversion_scope(
        &mut self,
    ) -> (&RuntimeErrorState, &mut ValueConversionContext) {
        (self.control, self.value_conversions)
    }
    pub(crate) fn pages(&self) -> WorkPages {
        self.work.pages()
    }

    pub(crate) fn step_work(&mut self) -> &mut StepWork {
        &mut self.work.step_work
    }

    #[cfg(test)]
    pub(crate) fn turn_generation(&self) -> NonZeroU64 {
        self.work.generation()
    }

    /// Observing another owner's stop does not invent a user cancellation.
    pub fn checkpoint(&self) -> ExecutionResult<()> {
        match self.control.error() {
            Some(original) => Err(original),
            None => Ok(()),
        }
    }
}

/// Test callers get a real turn and the complete call result. Tests
/// for cross-call custody retain their original turn explicitly.
#[cfg(any(test, novarocks_dev_controls))]
pub(super) fn with_test_step<T>(
    state: &crate::runtime::runtime_state::RuntimeState,
    action: impl FnOnce(&mut DriverStep<'_>) -> T,
) -> T {
    let control = state.error_state();
    let mut turn = DriverTurn::with_pages(std::num::NonZeroU64::MIN, WorkPages::ENGINE);
    action(&mut DriverStep::new(
        &control,
        &mut turn,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failure_location_and_page_share_the_same_short_step() {
        let control = RuntimeErrorState::default();
        let mut work = DriverTurn::new(NonZeroU64::new(9).unwrap());
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut context = DriverStep::new(&control, &mut work, &mut value_conversions);
        {
            let mut step = context.operator_step(7, PipelineOperation::Pull);
            assert_eq!(step.step_work().take(3, 2), 2);
            step.report_failure(KernelFailure::ResourceExhausted.into());
        }
        assert_eq!(context.step_work().remaining(3), 1);
        assert_eq!(context.turn_generation().get(), 9);
        let error = control.error().unwrap();
        assert_eq!(
            context.checkpoint().unwrap_err(),
            error,
            "an observed original Resource failure does not become user cancellation"
        );
        assert_eq!(
            error.site(),
            Some(OperatorFailureSite {
                operator_ordinal: 7,
                operation: PipelineOperation::Pull,
            })
        );
        assert!(matches!(
            error.cause(),
            crate::runtime::task::ExecutionFailureCause::Kernel(KernelFailure::ResourceExhausted)
        ));
    }

    #[test]
    fn operator_publication_reports_the_original_task_limit_with_its_failure_site() {
        use novarocks_execution_types::failure::{FailureProjection, memory_reason};
        use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
        use novarocks_memory::{
            AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
        };
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::sync::Arc;

        let manager = LocalMemoryManager::for_worker(4096, 0, 1024).unwrap();
        let query = manager.open_query(ExternalRef::new(5, 8), None).unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let control = RuntimeErrorState::default();
        let mut work = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = ValueConversionContext::default();
        let mut context = DriverStep::new(&control, &mut work, &mut conversions)
            .with_memory_context(Some(&scope));
        let step = context.operator_step(7, PipelineOperation::Pull);
        let mut credit = scope.growth();
        credit.set_bytes(1000).unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(512, 8).unwrap();
        scope
            .run(|| {
                let block = unsafe { allocator.alloc(layout) };
                assert!(!block.is_null());
                assert_eq!(query.accounted_bytes(), 1000);
                let error = step.check_publication().unwrap_err();
                assert_eq!(
                    error.site(),
                    Some(OperatorFailureSite {
                        operator_ordinal: 7,
                        operation: PipelineOperation::Pull,
                    })
                );
                let fact = error.failure_fact();
                assert_eq!(fact.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
                let facts = fact.resource().unwrap();
                assert_eq!(facts.committed, Some(1000));
                assert_eq!(
                    facts.requested,
                    Some((512 + ATTRIBUTION_TOKEN_BYTES) as u64)
                );
                unsafe { allocator.dealloc(block, layout) };
            })
            .unwrap();
        drop(credit);
        assert_eq!(query.accounted_bytes(), 0);
    }

    #[test]
    fn a_new_call_starts_a_page_and_nested_phases_share_it() {
        let control = RuntimeErrorState::default();
        let generation = NonZeroU64::new(9).unwrap();
        let mut turn = DriverTurn::new(generation);
        let mut conversions = ValueConversionContext::default();
        {
            let mut step = DriverStep::new(&control, &mut turn, &mut conversions);
            assert_eq!(step.step_work().take(2, 1), 1);
            step.perform(PipelineOperation::Pull, |nested| {
                assert_eq!(nested.step_work().take(2, 2), 1);
                Ok(())
            })
            .unwrap();
            assert_eq!(step.step_work().remaining(2), 0);
        }
        let mut next = DriverStep::new(&control, &mut turn, &mut conversions);
        assert_eq!(next.turn_generation(), generation);
        assert_eq!(next.step_work().remaining(2), 2);
    }
}
