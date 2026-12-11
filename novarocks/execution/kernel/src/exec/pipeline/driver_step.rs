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
use novarocks_functions::KernelFailure;
use novarocks_connector_api::connector::{
    ENGINE_OUTPUT_POLICY, ScanOutputPolicy,
    read_stack::{ConnectorTurn, ConnectorTurnPort},
};
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use crate::runtime::node_memory::{FundingOperation, FundingRequest};

use funding::DriverFundingTurn;
pub use funding::FundingPoll;
pub(super) use funding::memory_wait;

mod funding;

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
    generation: NonZeroU64,
    connector_control: ConnectorTurnControl,
    connector_turn: ConnectorTurn,
    pages: WorkPages,
    step_work: StepWork,
    started_at: Instant,
    slice: Duration,
    steps: usize,
    pub(super) funding: DriverFundingTurn,
}
impl DriverTurn {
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
            generation,
            connector_control,
            connector_turn,
            pages,
            step_work: StepWork::default(),
            started_at: Instant::now(),
            slice: Duration::ZERO,
            steps: 0,
            funding: DriverFundingTurn::new(),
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
    scope: Option<&'a novarocks_memory::MemoryScope>,
}

impl<'a> PublicationMemory<'a> {
    #[cfg(test)]
    pub(crate) fn for_task(scope: &'a novarocks_memory::MemoryScope) -> Self {
        Self { scope: Some(scope) }
    }

    pub(crate) fn check(self) -> ExecutionResult<()> {
        match self.scope {
            Some(scope) => scope
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause)),
            None => Ok(()),
        }
    }

    pub(crate) fn run<T>(self, run: impl FnOnce() -> ExecutionResult<T>) -> ExecutionResult<T> {
        match self.scope {
            Some(scope) => scope
                .run(run)
                .map_err(|cause| ExecutionFailure::pooled_memory_refusal(scope, cause.into()))?,
            None => run(),
        }
    }
}

pub struct DriverStep<'a> {
    control: &'a RuntimeErrorState,
    work: &'a mut DriverTurn,
    value_conversions: &'a mut ValueConversionContext,
    site: Option<OperatorFailureSite>,
    memory_scope: Option<&'a novarocks_memory::MemoryScope>,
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
            memory_scope: None,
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

    pub(crate) fn with_memory_scope(
        mut self,
        scope: Option<&'a novarocks_memory::MemoryScope>,
    ) -> Self {
        self.memory_scope = scope;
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

    pub(crate) fn publication_memory(&self) -> PublicationMemory<'a> {
        PublicationMemory {
            scope: self.memory_scope,
        }
    }

    pub(crate) fn check_publication(&self) -> ExecutionResult<()> {
        self.publication_memory()
            .check()
            .map_err(|error| self.locate(error))
    }

    /// Bind a new request to this operator and its original Task memory.
    pub fn bind_funding_request<O: FundingOperation>(
        &self,
        operation: O,
    ) -> ExecutionResult<FundingRequest<O>> {
        let node = self
            .work
            .funding
            .node()
            .ok_or_else(missing_funding_context)?;
        let holder = self
            .site
            .and_then(|site| self.work.funding.holder(site.operator_ordinal))
            .ok_or_else(missing_funding_context)?;
        let scope = self.memory_scope.ok_or_else(missing_funding_context)?;
        FundingRequest::new_pooled(node.clone(), scope.clone(), holder, operation).map_err(
            |cause| ExecutionFailure::from_domain(novarocks_memory_failure::CapacityFailure(cause)),
        )
    }

    /// The original driver retries outside the Task memory scope. The operator still owns custody of its input and result.
    pub fn poll_funding_request<O: FundingOperation>(
        &mut self,
        request: &FundingRequest<O>,
    ) -> ExecutionResult<FundingPoll<O::Authorization>> {
        let node = self
            .work
            .funding
            .node()
            .ok_or_else(missing_funding_context)?;
        let holder = self
            .site
            .and_then(|site| self.work.funding.holder(site.operator_ordinal));
        let same_owner = self
            .memory_scope
            .is_some_and(|scope| request.original_memory().record_ref() == scope.record_ref());
        if !same_owner || holder != Some(request.holder()) || !request.belongs_to(node) {
            return Err(self.locate(missing_funding_context()));
        }
        self.work.funding.poll(request).ok_or_else(|| {
            self.locate(
                KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
                    "original funding request was already consumed or withdrawn",
                ))
                .into(),
            )
        })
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
            memory_scope: self.memory_scope,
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
            memory_scope: self.memory_scope,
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
            memory_scope: self.memory_scope,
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

fn missing_funding_context() -> ExecutionFailure {
    KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
        "funding request does not belong to the current operator and Task memory",
    ))
    .into()
}

/// Test callers get a real turn and the complete call result. Tests
/// for cross-call custody retain their original turn explicitly.
#[cfg(test)]
pub(super) fn with_test_step<T>(
    state: &crate::runtime::runtime_state::RuntimeState,
    action: impl FnOnce(&mut DriverStep<'_>) -> T,
) -> T {
    let control = state.error_state();
    let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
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
            .open_memory_scope(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let control = RuntimeErrorState::default();
        let mut work = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = ValueConversionContext::default();
        let mut context =
            DriverStep::new(&control, &mut work, &mut conversions).with_memory_scope(Some(&scope));
        let step = context.operator_step(7, PipelineOperation::Pull);
        let credit = scope.try_prepaid(1000).unwrap();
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
