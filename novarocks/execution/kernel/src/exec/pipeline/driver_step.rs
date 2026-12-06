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
use novarocks_spi::connector::{
    ENGINE_OUTPUT_POLICY, ScanOutputPolicy,
    read_stack::{
        ConnectorPollBudget, ConnectorTurn, ConnectorTurnControl, ConnectorTurnObservation,
    },
};
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::{Duration, Instant};

pub(crate) const DEFAULT_TURN_WORK_UNITS: u32 = 64;

/// Work page sizes derived from the output policy frozen by Task preparation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WorkPages(ScanOutputPolicy);

impl WorkPages {
    pub(crate) const ENGINE: Self = Self(ENGINE_OUTPUT_POLICY);

    pub(crate) const fn new(policy: ScanOutputPolicy) -> Self {
        Self(policy)
    }

    pub(crate) const fn output_rows(self) -> NonZeroU32 {
        self.0.max_rows
    }

    pub(crate) fn rows(self) -> usize {
        self.output_rows().get() as usize
    }

    pub(crate) fn words<T>(self) -> usize {
        let element_bytes = size_of::<T>().max(1) as u64;
        usize::try_from((self.0.soft_target_new_column_bytes / element_bytes).max(1))
            .unwrap_or(usize::MAX)
    }
}

/// Visits in the current call, shared by every nested continuation.
#[derive(Default)]
pub(crate) struct StepWork {
    visited: usize,
}

impl StepWork {
    pub(crate) fn remaining(&self, limit: usize) -> usize {
        limit.saturating_sub(self.visited)
    }

    pub(crate) fn take(&mut self, limit: usize, requested: usize) -> usize {
        let taken = self.remaining(limit).min(requested);
        self.visited += taken;
        taken
    }
}

/// One driver turn. The legacy allowance remains during operator migration.
pub struct TurnWork {
    generation: NonZeroU64,
    budget: ConnectorPollBudget,
    connector_control: ConnectorTurnControl,
    connector_turn: ConnectorTurn,
    pages: WorkPages,
    step_work: StepWork,
    started_at: Instant,
    slice: Duration,
    steps: usize,
}
impl TurnWork {
    #[cfg(test)]
    pub(crate) fn new(generation: NonZeroU64, units: u32) -> Self {
        Self::with_pages(generation, units, WorkPages::ENGINE)
    }

    pub(crate) fn with_pages(generation: NonZeroU64, units: u32, pages: WorkPages) -> Self {
        let budget = ConnectorPollBudget::new();
        budget.refill(u64::from(units));
        let (connector_control, connector_turn) = ConnectorTurnControl::new();
        Self {
            generation,
            budget,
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
    pub(crate) fn poll_budget(&self) -> ConnectorPollBudget {
        self.budget.clone()
    }
    #[cfg(test)]
    pub(crate) fn begin_turn(&mut self, units: u32) -> ExecutionResult<()> {
        self.begin_turn_at(units, Instant::now(), Duration::ZERO)
    }

    pub(crate) fn begin_turn_at(
        &mut self,
        units: u32,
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
        self.budget.refill(u64::from(units));
        self.connector_control.begin(started_at + slice);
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
    pub fn remaining(&self) -> u32 {
        u32::try_from(self.budget.remaining()).expect("driver work allowance has u32 width")
    }
    /// A refusal consumes no work. The caller yields, retaining its cursor.
    pub fn try_consume(&mut self, units: u32) -> bool {
        self.budget.try_take(u64::from(units))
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

/// Bind the original Work when a producer runs outside the driver turn.
pub(crate) fn run_work<T>(
    account: Option<&novarocks_memory::Account>,
    step: impl FnOnce() -> ExecutionResult<T>,
) -> ExecutionResult<T> {
    match account {
        Some(account) => account.run_work_scope(step).map_err(work_failure)?,
        None => step(),
    }
}

pub(crate) fn check_work(account: Option<&novarocks_memory::Account>) -> ExecutionResult<()> {
    if let Some(account) = account {
        account
            .check_work_publication()
            .map_err(|cause| work_failure(cause.into()))?;
    }
    Ok(())
}

/// The caller holds the original queue lock and has checked closure. Any
/// replacement storage must be ready before deciding first visibility.
pub(crate) fn publish_to_queue<T>(
    account: Option<&novarocks_memory::Account>,
    queue: &mut std::collections::VecDeque<T>,
    value: T,
) -> ExecutionResult<()> {
    let mut replacement = None;
    if queue.len() == queue.capacity() {
        let mut next = std::collections::VecDeque::new();
        let capacity = queue.len().saturating_mul(2).max(4);
        run_work(account, || {
            next.try_reserve_exact(capacity).map_err(|source| {
                ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
                    requested: capacity.saturating_mul(size_of::<T>()),
                    source,
                })
            })
        })?;
        replacement = Some(next);
    }
    check_work(account)?;
    if let Some(mut next) = replacement {
        next.append(queue);
        *queue = next;
    }
    queue.push_back(value);
    Ok(())
}

pub(crate) fn work_failure(failure: novarocks_memory::WorkPublicationError) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_memory_failure::WorkPublicationFailure(failure))
}

pub struct DriverStep<'a> {
    control: &'a RuntimeErrorState,
    work: &'a mut TurnWork,
    value_conversions: &'a mut ValueConversionContext,
    site: Option<OperatorFailureSite>,
    delivery_account: Option<&'a novarocks_memory::Account>,
}
impl<'a> DriverStep<'a> {
    pub(crate) fn new(
        control: &'a RuntimeErrorState,
        work: &'a mut TurnWork,
        value_conversions: &'a mut ValueConversionContext,
    ) -> Self {
        work.step_work = StepWork::default();
        work.steps += 1;
        Self {
            control,
            work,
            value_conversions,
            site: None,
            delivery_account: None,
        }
    }
    pub(crate) fn with_delivery_account(
        mut self,
        account: Option<&'a novarocks_memory::Account>,
    ) -> Self {
        self.delivery_account = account;
        self
    }

    pub(crate) fn delivery_account(&self) -> Option<&'a novarocks_memory::Account> {
        self.delivery_account
    }

    pub(crate) fn check_publication(&self) -> ExecutionResult<()> {
        check_work(self.delivery_account).map_err(|error| self.locate(error))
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
            delivery_account: self.delivery_account,
            site: Some(OperatorFailureSite {
                operator_ordinal,
                operation,
            }),
        }
    }
    /// Preserve the semantic phase while a shape performs work through drive.
    /// The ordinal, allowance and reporting owner remain the same short borrow.
    pub(crate) fn perform<T>(
        &mut self,
        operation: PipelineOperation,
        action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<T>,
    ) -> ExecutionResult<T> {
        let mut scoped = DriverStep {
            control: self.control,
            work: &mut *self.work,
            value_conversions: &mut *self.value_conversions,
            delivery_account: self.delivery_account,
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
    /// Borrow the actual driver's serial conversion state for this call.
    /// The borrow cannot escape the step or cross an asynchronous boundary.
    pub fn value_conversions(&mut self) -> &mut ValueConversionContext {
        self.value_conversions
    }
    /// Borrow disjoint driver fields for one synchronous value operation.
    /// The failure port and conversion state keep their original owners.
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

    pub fn work(&mut self) -> &mut TurnWork {
        self.work
    }
    /// Observing another owner's stop does not invent a user cancellation.
    pub fn checkpoint(&self) -> ExecutionResult<()> {
        match self.control.error() {
            Some(original) => Err(original),
            None => Ok(()),
        }
    }
}

/// Test callers get a real turn and the complete step result. Quota and
/// cross-step custody tests retain their own explicit TurnWork instead.
#[cfg(test)]
pub(super) fn with_test_step<T>(
    state: &crate::runtime::runtime_state::RuntimeState,
    action: impl FnOnce(&mut DriverStep<'_>) -> T,
) -> T {
    let control = state.error_state();
    let mut turn = TurnWork::new(std::num::NonZeroU64::MIN, DEFAULT_TURN_WORK_UNITS);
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
    fn failure_location_and_work_allowance_share_the_same_short_step() {
        let control = RuntimeErrorState::default();
        let mut work = TurnWork::new(NonZeroU64::new(9).unwrap(), 3);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut context = DriverStep::new(&control, &mut work, &mut value_conversions);
        {
            let mut step = context.operator_step(7, PipelineOperation::Pull);
            assert!(step.work().try_consume(2));
            step.report_failure(KernelFailure::ResourceExhausted.into());
        }
        assert_eq!(context.work().remaining(), 1);
        assert_eq!(context.work().generation().get(), 9);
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
    fn repeated_and_nested_calls_share_one_turn_allowance() {
        let mut work = TurnWork::new(NonZeroU64::new(9).unwrap(), 3);
        assert!(work.try_consume(2));
        assert!(!work.try_consume(2));
        assert_eq!(work.remaining(), 1);
        assert!(work.try_consume(1));
        assert!(!work.try_consume(1));
        assert_eq!(work.generation().get(), 9);
    }
}
