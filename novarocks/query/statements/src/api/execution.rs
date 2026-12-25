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

use std::{fmt, future::Future, pin::Pin, sync::Arc};

use novarocks_workload_control::{CancellationReason, WorkCancellationRequester, WorkOwner};

#[cfg(test)]
use super::BackendExecutionContractError;
use super::{
    AttemptPreparationPort, BackendLogicalExecutionSeed, ComputationReadyToken,
    InternalComputationConsumer,
};
use crate::admitted_query_context::QueryResultCapacityBinding;
use crate::preparation::{ExecutionFinishBoundary, FrozenExecutionDescription};

/// A product-independent query operation.
///
/// The request directly owns SQL's typed, topology-free distributed plan and
/// its validated application contracts. Attempts read those values without a
/// serialization or decoding layer.
pub struct QueryExecutionRequest {
    pub(crate) memory_control: Option<crate::session_control::StatementMemoryControl>,
    pub(crate) decision: Option<Arc<crate::cancellation::StatementDecision>>,
    description: FrozenExecutionDescription,
    seed: BackendLogicalExecutionSeed,
    internal_consumer: Option<Arc<dyn InternalComputationConsumer>>,
    result_capacity: Option<QueryResultCapacityBinding>,
}

impl QueryExecutionRequest {
    pub fn with_memory_control(
        mut self,
        control: Option<crate::session_control::StatementMemoryControl>,
    ) -> Self {
        self.memory_control = control;
        self
    }

    /// Bind the SAME per-request FE installer and original observation owner.
    /// This does not install an actor or admit any Backend work.
    pub fn with_logical_runtime(mut self, runtime: crate::api::LogicalRuntimeComposition) -> Self {
        self.seed.bind_runtime(runtime);
        self
    }

    /// The process table that accepts and installs this execution.
    pub(crate) fn logical_installer(
        &self,
    ) -> Result<Arc<dyn crate::api::LogicalRuntimeInstall>, QueryExecutionError> {
        self.seed.installer().ok_or_else(|| {
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "the original request has no logical runtime composition",
            )
        })
    }

    /// Preserve the statement decision across pre-install failure and original role exit.
    pub fn with_statement_decision(
        mut self,
        decision: Option<Arc<crate::cancellation::StatementDecision>>,
    ) -> Self {
        self.decision = decision;
        self
    }

    pub const fn kind(&self) -> QueryExecutionKind {
        self.description.kind()
    }

    /// Atomically bind the semantic description to its role-local Backend
    /// capabilities.
    ///
    /// The opaque seed has no public constructor and cannot be detached from
    /// this request. Its plan seal is copied from the already frozen
    /// description here, including for plans that contain no scans. A rejected
    /// request drops the exact seed; an accepted request can bind it to only
    /// the open ticket minted for that logical execution.
    pub fn bind(
        description: FrozenExecutionDescription,
        attempts: impl AttemptPreparationPort,
    ) -> Self {
        let seed = BackendLogicalExecutionSeed::issue(description.plan_identity(), attempts);
        Self {
            memory_control: None,
            decision: None,
            description,
            seed,
            internal_consumer: None,
            result_capacity: None,
        }
    }

    /// Retains the original admitted runtime binding outside the Backend seed.
    /// Cloning this binding preserves its original result-activity authority.
    pub fn with_result_capacity(
        mut self,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, QueryExecutionError> {
        if self.result_capacity.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "logical execution result capacity is already bound",
            ));
        }
        self.result_capacity = Some(capacity);
        Ok(self)
    }

    pub(crate) fn validate_result_capacity(
        &self,
        scope: &novarocks_workload_control::WorkScope,
    ) -> Result<(), QueryExecutionError> {
        if self
            .result_capacity
            .as_ref()
            .is_some_and(|capacity| !capacity.window_alias().is_for_scope(scope))
        {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "logical execution result capacity belongs to a foreign work scope",
            ));
        }
        Ok(())
    }

    /// Registers the fixed application consumer for an internal computation.
    /// The frozen finish boundary determines whether this capability is legal;
    /// registering a consumer cannot change client EOF or Task completion.
    pub fn with_internal_consumer(
        mut self,
        consumer: Arc<dyn InternalComputationConsumer>,
    ) -> Result<Self, QueryExecutionError> {
        if self.description.finish_boundary() != ExecutionFinishBoundary::ComputationReady {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "an internal consumer requires the frozen computation-ready finish boundary",
            ));
        }
        if self.internal_consumer.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "an internal computation consumer is already registered",
            ));
        }
        self.internal_consumer = Some(consumer);
        Ok(self)
    }

    /// Checks registration before the supervisor may open Backend resources.
    pub(crate) fn validate_internal_consumer(&self) -> Result<(), QueryExecutionError> {
        let internal =
            self.description.finish_boundary() == ExecutionFinishBoundary::ComputationReady;
        if internal != self.internal_consumer.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "the frozen finish boundary and internal consumer registration differ",
            ));
        }
        Ok(())
    }

    pub(crate) fn original_internal_consumer(
        &self,
    ) -> Option<Arc<dyn InternalComputationConsumer>> {
        self.internal_consumer.as_ref().map(Arc::clone)
    }

    #[cfg(test)]
    pub(crate) fn try_from_parts(
        description: FrozenExecutionDescription,
        seed: BackendLogicalExecutionSeed,
    ) -> Result<Self, BackendExecutionContractError> {
        if description.plan_identity() != seed.plan() {
            return Err(BackendExecutionContractError::ForeignLogicalSeedPlan);
        }
        Ok(Self {
            memory_control: None,
            decision: None,
            description,
            seed,
            internal_consumer: None,
            result_capacity: None,
        })
    }

    pub const fn description(&self) -> &FrozenExecutionDescription {
        &self.description
    }

    pub(crate) fn parts_match(&self) -> bool {
        self.description.plan_identity() == self.seed.plan()
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        FrozenExecutionDescription,
        BackendLogicalExecutionSeed,
        Option<Arc<dyn InternalComputationConsumer>>,
        Option<QueryResultCapacityBinding>,
    ) {
        assert_eq!(
            self.description.plan_identity(),
            self.seed.plan(),
            "executable request must retain its atomically issued backend seed"
        );
        (
            self.description,
            self.seed,
            self.internal_consumer,
            self.result_capacity,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum QueryExecutionKind {
    Read,
    Write,
    Statistics,
    Maintenance,
}

pub use novarocks_coordination_types::{QueryExecutionError, QueryExecutionErrorKind};

pub use crate::coordination::{
    LocalExecutionDisposition, LogicalActorExitPhase, LogicalExecutionExitObserver,
    LogicalExecutionExitReceipt, LogicalExecutionExitView, LogicalExecutionStartAttempt,
    LogicalOwnerFailureObservation, OriginalBackgroundActionInput, OriginalLogicalStartInput,
    RemoteExecutionDisposition,
};

pub type QueryExecutionFuture = Pin<
    Box<
        dyn Future<Output = Result<ExecutionOutputObligation, QueryExecutionError>>
            + Send
            + 'static,
    >,
>;

/// A single initial execution reserved before statement preparation.
///
/// The identity is correlation data; starting still consumes the admitted
/// Work owner. The private issuer binds this move-only reservation to the
/// same supervisor that allocated it.
#[must_use = "a reservation can be consumed by one start or deliberately abandoned"]
pub struct ReservedExecutionIdentity {
    execution: novarocks_execution_types::QueryExecutionId,
    issuer: Arc<()>,
}

impl fmt::Debug for ReservedExecutionIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReservedExecutionIdentity")
            .field("execution", &self.execution)
            .finish_non_exhaustive()
    }
}

impl ReservedExecutionIdentity {
    pub const fn execution(&self) -> novarocks_execution_types::QueryExecutionId {
        self.execution
    }

    pub(crate) fn issued(
        execution: novarocks_execution_types::QueryExecutionId,
        issuer: Arc<()>,
    ) -> Self {
        Self { execution, issuer }
    }

    pub(crate) fn issued_by(
        &self,
        issuer: &Arc<()>,
    ) -> Result<novarocks_execution_types::QueryExecutionId, QueryExecutionError> {
        if !Arc::ptr_eq(&self.issuer, issuer) {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "execution reservation belongs to a different supervisor",
            ));
        }
        Ok(self.execution)
    }
}

/// Crate-private process driver behind the bounded client capability.
pub(crate) trait QueryExecutionDriver: Send + Sync + 'static {
    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError>;
    fn prepare_observed_start(
        &self,
        request: QueryExecutionRequest,
        reserved: Option<ReservedExecutionIdentity>,
    ) -> Result<
        OriginalLogicalStartInput,
        (
            QueryExecutionError,
            QueryExecutionRequest,
            Option<ReservedExecutionIdentity>,
        ),
    > {
        Err((
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "this driver has no original observed-start source",
            ),
            request,
            reserved,
        ))
    }
    fn start_observed_in(
        &self,
        _input: &mut Option<OriginalLogicalStartInput>,
        _owner: &mut Option<WorkOwner>,
        _ready: &mut Option<QueryExecutionFuture>,
        _exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<(), QueryExecutionError> {
        Err(QueryExecutionError::new(
            QueryExecutionErrorKind::InvalidRequest,
            "this driver has no original observed-start source",
        ))
    }
    fn prepare_background_action_in(
        &self,
        _owner: &Option<WorkOwner>,
        _context: &mut Option<crate::admitted_query_context::QueryExecutionContext>,
        _permit: &mut Option<novarocks_workload_control::QueryConcurrencyPermit>,
        _action: &mut Option<Box<dyn crate::session_control::GovernedBackgroundAction>>,
        _destination: &mut Option<crate::coordination::OriginalBackgroundActionInput>,
    ) -> Result<(), QueryExecutionError> {
        Err(QueryExecutionError::new(
            QueryExecutionErrorKind::InvalidRequest,
            "this driver has no original background action source",
        ))
    }
    fn start_background_action_in(
        &self,
        _input: &mut Option<crate::coordination::OriginalBackgroundActionInput>,
        _owner: &mut Option<WorkOwner>,
        _ready: &mut Option<crate::session_control::BackgroundActionReady>,
        _exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<LogicalExecutionStartAttempt, QueryExecutionError> {
        Err(QueryExecutionError::new(
            QueryExecutionErrorKind::InvalidRequest,
            "this driver has no original background action source",
        ))
    }
    fn start(
        &self,
        request: QueryExecutionRequest,
        owner: WorkOwner,
        reserved: Option<ReservedExecutionIdentity>,
    ) -> QueryExecutionFuture;
}

/// Cloneable capability for starting logical executions.
///
/// Starting consumes the single work owner. A caller therefore cannot submit
/// one governed responsibility twice or omit governance accidentally.
///
/// ```compile_fail
/// use crate::api::{QueryExecutionClient, QueryExecutionRequest};
/// fn start_without_governance(
///     client: &QueryExecutionClient,
///     request: QueryExecutionRequest,
/// ) {
///     let _ = client.start(request);
/// }
/// ```
#[derive(Clone)]
pub struct QueryExecutionClient {
    driver: Arc<dyn QueryExecutionDriver>,
}

impl QueryExecutionClient {
    pub(crate) fn new(driver: impl QueryExecutionDriver) -> Self {
        Self {
            driver: Arc::new(driver),
        }
    }

    /// Construct the original move-only input header before borrowing a stable
    /// publisher. Refusal returns the exact request/reservation unchanged.
    pub fn prepare_observed_start(
        &self,
        request: QueryExecutionRequest,
        reserved: Option<ReservedExecutionIdentity>,
    ) -> Result<
        OriginalLogicalStartInput,
        (
            QueryExecutionError,
            QueryExecutionRequest,
            Option<ReservedExecutionIdentity>,
        ),
    > {
        self.driver.prepare_observed_start(request, reserved)
    }
    /// Accepting the start registers its own task. A refusal leaves `input` and
    /// `owner` with the caller unchanged.
    pub fn start_observed_in(
        &self,
        input: &mut Option<OriginalLogicalStartInput>,
        owner: &mut Option<WorkOwner>,
        ready: &mut Option<QueryExecutionFuture>,
        exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<(), QueryExecutionError> {
        self.driver.start_observed_in(input, owner, ready, exit)
    }
    /// Install exact already-admitted job inputs in their stable original Source.
    /// Refusal preserves all source and destination slots; no Root is acquired.
    pub fn prepare_background_action_in(
        &self,
        owner: &Option<WorkOwner>,
        context: &mut Option<crate::admitted_query_context::QueryExecutionContext>,
        permit: &mut Option<novarocks_workload_control::QueryConcurrencyPermit>,
        action: &mut Option<Box<dyn crate::session_control::GovernedBackgroundAction>>,
        destination: &mut Option<crate::coordination::OriginalBackgroundActionInput>,
    ) -> Result<(), QueryExecutionError> {
        self.driver
            .prepare_background_action_in(owner, context, permit, action, destination)
    }
    /// Move the original Root into the same bank. Finish the returned tail only
    /// after every publisher lock exits and both receivers are stable.
    pub fn start_background_action_in(
        &self,
        input: &mut Option<crate::coordination::OriginalBackgroundActionInput>,
        owner: &mut Option<WorkOwner>,
        ready: &mut Option<crate::session_control::BackgroundActionReady>,
        exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<LogicalExecutionStartAttempt, QueryExecutionError> {
        self.driver
            .start_background_action_in(input, owner, ready, exit)
    }
    pub fn start(&self, request: QueryExecutionRequest, owner: WorkOwner) -> QueryExecutionFuture {
        self.driver.start(request, owner, None)
    }

    pub fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        self.driver.reserve_identity()
    }

    pub fn start_reserved(
        &self,
        request: QueryExecutionRequest,
        owner: WorkOwner,
        reserved: ReservedExecutionIdentity,
    ) -> QueryExecutionFuture {
        self.driver.start(request, owner, Some(reserved))
    }
}

/// Driver-owned control of a running logical execution.
pub trait ExecutionControl: Send + 'static {
    fn request_cancel(&self) -> Result<(), QueryExecutionError>;
}

impl ExecutionControl for WorkCancellationRequester {
    fn request_cancel(&self) -> Result<(), QueryExecutionError> {
        self.request(CancellationReason::Requested)
            .map_err(|error| {
                use novarocks_execution_types::failure::FailureProjection;
                QueryExecutionError::from_execution(
                    crate::execution_error::ExecutionFailureInput::new(
                        error.failure_fact(),
                        novarocks_execution_types::SafeDetail::truncating(
                            "query workload control refused the cancellation request",
                        ),
                        crate::execution_error::ExecutionFailureSite::Coordinator,
                    ),
                )
            })
    }
}

/// Move-only checked obligation for the initial logical execution output.
///
/// In the Rows phase this retains the original result consumer and its schema
/// delivery. Dropping an uncompleted delivery reports Dropped to the original
/// actor, which records failure; Drop does not complete that delivery.
/// Taking the output transfers this same obligation to its consumer.
///
/// Completion and computation-ready phases carry control and observation
/// facts. After output handoff this value retains only those interfaces.
/// The supervised logical execution continues to own the original Work and
/// convergence. Dropping this value neither cancels that Work nor proves its
/// physical exit or resource release.
///
/// ```compile_fail
/// use crate::api::ExecutionOutputObligation;
/// fn duplicate(obligation: ExecutionOutputObligation) {
///     let _copy = obligation.clone();
/// }
/// ```
pub struct ExecutionOutputObligation {
    control: Box<dyn ExecutionControl>,
    output: Option<crate::api::ExecutionOutput>,
    ready: Option<ComputationReadyToken>,
    original_exit: Option<LogicalExecutionExitObserver>,
}

impl ExecutionOutputObligation {
    pub(crate) fn new(control: impl ExecutionControl, output: crate::api::ExecutionOutput) -> Self {
        Self {
            control: Box::new(control),
            output: Some(output),
            ready: None,
            original_exit: None,
        }
    }

    pub(crate) fn computation_ready(
        control: impl ExecutionControl,
        token: ComputationReadyToken,
    ) -> Self {
        Self {
            control: Box::new(control),
            output: None,
            ready: Some(token),
            original_exit: None,
        }
    }

    pub(crate) fn retain_original_exit(&mut self, observer: LogicalExecutionExitObserver) {
        assert!(self.original_exit.is_none());
        self.original_exit = Some(observer);
    }
    /// Move the convenience start's exact observation into a stable receiver.
    pub fn take_exit_observer(&mut self) -> Option<LogicalExecutionExitObserver> {
        self.original_exit.take()
    }
    /// Observes the accepted computation cut without granting publication rights.
    pub const fn ready_token(&self) -> Option<&ComputationReadyToken> {
        self.ready.as_ref()
    }

    pub fn request_cancel(&self) -> Result<(), QueryExecutionError> {
        self.control.request_cancel()
    }

    /// Transfers the single result consumer to the protocol/application owner.
    /// Cancellation remains available on this handle while that output is in
    /// use, and taking it twice cannot create another consumer.
    pub(crate) fn has_rows_output(&self) -> bool {
        matches!(self.output, Some(crate::api::ExecutionOutput::Rows(_)))
    }
    pub fn take_output(&mut self) -> Option<crate::api::ExecutionOutput> {
        self.output.take()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;
    use crate::api::ExecutionOutput;
    use novarocks_workload_control::{
        ResourceConfig, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
    };

    struct RecordingControl(Arc<AtomicBool>);

    impl ExecutionControl for RecordingControl {
        fn request_cancel(&self) -> Result<(), QueryExecutionError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn execution_output_obligation_transfers_output_once_and_keeps_control() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut obligation = ExecutionOutputObligation::new(
            RecordingControl(Arc::clone(&cancelled)),
            ExecutionOutput::Completion,
        );
        assert!(matches!(
            obligation.take_output(),
            Some(ExecutionOutput::Completion)
        ));
        assert!(obligation.take_output().is_none());
        obligation.request_cancel().unwrap();
        assert!(cancelled.load(Ordering::SeqCst));
    }

    #[test]
    fn execution_output_obligation_requests_cancellation_without_owning_work() {
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024,
                control_bytes: 128,
                per_scope_bytes: 896,
            },
        )
        .unwrap();
        control.mark_ready().unwrap();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let obligation = ExecutionOutputObligation::new(
            work.owner.cancellation_requester(),
            ExecutionOutput::Completion,
        );

        obligation.request_cancel().unwrap();
        assert_eq!(
            scope.cancellation().unwrap().reason(),
            Some(CancellationReason::Requested)
        );
        assert_eq!(control.snapshot().root_responsibilities, 1);

        drop(obligation);
        work.owner.complete();
        work.business.release();
    }

    #[tokio::test]
    async fn cancellation_refusal_retains_the_actual_released_work_fact() {
        use crate::execution_error::ExecutionFailureSite;
        use novarocks_execution_types::failure::{FailureEvidence, FailureProjection};
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024,
                control_bytes: 128,
                per_scope_bytes: 896,
            },
        )
        .unwrap();
        control.mark_ready().unwrap();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let requester = work.owner.cancellation_requester();
        work.owner.complete();
        work.business.release();
        scope.wait_released().await;
        let original = requester
            .request(CancellationReason::Requested)
            .unwrap_err();
        assert!(matches!(
            original,
            novarocks_workload_control::WorkError::Released
        ));
        let error = ExecutionControl::request_cancel(&requester).unwrap_err();
        let input = error
            .execution_failure()
            .expect("original Work fact must survive the control boundary");
        assert_eq!(input.fact(), original.failure_fact());
        assert_eq!(input.fact().evidence(), FailureEvidence::StopObservation);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(
            input.detail().as_str(),
            "query workload control refused the cancellation request"
        );
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }
}
