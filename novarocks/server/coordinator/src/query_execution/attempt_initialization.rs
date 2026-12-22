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

//! Event-driven initialization of one exact distributed attempt.
//!
//! The initializer owns the immutable logical artifacts while it reacquires
//! attempt access and opens eager split sources. Each synchronous Connector call is
//! one supervised process job, with no second capacity wait after query
//! admission. Only
//! [`AttemptReady`] can hand the artifacts,
//! source plan, and sealed credential leases to task-round construction.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use crate::query_execution::artifact::FragmentId;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext, ConnectorRequestScope,
};
use novarocks_connector_types::ConnectorError;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_execution_types::failure::SharedFailureCause;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use crate::query_execution::artifact::{PreparedDistributedQuery, ValidatedFragmentSchedule};
use crate::query_execution::completion::QueryAttemptReservation;
use crate::query_execution::contract::{DistributedQueryError, DistributedQueryErrorKind};
use crate::query_execution::lifecycle_plan::{
    AttemptCredentialLeaseCollector, QueryCredentialLeases,
};
use crate::query_execution::split_assignment::{RoundSplitSource, ScanNodeKey};
use crate::query_execution::split_assignment_round::{
    OpenRoundSplitSources, OpenedRoundSplitSource, RoundSplitAssignmentPlan,
    RoundSplitSourceRecipe, assignment_targets,
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::runtime_filter::feedback::RuntimeFilterFeedbackState;
use crate::task_execution::blocking_io::{
    ConnectorBlockingIoAdmission, ConnectorBlockingIoError, ConnectorBlockingIoResponsibility,
    ConnectorBlockingIoSupervisor, ConnectorOperationJob as ConnectorBlockingIoJob,
};
use novarocks_query::api::StatementBackendHealthFailure;
use novarocks_workload_control::{ResultWindowAlias, WorkScope};

fn failed(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::Failed, message)
}

fn failed_connector(error: ConnectorError) -> DistributedQueryError {
    DistributedQueryError::from_source(
        DistributedQueryErrorKind::Failed,
        SharedFailureCause::new(error),
    )
}

/// Credential material stays under its planning collector until every split
/// source of this exact attempt is open.
pub(crate) enum RoundCredentialLeaseSource {
    Fresh {
        collector: Arc<AttemptCredentialLeaseCollector>,
        request_scope: ConnectorRequestScope,
    },
    Reservation {
        reservation: Option<QueryAttemptReservation>,
        observed_collected: Option<Arc<AtomicBool>>,
    },
}

impl RoundCredentialLeaseSource {
    /// A component fixture uses the original one-shot drain implementation.
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn test_into_credential_leases(
        self,
    ) -> Result<QueryCredentialLeases, DistributedQueryError> {
        let mut source = self;
        source.drain_credential_leases()
    }

    pub(crate) fn fresh(execution: QueryExecutionId) -> Self {
        Self::Fresh {
            collector: AttemptCredentialLeaseCollector::new(execution),
            request_scope: ConnectorRequestScope::new(),
        }
    }

    pub(crate) fn connector_request_context(
        &self,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorRequestContext, String> {
        match self {
            Self::Fresh {
                collector,
                request_scope,
            } => {
                let context = context
                    .with_request_scope(request_scope.clone())
                    .with_storage_resolver(collector.storage_resolver())
                    .with_vended_credential_lease_sink(collector.sink());
                Ok(context)
            }
            Self::Reservation { reservation, .. } => reservation
                .as_ref()
                .expect("attempt reservation exists before credential sealing")
                .connector_request_context(
                    context,
                    #[cfg(novarocks_dev_controls)]
                    None,
                ),
        }
    }

    fn publish_observed(&self) {
        if let Self::Reservation {
            observed_collected: Some(observed_collected),
            reservation: Some(reservation),
        } = self
            && reservation.has_collected_credential_leases()
        {
            observed_collected.store(true, Ordering::Release);
        }
    }

    fn drain_credential_leases(&mut self) -> Result<QueryCredentialLeases, DistributedQueryError> {
        self.publish_observed();
        match self {
            Self::Fresh { collector, .. } => collector.drain_credential_leases(),
            Self::Reservation { reservation, .. } => reservation
                .as_ref()
                .expect("original attempt reservation remains installed")
                .drain_credential_leases(),
        }
    }
}

impl Drop for RoundCredentialLeaseSource {
    fn drop(&mut self) {
        self.publish_observed();
        if let Self::Fresh { collector, .. } = self {
            // A terminal holder may keep the collector alive after this source
            // exits. Close its production rights without claiming actual exit.
            let _ = collector.seal_for_terminal();
        }
        // A still-owned Reservation seals through its own Drop; a consumed
        // Drained collector keeps the same immutable storage table.
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AttemptSourceIdentity {
    execution_id: QueryExecutionId,
    fragment_id: FragmentId,
    plan_node_id: i32,
    generation: ConnectorReadBinding,
}

struct AttemptSourceRecipe<R> {
    identity: AttemptSourceIdentity,
    recipe: R,
}

struct OpenedAttemptSource<O> {
    identity: AttemptSourceIdentity,
    opened: O,
}

type AttemptSourceOpenOutcome<O> =
    Result<Result<OpenedAttemptSource<O>, DistributedQueryError>, ConnectorBlockingIoError>;

trait SerialAttemptInitialization: Send + Sized + 'static {
    type Ready: Send + 'static;
    type Recipe: Send + 'static;
    type Opened: Send + 'static;
    type Opening: Send + 'static;

    fn execution_id(&self) -> QueryExecutionId;

    fn next_source_recipe(
        &mut self,
    ) -> Result<Option<AttemptSourceRecipe<Self::Recipe>>, DistributedQueryError>;

    fn begin_open(
        recipe: AttemptSourceRecipe<Self::Recipe>,
        supervisor: &ConnectorBlockingIoSupervisor,
    ) -> Self::Opening;
    fn poll_open_in(
        opening: &mut Self::Opening,
        cx: &mut std::task::Context<'_>,
        outcome: &mut Option<AttemptSourceOpenOutcome<Self::Opened>>,
    ) -> std::task::Poll<()>;

    /// Raw health is separate from a business outcome and never proves exit.
    fn opening_health(_: &Self::Opening) -> Option<StatementBackendHealthFailure> {
        None
    }

    fn accept_opened(&mut self, opened: Self::Opened) -> Result<(), DistributedQueryError>;

    fn finish_in(&mut self, ready: &mut Option<Self::Ready>) -> Result<(), DistributedQueryError>;

    fn close_in(&mut self, job: &mut Option<ConnectorBlockingIoJob<()>>);
}

#[derive(Clone)]
struct AttemptInitializationLifecycle {
    deadline: Instant,
    cancellation: novarocks_workload_control::CancellationView,
}

impl AttemptInitializationLifecycle {
    fn governed(
        deadline: Instant,
        cancellation: novarocks_workload_control::CancellationView,
    ) -> Self {
        Self {
            deadline,
            cancellation,
        }
    }

    fn check(&self) -> Result<(), DistributedQueryError> {
        if self.cancellation.reason().is_some() {
            return Err(failed("query cancelled while initializing its attempt"));
        }
        if Instant::now() >= self.deadline {
            return Err(failed(
                "query deadline elapsed while initializing its attempt",
            ));
        }
        Ok(())
    }
}

/// Original serial initialization frame. Every await borrows these same fields;
/// cancellation never transfers the only job, opened result, or close receipt
/// into the transient polling future.
struct InitializationProgress<S: SerialAttemptInitialization> {
    state: S,
    supervisor: ConnectorBlockingIoSupervisor,
    lifecycle: AttemptInitializationLifecycle,
    expected: Option<AttemptSourceIdentity>,
    opening: Option<S::Opening>,
    outcome: Option<AttemptSourceOpenOutcome<S::Opened>>,
    close_job: Option<ConnectorBlockingIoJob<()>>,
    close_outcome: Option<Result<(), ConnectorBlockingIoError>>,
    failure: Option<DistributedQueryError>,
    source_failure: Option<DistributedQueryError>,
    ready: Option<S::Ready>,
    closing: bool,
}

impl<S: SerialAttemptInitialization> InitializationProgress<S> {
    fn new(
        supervisor: ConnectorBlockingIoSupervisor,
        lifecycle: AttemptInitializationLifecycle,
        state: S,
    ) -> Self {
        Self {
            state,
            supervisor,
            lifecycle,
            expected: None,
            opening: None,
            outcome: None,
            close_job: None,
            close_outcome: None,
            failure: None,
            source_failure: None,
            ready: None,
            closing: false,
        }
    }

    async fn initialize(&mut self) -> Result<(), DistributedQueryError> {
        if self.closing {
            return Err(failed("attempt initialization already entered close"));
        }
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = self.advance().await;
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }

    async fn advance(&mut self) -> Result<(), DistributedQueryError> {
        loop {
            self.lifecycle.check()?;
            if self.ready.is_some() {
                return Ok(());
            }
            if self.opening.is_none() {
                let Some(recipe) = self.state.next_source_recipe()? else {
                    return self.state.finish_in(&mut self.ready);
                };
                self.expected = Some(recipe.identity.clone());
                if recipe.identity.execution_id != self.state.execution_id() {
                    return Err(failed(
                        "attempt initializer produced a source recipe for another execution",
                    ));
                }
                self.opening = Some(S::begin_open(recipe, &self.supervisor));
            }
            if self.outcome.is_none() {
                tokio::select! {
                    () = std::future::poll_fn(|cx|S::poll_open_in(self.opening.as_mut().unwrap(),cx,&mut self.outcome)) => {}
                    _ = self.lifecycle.cancellation.cancelled() => {
                        return Err(failed("query cancelled while opening an attempt split source"));
                    }
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(self.lifecycle.deadline)) => {
                        return Err(failed("query deadline elapsed while opening an attempt split source"));
                    }
                }
            }
            if S::opening_health(self.opening.as_ref().unwrap()).is_some() {
                return Err(failed("original source preparation CPU exit is unproven"));
            }
            // Keep the actual outcome installed through all fallible checks.
            self.lifecycle.check()?;
            let opened = match self.outcome.as_ref().unwrap() {
                Ok(Ok(opened)) => opened,
                Ok(Err(error)) => return Err(error.clone()),
                Err(error) => return Err(failed(error.to_string())),
            };
            let expected = self.expected.as_ref().unwrap();
            if opened.identity != *expected {
                return Err(failed(format!(
                    "attempt initializer received a source from another identity: expected={expected:?}, actual={:?}",
                    opened.identity
                )));
            }
            let Some(Ok(Ok(opened))) = self.outcome.take() else {
                unreachable!()
            };
            // Production acceptance is a pure transfer into the original
            // pre-reserved source Vec. It invokes no connector callback.
            self.state.accept_opened(opened.opened)?;
            self.opening = None;
            self.expected = None;
        }
    }

    /// Observe actual original worker joins and source close. A cleanup panic
    /// stays in its exact outcome and prevents a false successful convergence.
    async fn close(&mut self) -> Result<(), StatementBackendHealthFailure> {
        self.closing = true;
        // Close already accepted sources before waiting for a late connector.
        self.close_accepted().await?;
        if let Some(opening) = &mut self.opening
            && self.outcome.is_none()
        {
            std::future::poll_fn(|cx| {
                let polled = S::poll_open_in(opening, cx, &mut self.outcome);
                if let Some(health) = S::opening_health(opening) {
                    return std::task::Poll::Ready(Err(health));
                }
                polled.map(Ok)
            })
            .await?;
        }
        if let Some(Err(error)) = &self.outcome {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "attempt source-open worker failed before a proven source exit",
                error.health_cause(),
            ));
        }
        match self.outcome.take() {
            Some(Ok(Ok(opened))) => {
                // A rejected identity is never published, but still needs its
                // real source close under this same original owner.
                if let Err(error) = self.state.accept_opened(opened.opened) {
                    self.source_failure = Some(error);
                }
            }
            Some(Ok(Err(error))) => {
                self.source_failure = Some(error);
            }
            Some(Err(_)) => unreachable!("failed worker stays in its original outcome"),
            None => {}
        }
        self.opening = None;
        self.expected = None;
        self.close_accepted().await
    }

    async fn close_accepted(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if self.close_job.is_none() {
            self.state.close_in(&mut self.close_job);
        }
        if let Some(job) = &mut self.close_job {
            if self.close_outcome.is_none() {
                job.finish_in(&mut self.close_outcome).await;
            }
            check_source_close(job, self.close_outcome.as_ref().unwrap())?;
            self.close_job = None;
            self.close_outcome = None;
        }
        Ok(())
    }
}

pub(super) fn check_source_close(
    job: &ConnectorBlockingIoJob<()>,
    outcome: &Result<(), ConnectorBlockingIoError>,
) -> Result<(), StatementBackendHealthFailure> {
    if let Some(error) = job.source_close_failure() {
        // Primary typed error was installed in the original job before any
        // later source Drop/callback. A secondary JoinError stays in outcome.
        return Err(StatementBackendHealthFailure::actual_exit_unproven(
            "attempt source-close returned an original connector failure",
            error,
        ));
    }
    match outcome {
        Ok(()) => Ok(()),
        Err(error) => Err(StatementBackendHealthFailure::actual_exit_unproven(
            "attempt source-close worker failed before a proven exit",
            error.health_cause(),
        )),
    }
}

struct ProductionInitializationState {
    work_scope: WorkScope,
    result_window: ResultWindowAlias,
    execution_id: QueryExecutionId,
    artifacts: Option<PreparedDistributedQuery>,
    schedule: Option<ValidatedFragmentSchedule>,
    scan_keys: Vec<(FragmentId, i32)>,
    next_scan: usize,
    deferred_scopes: BTreeMap<ScanNodeKey, DeferredScopeBinding>,
    #[cfg(novarocks_dev_controls)]
    split_open: Option<(
        ScanNodeKey,
        Arc<crate::test_session::split_open::SplitOpenGrant>,
    )>,
    session: Option<novarocks_connector_api::connector::read_stack::ConnectorSession>,
    connector_context: ConnectorRequestContext,
    metadata_preparation:
        Option<Weak<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>>,
    cancellation: novarocks_workload_control::CancellationView,
    runtime: tokio::runtime::Handle,
    feedback: Arc<RuntimeFilterFeedbackState>,
    sources: OpenRoundSplitSources,
    initial_dynamic_filter_wait_cap: Duration,
    blocking_io: ConnectorBlockingIoSupervisor,
    credential_lease_source: RoundCredentialLeaseSource,
}

struct ProductionSourceRecipe {
    admission: ConnectorBlockingIoAdmission,
    source: RoundSplitSourceRecipe,
    deferred_scope: Option<DeferredScopeBinding>,
    #[cfg(novarocks_dev_controls)]
    split_open: Option<Arc<crate::test_session::split_open::SplitOpenGrant>>,
    session: novarocks_connector_api::connector::read_stack::ConnectorSession,
    connector_context: ConnectorRequestContext,
    metadata_preparation:
        Option<Weak<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>>,
    cancellation: novarocks_workload_control::CancellationView,
    runtime: tokio::runtime::Handle,
    blocking_io: ConnectorBlockingIoSupervisor,
}

#[derive(Debug, Default)]
struct SourcePreparationWake(futures::task::AtomicWaker);
impl crate::wake::StatusIntakeWake for SourcePreparationWake {
    fn wake(&self) {
        self.0.wake();
    }
}

/// The presence endpoint installed by the original scheduled Scope author.
/// Empty is legal only after every exact producer's clean, empty terminal report.
/// The implementation must register the original waker before reading its state.
pub(crate) trait AttemptScopePresence: Send + Sync {
    fn poll_presence(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ScopePresence, DistributedQueryError>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScopePresence {
    Present,
    Empty,
}

pub(crate) struct DeferredScopeBinding {
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    presence: Arc<dyn AttemptScopePresence>,
}

impl DeferredScopeBinding {
    pub(crate) fn new(
        execution: QueryExecutionId,
        scan: ScanNodeKey,
        presence: Arc<dyn AttemptScopePresence>,
    ) -> Self {
        Self {
            execution,
            scan,
            presence,
        }
    }
}

pub(crate) struct DeferredRoundSplitSource {
    binding: DeferredScopeBinding,
    present_authorized: bool,
    original: ProductionSourceOpening,
    outcome: Option<AttemptSourceOpenOutcome<OpenedRoundSplitSource>>,
}

pub(crate) enum DeferredSourceProgress {
    Opened(RoundSplitSource),
    Failed(DistributedQueryError),
    ExitUnproven(StatementBackendHealthFailure),
}

impl DeferredRoundSplitSource {
    pub(crate) fn scan(&self) -> ScanNodeKey {
        self.binding.scan
    }

    pub(crate) fn encoder(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorReadWireEncoder> {
        self.original
            .capabilities
            .as_ref()
            .expect("original access before Start")
            .encoder()
    }

    pub(crate) fn join_pin(
        &self,
    ) -> Option<crate::task_execution::blocking_io::ConnectorBlockingIoJoinPin> {
        self.original
            .responsibility
            .as_ref()
            .map(ConnectorBlockingIoResponsibility::join_pin)
    }

    pub(crate) fn has_begun_connector_open(&self) -> bool {
        self.original.open_started
    }

    #[cfg(test)]
    pub(crate) fn has_metadata_preparation(&self) -> bool {
        self.original.preparation.is_some()
    }

    fn poll_original_open(
        &mut self,
        cx: &mut std::task::Context<'_>,
        feedback: &Arc<RuntimeFilterFeedbackState>,
    ) -> std::task::Poll<DeferredSourceProgress> {
        use std::task::Poll;
        std::task::ready!(self.original.poll_in(cx, &mut self.outcome));
        if let Some(health) = self.original.raw_health.clone() {
            return Poll::Ready(DeferredSourceProgress::ExitUnproven(health));
        }
        let progress = match self
            .outcome
            .take()
            .expect("original completed open outcome")
        {
            Ok(Ok(opened)) => DeferredSourceProgress::Opened(
                opened.opened.into_round_source(Arc::clone(feedback)),
            ),
            Ok(Err(error)) => DeferredSourceProgress::Failed(error),
            Err(error) => DeferredSourceProgress::ExitUnproven(
                StatementBackendHealthFailure::actual_exit_unproven(
                    "deferred split source-open worker exit is unproven",
                    error.health_cause(),
                ),
            ),
        };
        Poll::Ready(progress)
    }

    /// Poll only the original gate. A pending scan retains its frozen access
    /// without occupying the one Connector opening lane.
    pub(crate) fn poll_gate(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ScopePresence, DistributedQueryError>> {
        use std::task::Poll;
        assert!(!self.present_authorized);
        self.check_original_control()?;
        match std::task::ready!(self.binding.presence.poll_presence(cx)) {
            Ok(ScopePresence::Present) => {
                self.present_authorized = true;
                Poll::Ready(Ok(ScopePresence::Present))
            }
            Ok(ScopePresence::Empty) => Poll::Ready(Ok(ScopePresence::Empty)),
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn check_original_control(&self) -> Result<(), DistributedQueryError> {
        self.original
            .recipe
            .as_ref()
            .expect("deferred split opening owns its original recipe")
            .recipe
            .connector_context
            .original_operation_control()
            .check_active()
            .map_err(failed_connector)
    }

    pub(crate) fn poll_live_open(
        &mut self,
        cx: &mut std::task::Context<'_>,
        feedback: &Arc<RuntimeFilterFeedbackState>,
    ) -> std::task::Poll<DeferredSourceProgress> {
        assert!(self.present_authorized);
        if !self.has_begun_connector_open()
            && let Err(error) = self.check_original_control()
        {
            return std::task::Poll::Ready(DeferredSourceProgress::Failed(error));
        }
        self.poll_original_open(cx, feedback)
    }

    /// The close caller tests has_begun_connector_open before entering this method.
    pub(crate) fn poll_started_close(
        &mut self,
        cx: &mut std::task::Context<'_>,
        feedback: &Arc<RuntimeFilterFeedbackState>,
    ) -> std::task::Poll<DeferredSourceProgress> {
        assert!(self.has_begun_connector_open());
        self.poll_original_open(cx, feedback)
    }
}

enum InitializedProductionSource {
    Opened(OpenedRoundSplitSource),
    Deferred(Box<DeferredRoundSplitSource>),
}

struct ProductionSourceOpening {
    recipe: Option<AttemptSourceRecipe<ProductionSourceRecipe>>,
    responsibility: Option<ConnectorBlockingIoResponsibility>,
    access_future:
        Option<novarocks_connector_api::connector::ConnectorReadAttemptCapabilitiesFuture>,
    access_result: Option<
        Result<
            novarocks_connector_api::connector::ConnectorReadAttemptCapabilities,
            ConnectorError,
        >,
    >,
    capabilities: Option<novarocks_connector_api::connector::ConnectorReadAttemptCapabilities>,
    preparation:
        Option<novarocks_connector_api::connector::read_stack::ConnectorReadSplitPreparation>,
    preparation_wake: Arc<SourcePreparationWake>,
    raw_health: Option<StatementBackendHealthFailure>,
    open_owner: Option<novarocks_connector_api::connector::ConnectorProcessLocalPayload>,
    open_future: Option<novarocks_connector_api::connector::read_stack::ConnectorSplitOpenFuture>,
    open_result: Option<
        Result<
            Box<dyn novarocks_connector_api::connector::read_stack::ConnectorSplitSource>,
            ConnectorError,
        >,
    >,
    poisoned: bool,
    open_started: bool,
    #[cfg(novarocks_dev_controls)]
    split_open: Option<futures::future::BoxFuture<'static, Result<(), ConnectorError>>>,
}
fn poll_original_preparation<T>(
    future: &mut Option<futures::future::BoxFuture<'static, T>>,
    destination: &mut Option<T>,
    poisoned: &mut bool,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<()> {
    use std::task::Poll;
    if destination.is_some() {
        return Poll::Ready(());
    }
    assert!(
        !*poisoned,
        "an unwound original Connector future is never repolled"
    );
    struct Polling<'a> {
        poisoned: &'a mut bool,
        done: bool,
    }
    impl Drop for Polling<'_> {
        fn drop(&mut self) {
            if !self.done {
                *self.poisoned = true;
            }
        }
    }
    let mut mark = Polling {
        poisoned,
        done: false,
    };
    match future
        .as_mut()
        .expect("same original Connector preparation F")
        .as_mut()
        .poll(cx)
    {
        Poll::Pending => {
            mark.done = true;
            Poll::Pending
        }
        Poll::Ready(result) => {
            *destination = Some(result);
            // Original raw result/error is stable BEFORE foreign Future Drop.
            drop(future.take());
            mark.done = true;
            Poll::Ready(())
        }
    }
}
impl ProductionSourceOpening {
    fn poll_select_metadata_preparation(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        use std::task::Poll;
        if self.preparation.is_some() {
            return Poll::Ready(Ok(()));
        }
        let recipe = &self
            .recipe
            .as_ref()
            .expect("same original source recipe")
            .recipe;
        if !recipe.source.requires_metadata_split_preparation() {
            return Poll::Ready(Ok(()));
        }
        let original = recipe.metadata_preparation.as_ref().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "prepared source has no original metadata preparation source",
            )
        })?;
        let io = original.upgrade().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "original metadata source exited before split preparation",
            )
        })?;
        let admission_error = |error| {
            // Keep the original Work fact and cause; this carrier does not
            // reclassify a resource/control refusal as a Connector decision.
            ConnectorError::from_domain(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                error,
            )
        };
        let (capacity, original) =
            std::task::ready!(io.poll_split_preparation_scope(&recipe.connector_context, cx))
                .map_err(|error| {
                    ConnectorError::from_domain(
                        novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                        error,
                    )
                })?;
        let cpu = recipe
            .blocking_io
            .connector_creator_cpu()
            .map_err(admission_error)?;
        let cpu = cpu
            .planning_metadata_cpu_port(
                capacity.scope(),
                capacity.try_window_alias().map_err(admission_error)?,
                recipe.source.planning_pin(),
                novarocks_query::cancellation::QueryCancellationView::governed(
                    recipe.cancellation.clone(),
                    None,
                ),
                recipe.runtime.clone(),
                self.preparation_wake.clone(),
            )
            .map_err(admission_error)?;
        self.preparation = Some(
            novarocks_connector_api::connector::read_stack::ConnectorReadSplitPreparation::new(
                cpu, original,
            ),
        );
        Poll::Ready(Ok(()))
    }

    fn poll_metadata_closed(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        use std::task::Poll;
        if self.raw_health.is_some() {
            return Poll::Ready(());
        }
        let Some(preparation) = &self.preparation else {
            return Poll::Ready(());
        };
        self.poisoned = true;
        let closed = preparation.cpu().poll_closed(cx);
        let observed = match closed {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(()),
            Poll::Ready(Err(error)) => {
                let cause = preparation
                    .cpu()
                    .local_failure()
                    .unwrap_or_else(|| Arc::new(error));
                self.raw_health = Some(StatementBackendHealthFailure::actual_exit_unproven(
                    "original split preparation CPU exit is unproven",
                    cause,
                ));
                Poll::Ready(())
            }
        };
        self.poisoned = false;
        observed
    }

    fn admit(&mut self) -> Result<(), DistributedQueryError> {
        if self.responsibility.is_none() {
            self.responsibility = Some(
                self.recipe
                    .as_mut()
                    .unwrap()
                    .recipe
                    .admission
                    .take()
                    .map_err(|error| failed(error.to_string()))?,
            );
        }
        Ok(())
    }

    fn poll_access(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        use std::task::Poll;
        if self.capabilities.is_some() {
            return Poll::Ready(Ok(()));
        }
        if self.access_future.is_none() && self.access_result.is_none() {
            let recipe = &self.recipe.as_ref().unwrap().recipe;
            self.poisoned = true;
            let access = recipe.source.begin_access(&recipe.connector_context);
            self.poisoned = false;
            match access {
                Ok(future) => self.access_future = Some(future),
                Err(error) => self.access_result = Some(Err(error)),
            }
        }
        std::task::ready!(poll_original_preparation(
            &mut self.access_future,
            &mut self.access_result,
            &mut self.poisoned,
            cx,
        ));
        self.capabilities = Some(self.access_result.take().unwrap()?);
        Poll::Ready(Ok(()))
    }

    fn poll_in(
        &mut self,
        cx: &mut std::task::Context<'_>,
        outcome: &mut Option<AttemptSourceOpenOutcome<OpenedRoundSplitSource>>,
    ) -> std::task::Poll<()> {
        use std::task::Poll;
        if outcome.is_some() || self.raw_health.is_some() {
            return Poll::Ready(());
        }
        assert!(
            !self.poisoned,
            "poisoned original source opening retains its actual state"
        );
        self.preparation_wake.0.register(cx.waker());
        if let Err(error) = self.admit() {
            *outcome = Some(Ok(Err(error)));
            return Poll::Ready(());
        }
        if self.open_result.is_none()
            && let Err(error) = std::task::ready!(self.poll_select_metadata_preparation(cx))
        {
            self.open_result = Some(Err(error));
        }
        if self.open_result.is_none()
            && let Err(error) = std::task::ready!(self.poll_access(cx))
        {
            self.open_result = Some(Err(error));
        }
        #[cfg(novarocks_dev_controls)]
        if self.open_result.is_none()
            && let Some(barrier) = &mut self.split_open
        {
            let result = std::task::ready!(barrier.as_mut().poll(cx));
            self.split_open = None;
            if let Err(error) = result {
                self.open_result = Some(Err(error));
            }
        }
        if self.open_future.is_none() && self.open_result.is_none() {
            let recipe = &self.recipe.as_ref().unwrap().recipe;
            self.poisoned = true;
            self.open_started = true;
            let future = recipe.source.begin_split_open(
                &recipe.session,
                self.capabilities.as_ref().unwrap(),
                self.preparation.clone(),
                &mut self.open_owner,
            );
            self.open_future = Some(future);
            self.poisoned = false;
        }
        if self.open_result.is_none() {
            std::task::ready!(poll_original_preparation(
                &mut self.open_future,
                &mut self.open_result,
                &mut self.poisoned,
                cx,
            ));
        }
        // Raw business result is stable before F Drop; its original Connector
        // body and packet remain installed through actual worker/forwarder exit.
        std::task::ready!(self.poll_metadata_closed(cx));
        if self.raw_health.is_some() {
            return Poll::Ready(());
        }
        let raw = match self.open_result.take().unwrap() {
            Ok(raw) => raw,
            Err(error) => {
                let node = self.recipe.as_ref().unwrap().recipe.source.plan_node_id();
                let error = error.map_message(|message| {
                    format!("connector scan node_id={node} cannot open its split source: {message}")
                });
                *outcome = Some(Ok(Err(failed_connector(error))));
                return Poll::Ready(());
            }
        };
        let AttemptSourceRecipe { identity, recipe } = self.recipe.take().unwrap();
        let opened = recipe.source.finish_open(
            raw,
            self.capabilities.take().unwrap(),
            self.responsibility.take().unwrap(),
        );
        *outcome = Some(Ok(Ok(OpenedAttemptSource { identity, opened })));
        Poll::Ready(())
    }
}

impl SerialAttemptInitialization for ProductionInitializationState {
    type Ready = AttemptReady;
    type Recipe = ProductionSourceRecipe;
    type Opened = InitializedProductionSource;
    type Opening = Option<ProductionSourceOpening>;

    fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    fn next_source_recipe(
        &mut self,
    ) -> Result<Option<AttemptSourceRecipe<Self::Recipe>>, DistributedQueryError> {
        if self.session.is_none() {
            self.session = Some(
                crate::query_execution::compiler::connector_session(&self.connector_context)
                    .map_err(failed)?,
            );
        }
        let Some(&(fragment_id, plan_node_id)) = self.scan_keys.get(self.next_scan) else {
            return Ok(None);
        };
        let source = RoundSplitSourceRecipe::from_artifacts(
            self.artifacts.as_ref().unwrap(),
            fragment_id,
            plan_node_id,
        )
        .map_err(failed)?;
        let identity = AttemptSourceIdentity {
            execution_id: self.execution_id,
            fragment_id: source.fragment_id(),
            plan_node_id: source.plan_node_id(),
            generation: source.generation().clone(),
        };
        Ok(Some(AttemptSourceRecipe {
            identity,
            recipe: ProductionSourceRecipe {
                admission: ConnectorBlockingIoResponsibility::request(
                    &self.work_scope,
                    &self.result_window,
                )
                .map_err(|error| failed(error.to_string()))?,
                source,
                deferred_scope: self
                    .deferred_scopes
                    .remove(&ScanNodeKey::new(fragment_id, plan_node_id)),
                #[cfg(novarocks_dev_controls)]
                split_open: self
                    .split_open
                    .take_if(|(scan, _)| *scan == ScanNodeKey::new(fragment_id, plan_node_id))
                    .map(|(_, grant)| grant),
                session: self.session.as_ref().unwrap().clone(),
                // Every source belongs to this same admitted attempt. Preserve
                // its request scope so connector-private capability caches can
                // coalesce repeated frozen-table access without crossing an
                // attempt boundary.
                connector_context: self.connector_context.clone(),
                metadata_preparation: self.metadata_preparation.clone(),
                cancellation: self.cancellation.clone(),
                runtime: self.runtime.clone(),
                blocking_io: self.blocking_io.clone(),
            },
        }))
    }

    fn begin_open(
        recipe: AttemptSourceRecipe<Self::Recipe>,
        _: &ConnectorBlockingIoSupervisor,
    ) -> Self::Opening {
        #[cfg(novarocks_dev_controls)]
        let split_open = recipe.recipe.split_open.as_ref().map(|grant| {
            Box::pin(Arc::clone(grant).before_open(
                recipe.recipe.connector_context.clone(),
                recipe.identity.execution_id,
                recipe.identity.fragment_id,
                recipe.identity.plan_node_id,
            )) as futures::future::BoxFuture<'static, _>
        });
        Some(ProductionSourceOpening {
            recipe: Some(recipe),
            responsibility: None,
            access_future: None,
            access_result: None,
            capabilities: None,
            preparation: None,
            preparation_wake: Arc::new(SourcePreparationWake::default()),
            raw_health: None,
            open_owner: None,
            open_future: None,
            open_result: None,
            poisoned: false,
            open_started: false,
            #[cfg(novarocks_dev_controls)]
            split_open,
        })
    }
    fn poll_open_in(
        opening: &mut Self::Opening,
        cx: &mut std::task::Context<'_>,
        outcome: &mut Option<
            Result<
                Result<OpenedAttemptSource<Self::Opened>, DistributedQueryError>,
                ConnectorBlockingIoError,
            >,
        >,
    ) -> std::task::Poll<()> {
        use std::task::Poll;
        let original = opening.as_mut().expect("source opening before its handoff");
        if original
            .recipe
            .as_ref()
            .unwrap()
            .recipe
            .deferred_scope
            .is_some()
        {
            if let Err(error) = original.admit() {
                *outcome = Some(Ok(Err(error)));
                return Poll::Ready(());
            }
            if let Err(error) = std::task::ready!(original.poll_access(cx)) {
                *outcome = Some(Ok(Err(failed_connector(error))));
                return Poll::Ready(());
            }
            let recipe = original.recipe.as_mut().unwrap();
            let identity = recipe.identity.clone();
            let binding = recipe.recipe.deferred_scope.take().unwrap();
            *outcome = Some(Ok(Ok(OpenedAttemptSource {
                identity,
                opened: InitializedProductionSource::Deferred(Box::new(DeferredRoundSplitSource {
                    binding,
                    present_authorized: false,
                    original: opening.take().unwrap(),
                    outcome: None,
                })),
            })));
            return Poll::Ready(());
        }
        let mut ready = None;
        std::task::ready!(original.poll_in(cx, &mut ready));
        *outcome = ready.map(|result| {
            result.map(|result| {
                result.map(|opened| OpenedAttemptSource {
                    identity: opened.identity,
                    opened: InitializedProductionSource::Opened(opened.opened),
                })
            })
        });
        Poll::Ready(())
    }

    fn opening_health(opening: &Self::Opening) -> Option<StatementBackendHealthFailure> {
        opening
            .as_ref()
            .and_then(|opening| opening.raw_health.clone())
    }

    fn accept_opened(&mut self, opened: Self::Opened) -> Result<(), DistributedQueryError> {
        match opened {
            InitializedProductionSource::Opened(opened) => {
                self.sources
                    .push(opened.into_round_source(Arc::clone(&self.feedback)));
            }
            InitializedProductionSource::Deferred(deferred) => self.sources.push_deferred(deferred),
        }
        self.next_scan += 1;
        Ok(())
    }

    fn finish_in(&mut self, ready: &mut Option<Self::Ready>) -> Result<(), DistributedQueryError> {
        if self.next_scan != self.scan_keys.len() || !self.deferred_scopes.is_empty() {
            return Err(failed(
                "attempt initializer cannot become ready with unopened split sources",
            ));
        }
        let targets = assignment_targets(self.schedule.as_ref().unwrap(), &self.scan_keys);
        for scan in self.sources.scans() {
            if targets.get(&scan).is_none_or(|targets| targets.is_empty()) {
                return Err(failed(format!(
                    "connector scan at {scan} has no admitted task in this schedule"
                )));
            }
        }
        // No transport gate here any more. It refused to send material over a
        // readable transport; nothing sends material at all now, and what this
        // announces is a scope and an acquisition path (CAD-1 D1, C07b).
        let credential_leases = self.credential_lease_source.drain_credential_leases()?;
        // Keep the sources under their RAII owner through every fallible
        // readiness check. Once moved into the round plan, normal round
        // teardown becomes their sole close owner.
        let (sources, deferred) = self.sources.take_sources();
        let split_assignment_plan = (!self.scan_keys.is_empty()).then(|| {
            RoundSplitAssignmentPlan::new(
                targets,
                sources,
                self.initial_dynamic_filter_wait_cap,
                self.blocking_io.clone(),
            )
            .with_deferred_sources(deferred, Arc::clone(&self.feedback))
        });
        *ready = Some(AttemptReady {
            execution_id: self.execution_id,
            artifacts: Some(self.artifacts.take().unwrap()),
            schedule: Some(self.schedule.take().unwrap()),
            feedback: Arc::clone(&self.feedback),
            split_assignment_plan,
            credential_leases: Some(credential_leases),
            closed_split_remainder: None,
            close_job: None,
            close_outcome: None,
        });
        Ok(())
    }

    fn close_in(&mut self, job: &mut Option<ConnectorBlockingIoJob<()>>) {
        self.sources.close_in(job);
    }
}

/// The only pre-round state. Every scan holds its exact attempt access before
/// Ready. A covered scan transfers its original unopened split owner to the round.
pub(crate) struct AttemptInitializing {
    progress: InitializationProgress<ProductionInitializationState>,
}

impl AttemptInitializing {
    pub(crate) fn bind_deferred_scope(
        &mut self,
        binding: DeferredScopeBinding,
    ) -> Result<(), DistributedQueryError> {
        let state = &mut self.progress.state;
        let scan = binding.scan;
        if state.next_scan != 0
            || self.progress.expected.is_some()
            || state.deferred_scopes.contains_key(&scan)
            || state.execution_id != binding.execution
        {
            return Err(failed("invalid deferred recomputation scope binding"));
        }
        let artifacts = state.artifacts.as_ref().unwrap();
        if !state.scan_keys.iter().any(|&(fragment, node)| {
            ScanNodeKey::new(fragment, node) == scan
                && artifacts
                    .share_connector_attempt_access(fragment, node)
                    .is_some_and(|entry| {
                        !entry.content_target
                            && entry.access().requires_metadata_split_preparation()
                    })
        }) {
            return Err(failed(
                "deferred recomputation scope requires an exact prepared source scan",
            ));
        }
        state.deferred_scopes.insert(scan, binding);
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn bind_split_open_control(
        &mut self,
        grant: Arc<crate::test_session::split_open::SplitOpenGrant>,
    ) -> Result<(), &'static str> {
        let state = &mut self.progress.state;
        let artifacts = state.artifacts.as_ref().expect("original frozen scan plan");
        let mut scans = artifacts.connector_scans().filter(|&(fragment, node)| {
            artifacts
                .share_connector_attempt_access(fragment, node)
                .is_some_and(|entry| {
                    entry.scan_table.as_ref().is_some_and(|table| {
                        grant.targets(
                            entry.catalog_properties().handle().catalog_name().as_str(),
                            table,
                        )
                    })
                })
        });
        let (fragment, node) = scans
            .next()
            .ok_or("Iceberg split-open grant has no exact scan")?;
        if scans.next().is_some() {
            return Err("Iceberg split-open grant matches more than one scan");
        }
        state.split_open = Some((ScanNodeKey::new(fragment, node), grant));
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Each input is an independently frozen fact needed before an attempt may become ready."
    )]
    fn from_lifecycle(
        execution_id: QueryExecutionId,
        work_scope: WorkScope,
        result_window: ResultWindowAlias,
        artifacts: PreparedDistributedQuery,
        schedule: ValidatedFragmentSchedule,
        feedback: Arc<RuntimeFilterFeedbackState>,
        initial_dynamic_filter_wait_cap: Duration,
        connector_context: ConnectorRequestContext,
        runtime: CoordinatorDataRuntime,
        metadata_preparation: Option<
            Weak<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>,
        >,
        credential_lease_source: &mut Option<RoundCredentialLeaseSource>,
        lifecycle: AttemptInitializationLifecycle,
    ) -> Result<Self, DistributedQueryError> {
        if schedule.execution_id() != execution_id {
            return Err(DistributedQueryError::new(
                DistributedQueryErrorKind::ContractViolation,
                "attempt initializer received a schedule for another execution",
            ));
        }
        let scan_keys = artifacts.connector_scans().collect::<Vec<_>>();
        let blocking_io = runtime.connector_blocking_io().clone();
        let cancellation = lifecycle.cancellation.clone();
        Ok(Self {
            progress: InitializationProgress::new(
                blocking_io.clone(),
                lifecycle,
                ProductionInitializationState {
                    work_scope,
                    result_window,
                    execution_id,
                    artifacts: Some(artifacts),
                    schedule: Some(schedule),
                    sources: OpenRoundSplitSources::with_capacity(
                        scan_keys.len(),
                        blocking_io.clone(),
                    ),
                    scan_keys,
                    next_scan: 0,
                    deferred_scopes: BTreeMap::new(),
                    #[cfg(novarocks_dev_controls)]
                    split_open: None,
                    session: None,
                    connector_context,
                    metadata_preparation,
                    cancellation,
                    runtime: runtime.handle().clone(),
                    feedback,
                    initial_dynamic_filter_wait_cap,
                    blocking_io,
                    credential_lease_source: credential_lease_source
                        .take()
                        .expect("original credential source stays installed until pure capture"),
                },
            ),
        })
    }

    /// Build the same attempt-local source owner for the query application's
    /// governed cancellation lifetime. The schedule supplied here is already
    /// a one-way projection of the exact Task manifest; this constructor does
    /// not read topology or invoke placement policy.
    #[expect(
        clippy::too_many_arguments,
        reason = "Each input is an independently frozen fact needed before an attempt may become ready."
    )]
    pub(crate) fn new_governed_in(
        execution_id: QueryExecutionId,
        work_scope: WorkScope,
        result_window: ResultWindowAlias,
        artifacts: PreparedDistributedQuery,
        schedule: ValidatedFragmentSchedule,
        feedback: Arc<RuntimeFilterFeedbackState>,
        initial_dynamic_filter_wait_cap: Duration,
        connector_context: ConnectorRequestContext,
        cancellation: novarocks_workload_control::CancellationView,
        runtime: CoordinatorDataRuntime,
        metadata_preparation: Option<
            Weak<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>,
        >,
        credential_lease_source: &mut Option<RoundCredentialLeaseSource>,
        destination: &mut Option<Self>,
    ) -> Result<(), DistributedQueryError> {
        assert!(
            destination.is_none(),
            "initializer has one stable destination"
        );
        let lifecycle =
            AttemptInitializationLifecycle::governed(connector_context.deadline(), cancellation);
        *destination = Some(Self::from_lifecycle(
            execution_id,
            work_scope,
            result_window,
            artifacts,
            schedule,
            feedback,
            initial_dynamic_filter_wait_cap,
            connector_context,
            runtime,
            metadata_preparation,
            credential_lease_source,
            lifecycle,
        )?);
        Ok(())
    }

    pub(crate) async fn initialize(&mut self) -> Result<(), DistributedQueryError> {
        self.progress.initialize().await
    }

    /// Pure final transfer after the borrowed initializer has installed Ready.
    pub(crate) fn take_ready_in(&mut self, ready: &mut Option<AttemptReady>) {
        assert!(ready.is_none(), "Ready has one original destination");
        *ready = self.progress.ready.take();
        assert!(
            ready.is_some(),
            "initialization installed Ready before transfer"
        );
    }

    pub(crate) async fn close(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if let Some(ready) = self.progress.ready.as_mut() {
            ready.close().await?;
        }
        self.progress.close().await
    }
}

/// Move-only proof that source-open, exact generation checks, and credential
/// sealing all completed before task-round construction.
pub(crate) struct AttemptReady {
    execution_id: QueryExecutionId,
    artifacts: Option<PreparedDistributedQuery>,
    schedule: Option<ValidatedFragmentSchedule>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    split_assignment_plan: Option<RoundSplitAssignmentPlan>,
    // Closed empty plan metadata stays with the same original until its
    // controlled final destruction; closing it never drops it on a poller.
    closed_split_remainder: Option<RoundSplitAssignmentPlan>,
    credential_leases: Option<QueryCredentialLeases>,
    close_job: Option<ConnectorBlockingIoJob<()>>,
    close_outcome: Option<Result<(), ConnectorBlockingIoError>>,
}

impl AttemptReady {
    #[cfg(test)]
    pub(crate) fn with_open_sources(
        execution_id: QueryExecutionId,
        plan: RoundSplitAssignmentPlan,
    ) -> Self {
        Self {
            execution_id,
            artifacts: None,
            schedule: None,
            feedback: Arc::new(
                RuntimeFilterFeedbackState::new(execution_id, Default::default()).unwrap(),
            ),
            split_assignment_plan: Some(plan),
            closed_split_remainder: None,
            credential_leases: None,
            close_job: None,
            close_outcome: None,
        }
    }

    pub(crate) fn take_preparation_parts(
        &mut self,
    ) -> (
        QueryExecutionId,
        PreparedDistributedQuery,
        ValidatedFragmentSchedule,
        Arc<RuntimeFilterFeedbackState>,
        QueryCredentialLeases,
    ) {
        (
            self.execution_id,
            self.artifacts.take().unwrap(),
            self.schedule.take().unwrap(),
            Arc::clone(&self.feedback),
            self.credential_leases.take().unwrap(),
        )
    }

    pub(crate) fn split_plan_mut(&mut self) -> &mut Option<RoundSplitAssignmentPlan> {
        &mut self.split_assignment_plan
    }

    /// The original nonempty plan must already belong to the split Source;
    /// an empty plan must have finished its original close job. This only
    /// checks ownership geometry and never certifies actual Source exit.
    pub(crate) fn can_transfer_remainder(&self) -> bool {
        self.artifacts.is_none()
            && self.schedule.is_none()
            && self.credential_leases.is_none()
            && self.split_assignment_plan.is_none()
            && self.close_job.is_none()
            && self.close_outcome.is_none()
    }

    /// Close the SAME empty/no-source plan while this object still lives in
    /// the original pending projection. A pending or failed job remains here.
    /// Successful close moves only its closed metadata to the original final
    /// capture; no replacement plan or Source close service is constructed.
    pub(crate) async fn close_empty_split_remainder(
        &mut self,
    ) -> Result<(), StatementBackendHealthFailure> {
        if self.close_job.is_some()
            || self
                .split_assignment_plan
                .as_ref()
                .is_some_and(|original| !original.has_sources())
        {
            self.close().await?;
            if let Some(original) = self.split_assignment_plan.take() {
                assert!(
                    self.closed_split_remainder.is_none(),
                    "one original closed split remainder"
                );
                self.closed_split_remainder = Some(original);
            }
        }
        Ok(())
    }

    pub(crate) async fn close(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if self.close_job.is_none()
            && let Some(plan) = self.split_assignment_plan.as_mut()
        {
            plan.close_in(&mut self.close_job);
        }
        if let Some(job) = &mut self.close_job {
            if self.close_outcome.is_none() {
                job.finish_in(&mut self.close_outcome).await;
            }
            check_source_close(job, self.close_outcome.as_ref().unwrap())?;
            self.close_job = None;
            self.close_outcome = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
