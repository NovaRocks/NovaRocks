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

//! Statement metadata preparation in the original InternalResultCpu factory.
use super::*;

/// A single metadata phase. The original packet keeps custody through actual exit.
pub trait MetadataTurn: std::any::Any + Send {
    fn run_once(&mut self);
}

/// A plan also returns its unused capabilities to the original statement.
pub trait PlanInput: MetadataTurn {
    type Outcome;
    type Custody;
    fn cpu_failure(error: ExecutionFailureInput) -> Self::Outcome;
    fn take_result_in(
        &mut self,
        destination: &mut Option<Self::Outcome>,
    ) -> Result<(), &'static str>;
    fn return_access_in(&mut self, custody: &mut Self::Custody);
}

impl InternalResultCpu {
    pub fn submit_metadata_turn(
        &self,
        original: impl MetadataTurn,
        window: ResultWindowAlias,
        source: StatementContext,
        cancellation: QueryCancellationView,
        runtime: &tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> CreatorCpuJob {
        CreatorCpuJob::from_original(self.submit_creator_input(
            ClosedCreatorInput::MetadataTurn(Box::new(original)),
            window,
            None,
            Some(source),
            cancellation,
            runtime,
            wake,
        ))
    }
}
// One actual Box pointee in the original retirement packet. No open closure,
// Any input or caller-selected factory enters the finite worker.
#[expect(
    clippy::large_enum_variant,
    reason = "The retirement packet already boxes this input once for every operation."
)]
pub(super) enum ClosedCreatorInput {
    Read(super::super::connector_read_facts::ConnectorReadCreatorInput),
    MetadataTurn(Box<dyn MetadataTurn>),
    StatisticsProvider(novarocks_connector_api::connector::StatisticsCpuInput),
    ConnectorMetadata(novarocks_connector_api::connector::ConnectorMetadataCpuInput),
    RewriteConnector(novarocks_connector_api::connector::RewriteCpuInput),
}
impl ClosedCreatorInput {
    pub(super) fn run_once(&mut self) {
        match self {
            Self::Read(input) => input.run_once(),
            Self::MetadataTurn(input) => input.run_once(),
            Self::StatisticsProvider(input) => input.run_original_phase(),
            Self::ConnectorMetadata(input) => input.run_original_phase(),
            Self::RewriteConnector(input) => input.run_original_phase(),
        }
    }
    pub(super) fn take_read_result_in(
        &mut self,
        target: &mut Option<
            Result<
                novarocks_sql::compiler::ConnectorReadFact,
                super::super::connector_read_facts::ConnectorReadError,
            >,
        >,
    ) -> Result<(), &'static str> {
        match self {
            Self::Read(input) => input.take_result_in(target),
            _ => Err("closed creator input is not a read creator"),
        }
    }
}

type StatisticsReadCpuPorts = (
    Arc<dyn StatisticsCpuPort>,
    Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
);

impl InternalResultCpu {
    /// Reuse the existing unqualified creator fixture only for linear custody
    /// and actual-exit tests; production always requires its bound source.
    #[cfg(any(test, feature = "test-support"))]
    pub fn submit_plan_fixture<I: PlanInput>(
        &self,
        input: I,
        window: ResultWindowAlias,
        cancellation: QueryCancellationView,
        runtime: &tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> PlanCpuJob<I> {
        PlanCpuJob {
            input: std::marker::PhantomData,
            original: self.submit_creator_input(
                ClosedCreatorInput::MetadataTurn(Box::new(input)),
                window,
                None,
                None,
                cancellation,
                runtime,
                wake,
            ),
        }
    }
    pub fn submit_plan<I: PlanInput>(
        &self,
        input: I,
        window: ResultWindowAlias,
        source: StatementContext,
        cancellation: QueryCancellationView,
        runtime: &tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> PlanCpuJob<I> {
        PlanCpuJob {
            input: std::marker::PhantomData,
            original: self.submit_creator_input(
                ClosedCreatorInput::MetadataTurn(Box::new(input)),
                window,
                None,
                Some(source),
                cancellation,
                runtime,
                wake,
            ),
        }
    }
}

/// Only a typed receiving facade; the same original job owns all receipts,
/// forwarder, physical claim and cause. A cancelled waiter drops only a borrow.
pub struct PlanCpuJob<I> {
    input: std::marker::PhantomData<fn() -> I>,
    original: ConnectorReadCpuJob,
}
impl<I: PlanInput> PlanCpuJob<I> {
    // Only submit_plan constructs this pair. Never accept a caller-supplied
    // type tag, an untyped input, or a replacement packet on return.
    fn original_input(input: &mut dyn MetadataTurn) -> &mut I {
        (input as &mut dyn std::any::Any)
            .downcast_mut::<I>()
            .expect("same plan input")
    }
    pub fn poll_finish_in(
        &mut self,
        cx: &mut std::task::Context<'_>,
        destination: &mut Option<I::Outcome>,
        custody: &mut I::Custody,
    ) -> std::task::Poll<Result<(), Arc<dyn std::error::Error + Send + Sync>>> {
        use std::task::Poll;
        let original = &mut self.original;
        let job = original.job.as_mut().expect("same original plan CPU job");
        if original.marker.is_none() {
            original.marker = Some(std::task::ready!(job.poll_take(cx)));
        }
        // Neither the result marker nor a published outcome is actual exit.
        std::task::ready!(job.poll_forwarder_closed(cx))?;
        if destination.is_none() {
            match original.marker.as_ref() {
                Some(Ok(value))
                    if matches!(
                        value.value(),
                        Ok(InternalDomainSlot::ConnectorCreatorFinished)
                    ) =>
                {
                    let mut loan = ConnectorCreatorInputLoan::take(&job.retirement);
                    let Some(ClosedCreatorInput::MetadataTurn(input)) = loan.input.as_deref_mut()
                    else {
                        panic!("same plan input");
                    };
                    Self::original_input(input.as_mut())
                        .take_result_in(destination)
                        .expect("one plan result receiver");
                    drop(loan);
                }
                Some(Err(_)) => {
                    let Some(Err(error)) = original.marker.take() else {
                        unreachable!()
                    };
                    *destination = Some(I::cpu_failure(error));
                }
                _ => panic!("plan creator returned a foreign marker"),
            }
        }
        Self::return_access(original, custody);
        original.retire_sources()?;
        Poll::Ready(Ok(()))
    }
    fn return_access(original: &mut ConnectorReadCpuJob, custody: &mut I::Custody) {
        let job = original.job.as_mut().expect("same original plan CPU job");
        let mut loan = ConnectorCreatorInputLoan::take(&job.retirement);
        // A completed successful poll may already have retired its input.
        if let Some(ClosedCreatorInput::MetadataTurn(input)) = loan.input.as_deref_mut() {
            Self::original_input(input.as_mut()).return_access_in(custody);
        }
    }
    pub async fn close(
        &mut self,
        custody: &mut I::Custody,
    ) -> Result<(), Arc<dyn std::error::Error + Send + Sync>> {
        let original = &mut self.original;
        let job = original.job.as_mut().expect("same original plan CPU job");
        if !job.closing {
            job.closing = true;
            if let Err(cause) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job.completion.close()))
            {
                job.retirement
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .connector_close_failure = Some(ExecutorJobFailure::panicked(cause));
            }
        }
        std::future::poll_fn(|cx| job.poll_forwarder_closed(cx)).await?;
        // The same receiving slot survives borrowed cancellation and retains
        // every unused access until the real Connector has closed.
        Self::return_access(original, custody);
        original.retire_sources()
    }
}

use novarocks_connector_api::connector::{
    ConnectorStatisticsSession, StatisticsCpuInput, StatisticsCpuPort,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::{
    num::NonZeroU64,
    task::{Context, Poll},
};

struct CreatorPortState {
    job: Option<ConnectorReadCpuJob>,
    busy: bool,
}
#[derive(Clone)]
pub(super) enum CreatorCpuMode {
    InternalConnector,
    ForegroundRead,
    ConnectorMetadata,
    RewriteBound {
        cohort: std::any::TypeId,
        connector: std::any::TypeId,
        write_begin: std::any::TypeId,
    },
}
pub(super) struct ScopedConnectorCreatorCpu {
    cpu: InternalResultCpu,
    scope: StatementContext,
    window: ResultWindowAlias,
    descriptor: novarocks_connector_types::CatalogConnectorBinding,
    incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
    source_type: std::any::TypeId,
    mode: CreatorCpuMode,
    control: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    wake: Arc<dyn StatusIntakeWake>,
    state: std::sync::Mutex<CreatorPortState>,
}
struct CreatorPortLoan<'a> {
    source: &'a ScopedConnectorCreatorCpu,
    job: Option<ConnectorReadCpuJob>,
}
impl<'a> CreatorPortLoan<'a> {
    fn take(source: &'a ScopedConnectorCreatorCpu) -> Result<Self, ConnectorError> {
        let mut state = source.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.busy {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics CPU source already has its borrowed observer",
            ));
        }
        state.busy = true;
        Ok(Self {
            source,
            job: state.job.take(),
        })
    }
}
impl Drop for CreatorPortLoan<'_> {
    fn drop(&mut self) {
        let mut state = self.source.state.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            state.job.is_none() && state.busy,
            "same connector creator CPU slot"
        );
        state.job = self.job.take();
        state.busy = false;
    }
}
const CPU_REFUSAL_DETAIL: &str = "Statistics CPU original action refused";
#[derive(Debug)]
struct StatisticsCpuRefusal(novarocks_failure_types::FailureFact);
impl std::fmt::Display for StatisticsCpuRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(CPU_REFUSAL_DETAIL)
    }
}
impl std::error::Error for StatisticsCpuRefusal {}
impl novarocks_failure_types::FailureProjection for StatisticsCpuRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        self.0
    }
}
fn original_cpu_refusal(error: &ExecutionFailureInput) -> ConnectorError {
    ConnectorError::from_domain_static(
        statistics_failure_kind(error.fact()),
        StatisticsCpuRefusal(error.fact()),
        CPU_REFUSAL_DETAIL,
    )
    .map_message(|_| error.detail().as_str().to_owned())
}

fn statistics_failure_kind(fact: novarocks_failure_types::FailureFact) -> ConnectorErrorKind {
    use novarocks_failure_types::FailureClass;
    match fact.class() {
        FailureClass::Resource => ConnectorErrorKind::ResourceExhausted,
        FailureClass::Control => ConnectorErrorKind::Interrupted,
        FailureClass::Data | FailureClass::Representation => ConnectorErrorKind::CorruptData,
        FailureClass::Dependency => ConnectorErrorKind::Unavailable,
        FailureClass::Unsupported => ConnectorErrorKind::Unsupported,
        FailureClass::Invariant | FailureClass::Unexpected => ConnectorErrorKind::Internal,
    }
}
fn port_unproven() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Internal,
        "original Connector creator CPU cause remains in its source",
    )
}
impl InternalResultCpu {
    /// Original private Source constructor. The connector input cannot mint
    /// this capability: the same bound factory and current full-D node must
    /// authenticate before any input is accepted or worker call published.
    pub fn statistics_cpu_port(
        &self,
        scope: &StatementContext,
        window: ResultWindowAlias,
        lease: &ConnectorStatisticsSession,
        cancellation: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Result<Arc<dyn StatisticsCpuPort>, StatementError> {
        if !window.belongs_to(scope.results()) || window.class() != ResultWindowClass::Internal {
            return Err(StatementError::Conflict);
        }
        scope.check()?;
        self.make_statistics_cpu_port(
            scope,
            window,
            lease,
            cancellation,
            runtime,
            wake,
            CreatorCpuMode::InternalConnector,
        )
    }
    fn make_statistics_cpu_port(
        &self,
        scope: &StatementContext,
        window: ResultWindowAlias,
        lease: &ConnectorStatisticsSession,
        cancellation: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
        mode: CreatorCpuMode,
    ) -> Result<Arc<dyn StatisticsCpuPort>, StatementError> {
        // Pure authentication, no paid ticket or physical reservation.
        let _ = self.connector_creator_source(scope)?;
        let source_type = lease.scoped_cpu_source_type_id().map_err(|_| {
            StatementError::InvalidConfig("original Statistics CPU factory is unsupported")
        })?;
        Ok(Arc::new(ScopedConnectorCreatorCpu {
            cpu: self.clone(),
            scope: scope.clone(),
            window,
            descriptor: lease.descriptor().clone(),
            incarnation: lease.incarnation(),
            source_type,
            mode,
            control: cancellation,
            runtime,
            wake,
            state: std::sync::Mutex::new(CreatorPortState {
                job: None,
                busy: false,
            }),
        }))
    }
    pub fn statistics_read_cpu_ports(
        &self,
        scope: &StatementContext,
        window: ResultWindowAlias,
        lease: &ConnectorStatisticsSession,
        planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
        cancellation: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Result<StatisticsReadCpuPorts, StatementError> {
        if !window.belongs_to(scope.results())
            || !matches!(
                window.class(),
                ResultWindowClass::Local | ResultWindowClass::Client
            )
        {
            return Err(StatementError::Conflict);
        }
        scope.check()?;
        let _ = self.connector_creator_source(scope)?;
        let (key, source_type) = planning
            .binding()
            .metadata()
            .connector_metadata_cpu_author()
            .ok_or(StatementError::InvalidConfig(
                "selected metadata CPU author is unsupported",
            ))?;
        if key.catalog_name != lease.descriptor().catalog_name
            || key.incarnation != lease.incarnation()
            || lease
                .scoped_cpu_source_type_id()
                .map_err(|_| StatementError::Conflict)?
                != source_type
        {
            return Err(StatementError::Conflict);
        }
        let source = Arc::new(ScopedConnectorCreatorCpu {
            cpu: self.clone(),
            scope: scope.clone(),
            window,
            descriptor: lease.descriptor().clone(),
            incarnation: lease.incarnation(),
            source_type,
            mode: CreatorCpuMode::ForegroundRead,
            control: cancellation,
            runtime,
            wake,
            state: std::sync::Mutex::new(CreatorPortState {
                job: None,
                busy: false,
            }),
        });
        Ok((source.clone(), source))
    }
    pub fn statistics_port_metadata_bytes_for_composition() -> Result<NonZeroU64, StatementError> {
        use novarocks_scalar_types::owned_resources::layout::arc_layout;
        let bytes = arc_layout(std::alloc::Layout::new::<ScopedConnectorCreatorCpu>())
            .map_err(|_| StatementError::ArithmeticOverflow)?
            .size()
            // Marker remains live while map_message forms the new bounded
            // copy. Its old static message and original cause detail also
            // coexist until replacement; no payload graph is copied.
            .checked_add(2 * CPU_ACTION_DETAIL_BYTES)
            .and_then(|n| {
                n.checked_add(
                    ConnectorError::static_domain_backing_bytes::<StatisticsCpuRefusal>(
                        CPU_REFUSAL_DETAIL,
                    )
                    .ok()?,
                )
            })
            .ok_or(StatementError::ArithmeticOverflow)?;
        NonZeroU64::new(u64::try_from(bytes).map_err(|_| StatementError::ArithmeticOverflow)?)
            .ok_or(StatementError::ArithmeticOverflow)
    }
}
impl ScopedConnectorCreatorCpu {
    fn poll_original(
        &self,
        cx: &mut Context<'_>,
        closing: bool,
    ) -> Poll<Result<(), ConnectorError>> {
        let mut loan = match CreatorPortLoan::take(self) {
            Ok(loan) => loan,
            Err(error) => return Poll::Ready(Err(error)),
        };
        let Some(original) = loan.job.as_mut() else {
            return if closing {
                Poll::Ready(Ok(()))
            } else {
                Poll::Ready(Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Statistics CPU source has no original job",
                )))
            };
        };
        if closing {
            let job = original.job.as_mut().expect("same original statistics job");
            if !job.closing {
                job.closing = true;
                if let Err(cause) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    job.completion.close()
                })) {
                    job.retirement
                        .state
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .connector_close_failure = Some(ExecutorJobFailure::panicked(cause));
                }
            }
        } else if original.marker.is_none() {
            let job = original.job.as_mut().unwrap();
            original.marker = Some(std::task::ready!(job.poll_take(cx)));
        }
        let job = original.job.as_mut().expect("same original statistics job");
        if std::task::ready!(job.poll_forwarder_closed(cx)).is_err() {
            return Poll::Ready(Err(port_unproven()));
        }
        let projected = match original.marker.as_ref() {
            Some(Err(error)) if !closing => Some(original_cpu_refusal(error)),
            _ => None,
        };
        // Same named original source destruction algorithm, lock-free, only
        // after real physical exit+forwarder join. Any raw failure stays there.
        if original.retire_sources().is_err() {
            return Poll::Ready(Err(port_unproven()));
        }
        let complete = loan.job.take();
        drop(loan); // restore stable empty slot before original header Drop
        drop(complete);
        Poll::Ready(projected.map_or(Ok(()), Err))
    }
}
impl StatisticsCpuPort for ScopedConnectorCreatorCpu {
    fn submit_in(&self, input: &mut Option<StatisticsCpuInput>) -> Result<(), ConnectorError> {
        let source = input.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics CPU input is empty",
            )
        })?;
        if matches!(
            self.mode,
            CreatorCpuMode::RewriteBound { .. } | CreatorCpuMode::ConnectorMetadata
        ) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics input cannot use a Rewrite-only CPU source",
            ));
        }
        if matches!(self.mode, CreatorCpuMode::ForegroundRead)
            && !matches!(source, StatisticsCpuInput::Read(_))
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "foreground read CPU cannot dispatch a Statistics collection/binding phase",
            ));
        }
        if source.original_source_type_id() != self.source_type
            || source.descriptor() != &self.descriptor
            || source.incarnation() != self.incarnation
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics CPU input belongs to a foreign original Connector generation",
            ));
        }
        let mut loan = CreatorPortLoan::take(self)?;
        if loan.job.is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statistics CPU source retains its previous original job",
            ));
        }
        let source = self
            .cpu
            .connector_creator_source(&self.scope)
            .map_err(|e| {
                ConnectorError::from_domain(statistics_failure_kind(e.failure_fact()), e)
            })?;
        let window = self.window.clone();
        loan.job = Some(self.cpu.submit_creator_input_with_control(
            ClosedCreatorInput::StatisticsProvider(input.take().expect("checked input")),
            window,
            None,
            Some(source),
            self.control.clone(),
            &self.runtime,
            Arc::clone(&self.wake),
        ));
        Ok(())
    }
    fn poll_finished(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.poll_original(cx, false)
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.poll_original(cx, true)
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .job
            .as_ref()
            .and_then(ConnectorReadCpuJob::health_failure)
    }
    fn metadata_bytes(&self) -> Result<NonZeroU64, ConnectorError> {
        InternalResultCpu::statistics_port_metadata_bytes_for_composition()
            .map_err(|e| ConnectorError::from_domain(ConnectorErrorKind::ResourceExhausted, e))
    }
}

// Only component fixtures can bypass the production lease constructor. They
// still use the same positive bound scope, factory, physical offer and job.
#[cfg(any(test, feature = "test-support"))]
pub struct StatisticsCpuFixture {
    original: Arc<ScopedConnectorCreatorCpu>,
}
#[cfg(any(test, feature = "test-support"))]
impl InternalResultCpu {
    pub fn statistics_cpu_fixture(
        &self,
        scope: &StatementContext,
        window: ResultWindowAlias,
        descriptor: novarocks_connector_types::CatalogConnectorBinding,
        incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
        source_type: std::any::TypeId,
        cancellation: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Result<(Arc<dyn StatisticsCpuPort>, StatisticsCpuFixture), StatementError> {
        if !window.belongs_to(scope.results()) || window.class() != ResultWindowClass::Internal {
            return Err(StatementError::Conflict);
        }
        scope.check()?;
        let _ = self.connector_creator_source(scope)?;
        let original = Arc::new(ScopedConnectorCreatorCpu {
            cpu: self.clone(),
            scope: scope.clone(),
            window,
            descriptor,
            incarnation,
            source_type,
            mode: CreatorCpuMode::InternalConnector,
            control: cancellation,
            runtime,
            wake,
            state: std::sync::Mutex::new(CreatorPortState {
                job: None,
                busy: false,
            }),
        });
        Ok((original.clone(), StatisticsCpuFixture { original }))
    }
}
#[cfg(any(test, feature = "test-support"))]
impl StatisticsCpuFixture {
    pub fn worker_failure_is<T: std::any::Any>(&self) -> bool {
        self.original
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .job
            .as_ref()
            .is_some_and(|job| job.fixture_worker_failure_is::<T>())
    }
    pub fn take_joined_for_disposition(
        &self,
        observed: &crate::api::StatementBackendHealthFailure,
    ) -> Result<ConnectorCreatorFixtureDisposition, &'static str> {
        let mut loan = CreatorPortLoan::take(&self.original)
            .map_err(|_| "fixture requires the original free observer slot")?;
        loan.job
            .as_mut()
            .ok_or("fixture requires the original job")?
            .take_joined_for_fixture_disposition(observed)
    }
}

mod scoped_rewrite;

impl novarocks_connector_api::connector::ConnectorMetadataCpuPort for ScopedConnectorCreatorCpu {
    fn discovery_allocation(
        &self,
    ) -> Result<Arc<dyn novarocks_connector_api::connector::DiscoveryAllocation>, ConnectorError>
    {
        if !matches!(self.mode, CreatorCpuMode::ConnectorMetadata) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector CPU port lacks original metadata discovery admission",
            ));
        }
        let storage =
            crate::system_tables::DiscoveryStorage::try_new(&self.window).map_err(|error| {
                ConnectorError::from_domain(statistics_failure_kind(error.failure_fact()), error)
            })?;
        Ok(storage)
    }

    fn submit_metadata_in(
        &self,
        input: &mut Option<novarocks_connector_api::connector::ConnectorMetadataCpuInput>,
    ) -> Result<(), ConnectorError> {
        let original = input.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata CPU input is empty",
            )
        })?;
        if !matches!(
            self.mode,
            CreatorCpuMode::ForegroundRead
                | CreatorCpuMode::ConnectorMetadata
                | CreatorCpuMode::RewriteBound { .. }
        ) || original.original_source_type_id() != self.source_type
            || original.descriptor() != &self.descriptor
            || original.incarnation() != self.incarnation
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata CPU input differs from its selected original author",
            ));
        }
        let mut loan = CreatorPortLoan::take(self)?;
        if loan.job.is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "metadata source retains its serial CPU job",
            ));
        }
        let source = self
            .cpu
            .connector_creator_source(&self.scope)
            .map_err(|e| {
                ConnectorError::from_domain(statistics_failure_kind(e.failure_fact()), e)
            })?;
        let window = self.window.clone();
        loan.job = Some(self.cpu.submit_creator_input_with_control(
            ClosedCreatorInput::ConnectorMetadata(input.take().unwrap()),
            window,
            None,
            Some(source),
            self.control.clone(),
            &self.runtime,
            self.wake.clone(),
        ));
        Ok(())
    }
    fn poll_finished(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.poll_original(cx, false)
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.poll_original(cx, true)
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .job
            .as_ref()
            .and_then(ConnectorReadCpuJob::health_failure)
    }
}

#[cfg(test)]
mod refusal_tests {
    use super::*;

    #[test]
    fn original_cpu_marker_keeps_safe_detail_and_neutral_class() {
        for (work, kind) in [
            (
                StatementError::Capacity("fixed proposal and reply cells"),
                ConnectorErrorKind::ResourceExhausted,
            ),
            (StatementError::Closed, ConnectorErrorKind::Interrupted),
            (StatementError::Conflict, ConnectorErrorKind::Internal),
        ] {
            let marker = ExecutionFailureInput::new(
                work.failure_fact(),
                cpu_action_failure_detail(CpuActionFailureSite::PreparePublication, &work),
                ExecutionFailureSite::Coordinator,
            );
            let error = original_cpu_refusal(&marker);
            assert_eq!(error.kind(), kind);
            assert_eq!(error.failure_fact(), marker.fact());
            assert_eq!(error.message(), marker.detail().as_str());
            assert!(error.message().contains("PreparePublication"));
            assert!(std::error::Error::source(&error).is_some());
        }
    }
}
