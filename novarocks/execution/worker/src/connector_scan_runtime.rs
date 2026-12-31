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

//! Worker-owned runtime inputs for connector scans.

use novarocks_execution_types::QueryExecutionId;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use novarocks_connector_api::connector::read_stack::runtime::ConnectorReadAssignment;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilter, ConnectorReadRelation, ConnectorSession,
};
use novarocks_connector_api::connector::{
    ConnectorExecutionReadBinding, ConnectorExecutionResources, ConnectorExecutionWriteBinding,
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceClass,
    ConnectorResourceLedger, ConnectorStorageResolver,
};
use novarocks_connector_types::{CatalogHandle, ConnectorError, ConnectorErrorKind};
use novarocks_execution::connector::SplitQueues;
use novarocks_execution::exec::node::table_writer::{WriterResourceFactory, WriterResourceView};
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_memory::MemoryTrackingContext;

use crate::read_attempt::{ReceivedReadSplit, TaskReadBindingRegistry};

/// Looks up an attempt's runtime-filter session at the moment a scan binds it.
pub type RuntimeFilterSessionResolver = Arc<
    dyn Fn() -> Result<Option<RuntimeFilterSessionRef>, crate::RuntimeFilterContractError>
        + Send
        + Sync,
>;

/// Absence at the query-leased execution lookup, not proof of cancellation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogExecutionAccessError {
    LeaseUnavailable { catalog: CatalogHandle },
    ReadUnavailable { catalog: CatalogHandle },
    WriteUnavailable { catalog: CatalogHandle },
}
impl std::fmt::Display for CatalogExecutionAccessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LeaseUnavailable { catalog } => write!(
                f,
                "no query-leased catalog runtime exists for {}@{}",
                catalog.catalog_name().as_str(),
                catalog.version().short_hex()
            ),
            Self::ReadUnavailable { catalog } => write!(
                f,
                "catalog runtime for {}@{} has no connector read capability",
                catalog.catalog_name().as_str(),
                catalog.version().short_hex()
            ),
            Self::WriteUnavailable { catalog } => write!(
                f,
                "catalog runtime for {}@{} has no connector write capability",
                catalog.catalog_name().as_str(),
                catalog.version().short_hex()
            ),
        }
    }
}
impl std::error::Error for CatalogExecutionAccessError {}
impl novarocks_execution_types::failure::FailureProjection for CatalogExecutionAccessError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Dependency,
            match self {
                Self::LeaseUnavailable { .. } => R::CatalogExecutionLeaseUnavailable,
                Self::ReadUnavailable { .. } => R::CatalogExecutionReadUnavailable,
                Self::WriteUnavailable { .. } => R::CatalogExecutionWriteUnavailable,
            }
            .reason(),
        )
    }
}

/// Resolves one reader only through an attempt's query-leased immutable catalog
/// runtime. It intentionally cannot reinstall a connector runtime.
pub type CatalogReadExecutionResolver = Arc<
    dyn Fn(&CatalogHandle) -> Result<ConnectorExecutionReadBinding, CatalogExecutionAccessError>
        + Send
        + Sync,
>;

/// Resolves one writer only through an attempt's query-leased immutable catalog
/// runtime.
pub type CatalogWriteExecutionResolver = Arc<
    dyn Fn(&CatalogHandle) -> Result<ConnectorExecutionWriteBinding, CatalogExecutionAccessError>
        + Send
        + Sync,
>;

/// The SPI-only facts a connector reader retains after carrier decoding.
///
/// The protocol adapter constructs this value after it has validated and
/// decoded the carrier. Worker execution deliberately receives neither a DTO
/// nor a protocol decoder, so a reader cannot reinterpret or revalidate wire
/// semantics after admission.
#[derive(Clone)]
pub struct ConnectorReadDescriptor {
    relation: ConnectorReadRelation,
    assignments: Vec<ConnectorReadAssignment>,
    complete_dynamic_filter: Arc<ConnectorReadDynamicFilter>,
}

impl ConnectorReadDescriptor {
    pub fn new(
        relation: ConnectorReadRelation,
        assignments: Vec<ConnectorReadAssignment>,
        complete_dynamic_filter: Arc<ConnectorReadDynamicFilter>,
    ) -> Self {
        Self {
            relation,
            assignments,
            complete_dynamic_filter,
        }
    }

    pub const fn relation(&self) -> &ConnectorReadRelation {
        &self.relation
    }

    pub fn assignments(&self) -> &[ConnectorReadAssignment] {
        &self.assignments
    }

    pub fn complete_dynamic_filter(&self) -> Arc<ConnectorReadDynamicFilter> {
        Arc::clone(&self.complete_dynamic_filter)
    }
}

/// Scans share the admitted Task ledger. Each writer gets a separate ledger
/// whose immutable binding is the operator child of that Task.
/// Connector byte receipts describe retained data. The physical allocator
/// accounts for that data once, including aliases that outlive a receipt.
struct WorkerConnectorResourceLedger {
    binding: OnceLock<MemoryTrackingContext>,
    checkpoint: AtomicU64,
}

impl WorkerConnectorResourceLedger {
    fn new() -> Self {
        Self {
            binding: OnceLock::new(),
            checkpoint: AtomicU64::new(0),
        }
    }

    fn install(
        &self,
        context: &MemoryTrackingContext,
    ) -> Result<(), ConnectorResourceBindingError> {
        let installed = self.binding.get_or_init(|| context.clone());
        if installed.same_context(context) {
            Ok(())
        } else {
            Err(ConnectorResourceBindingError::ScopeRebound)
        }
    }

    fn admitted_resources(
        self: &Arc<Self>,
        context: &MemoryTrackingContext,
    ) -> Result<ConnectorExecutionResources, ConnectorResourceBindingError> {
        let installed = self
            .binding
            .get()
            .ok_or(ConnectorResourceBindingError::BeforeAdmission)?;
        if !installed.same_context(context) {
            return Err(ConnectorResourceBindingError::WrongScope);
        }
        Ok(ConnectorExecutionResources::from_admitted_ledger(
            Arc::clone(self) as Arc<dyn ConnectorResourceLedger>,
        ))
    }

    fn context(&self) -> Result<&MemoryTrackingContext, ConnectorError> {
        self.binding.get().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector attempted to access runtime memory before fragment admission",
            )
        })
    }
}

impl WriterResourceView for WorkerConnectorResourceLedger {
    fn bind_memory(
        &self,
        context: &MemoryTrackingContext,
    ) -> novarocks_execution::runtime::task::ExecutionResult<()> {
        self.install(context).map_err(Into::into)
    }
}

struct WorkerConnectorReservation {
    context: MemoryTrackingContext,
    bytes: u64,
}

impl ConnectorReservationBackend for WorkerConnectorReservation {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        crate::scan_sources::check_connector_memory(&self.context)?;
        self.bytes = self.bytes.checked_add(additional).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "connector reservation overflowed",
            )
        })?;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        if bytes > self.bytes {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector resource reservation cannot grow through shrink_to",
            ));
        }
        self.bytes = bytes;
        Ok(())
    }
}

impl ConnectorResourceLedger for WorkerConnectorResourceLedger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        crate::scan_sources::check_connector_memory(self.context()?)?;
        Ok(ConnectorResourceCheckpoint::new(
            self.checkpoint.fetch_add(1, Ordering::Relaxed),
        ))
    }

    fn try_reserve(
        &self,
        _class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        let context = self.context()?;
        crate::scan_sources::check_connector_memory(context)?;
        Ok(Box::new(WorkerConnectorReservation {
            context: context.clone(),
            bytes,
        }))
    }

    fn allocate_required(
        &self,
        layout: std::alloc::Layout,
        allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        let context = self.context()?;
        crate::scan_sources::check_connector_memory(context)?;
        let mut growth = context.growth();
        let bytes = u64::try_from(layout.size()).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector allocation size overflows u64",
            )
        })?;
        growth.set_bytes(bytes).map_err(|cause| {
            if let Err(original) = crate::scan_sources::check_connector_memory(context) {
                return original;
            }
            let failure = novarocks_execution::runtime::task::ExecutionFailure::growth_refusal(
                context, cause,
            );
            let detail = failure.safe_detail();
            ConnectorError::from_domain(ConnectorErrorKind::ResourceExhausted, failure)
                .map_message(|_| detail.as_str().to_owned())
                .with_public_failure_detail()
        })?;
        let allocated = growth
            .run(|| {
                context
                    .explicit_owner()
                    .allocate_with(layout, || allocate().then_some(()).ok_or(()))
            })
            .map_err(|cause| {
                ConnectorError::from_domain(
                    ConnectorErrorKind::Internal,
                    novarocks_memory_failure::CoverageFailure(cause),
                )
            })?;
        drop(growth);
        crate::scan_sources::check_connector_memory(context)?;
        allocated.map_err(|()| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "underlying connector allocation failed",
            )
        })
    }

    unsafe fn release_required(&self, layout: std::alloc::Layout, release: &mut dyn FnMut()) {
        let context = self.binding.get().expect("allocated by the original Task");
        // SAFETY: this immutable binding authorized the block and its exact layout.
        unsafe { context.explicit_owner().deallocate_with(layout, release) }
    }

    fn allocate_layout(
        &self,
        _layout: std::alloc::Layout,
        allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        crate::scan_sources::run_connector_memory_step(self.context()?, allocate)
    }
}

/// Everything a connector scan needs that only its task runtime can
/// supply: installed connector generation, attempt split queues, and the
/// role-local session. Bundling this keeps decode from accumulating authority.
#[derive(Clone)]
pub struct ConnectorScanRuntime {
    query_credentials: novarocks_connector_types::QueryCredentials,
    execution_id: QueryExecutionId,
    catalog_read_execution: CatalogReadExecutionResolver,
    catalog_write_execution: CatalogWriteExecutionResolver,
    queues: Arc<SplitQueues<ReceivedReadSplit>>,
    session: ConnectorSession,
    runtime_filter: RuntimeFilterSessionResolver,
    read_context: Arc<TaskReadBindingRegistry>,
    storage_resolver: Arc<dyn ConnectorStorageResolver>,
    connector_resource_ledger: Arc<WorkerConnectorResourceLedger>,
    stream_host: ScanStreamHost,
}

/// What hosts the connector scan streams of one BE application: the bounds of
/// each stream's speculative successor window, the one timer that supervises
/// paused windows, and the scan I/O runtime a stream is entered into whenever
/// it is polled or closed. That context supplies timers and I/O drivers;
/// entering it grants no spawn authority. Concurrent query work goes through
/// the admitted connector operation and I/O entries.
#[derive(Clone)]
pub struct ScanStreamHost {
    preparation: ScanPreparationConfig,
    timer: Arc<crate::ScanPreparationTimer>,
    #[cfg(any(test, novarocks_dev_controls))]
    _fixture_timer: Option<Arc<crate::ScanPreparationTimerService>>,
    runtime: tokio::runtime::Handle,
}

impl ScanStreamHost {
    /// Each scan may schedule deadlines. The Worker keeps the only thread join.
    pub fn new(
        preparation: ScanPreparationConfig,
        runtime: tokio::runtime::Handle,
        timer: Arc<crate::ScanPreparationTimer>,
    ) -> Self {
        Self {
            preparation,
            timer,
            runtime,
            #[cfg(any(test, novarocks_dev_controls))]
            _fixture_timer: None,
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(
        preparation: ScanPreparationConfig,
        runtime: tokio::runtime::Handle,
        observation: novarocks_memory::LaneShards,
    ) -> Self {
        let owner = crate::ScanPreparationTimerService::start(observation).unwrap();
        Self {
            preparation,
            runtime,
            timer: owner.scheduler(),
            _fixture_timer: Some(Arc::new(owner)),
        }
    }

    pub const fn preparation(&self) -> ScanPreparationConfig {
        self.preparation
    }

    pub fn timer(&self) -> &Arc<crate::ScanPreparationTimer> {
        &self.timer
    }

    pub(crate) fn runtime(&self) -> &tokio::runtime::Handle {
        &self.runtime
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn runtime_for_test(&self) -> &tokio::runtime::Handle {
        self.runtime()
    }
}

/// BE-local bounds for one connector scan's speculative successor window.
/// These bounds do not restrict demand reads or the shared physical range service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScanPreparationConfig {
    pub input_bytes_per_stream: usize,
    pub max_candidates: usize,
    pub pause_release: std::time::Duration,
    pub rearm: std::time::Duration,
    pub progress_bucket: std::time::Duration,
}

impl ScanPreparationConfig {
    pub fn try_new(
        input_bytes_per_stream: usize,
        max_candidates: usize,
        pause_release: std::time::Duration,
        rearm: std::time::Duration,
        progress_bucket: std::time::Duration,
    ) -> Result<Self, String> {
        if input_bytes_per_stream == 0 || max_candidates == 0 {
            return Err(
                "scan preparation input bytes and candidate count must be nonzero".to_string(),
            );
        }
        if pause_release.is_zero() || rearm.is_zero() || progress_bucket.is_zero() {
            return Err("scan preparation durations must be nonzero".to_string());
        }
        if !rearm.as_nanos().is_multiple_of(progress_bucket.as_nanos()) {
            return Err(
                "scan preparation rearm must be a multiple of its progress bucket".to_string(),
            );
        }
        Ok(Self {
            input_bytes_per_stream,
            max_candidates,
            pause_release,
            rearm,
            progress_bucket,
        })
    }
}

impl Default for ScanPreparationConfig {
    fn default() -> Self {
        Self::try_new(
            64 * 1024 * 1024,
            4,
            std::time::Duration::from_millis(500),
            std::time::Duration::from_millis(500),
            std::time::Duration::from_millis(100),
        )
        .expect("valid default scan preparation configuration")
    }
}

impl ConnectorScanRuntime {
    pub fn new(
        execution_id: QueryExecutionId,
        catalog_read_execution: CatalogReadExecutionResolver,
        catalog_write_execution: CatalogWriteExecutionResolver,
        queues: Arc<SplitQueues<ReceivedReadSplit>>,
        session: ConnectorSession,
        runtime_filter: RuntimeFilterSessionResolver,
        read_context: Arc<TaskReadBindingRegistry>,
        storage_resolver: Arc<dyn ConnectorStorageResolver>,
        stream_host: ScanStreamHost,
    ) -> Self {
        let connector_resource_ledger = Arc::new(WorkerConnectorResourceLedger::new());
        Self {
            execution_id,
            catalog_read_execution,
            catalog_write_execution,
            queues,
            session,
            runtime_filter,
            read_context,
            storage_resolver,
            query_credentials: Default::default(),
            connector_resource_ledger,
            stream_host,
        }
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub fn stream_host(&self) -> &ScanStreamHost {
        &self.stream_host
    }

    pub fn catalog_read_execution(
        &self,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionReadBinding, CatalogExecutionAccessError> {
        (self.catalog_read_execution)(handle)
    }

    pub fn catalog_write_execution(
        &self,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionWriteBinding, CatalogExecutionAccessError> {
        (self.catalog_write_execution)(handle)
    }

    pub fn queues(&self) -> Arc<SplitQueues<ReceivedReadSplit>> {
        Arc::clone(&self.queues)
    }

    pub fn session(&self) -> ConnectorSession {
        self.session.clone()
    }

    pub fn runtime_filter(&self) -> RuntimeFilterSessionResolver {
        Arc::clone(&self.runtime_filter)
    }

    pub(crate) fn with_query_credentials(
        mut self,
        credentials: novarocks_connector_types::QueryCredentials,
    ) -> Self {
        self.query_credentials = credentials;
        self
    }

    /// A provider receives only the override of its validated binding.
    pub(crate) fn credentials_for(
        &self,
        handle: &novarocks_connector_types::CatalogHandle,
    ) -> novarocks_connector_types::QueryCredentials {
        match self.query_credentials.get(handle) {
            Some(fields) => novarocks_connector_types::QueryCredentials::new(
                [(handle.clone(), fields.clone())].into(),
            ),
            None => Default::default(),
        }
    }

    pub fn storage_resolver(&self) -> Arc<dyn ConnectorStorageResolver> {
        Arc::clone(&self.storage_resolver)
    }

    fn admitted_task_context(
        &self,
        execution_id: QueryExecutionId,
    ) -> Result<&MemoryTrackingContext, ConnectorResourceBindingError> {
        if execution_id != self.execution_id {
            return Err(ConnectorResourceBindingError::WrongExecution);
        }
        self.connector_resource_ledger
            .binding
            .get()
            .ok_or(ConnectorResourceBindingError::BeforeAdmission)
    }

    /// Resolve the original Task's scan resources only after admission.
    pub fn admitted_connector_resources_for_bound_task(
        &self,
        execution_id: QueryExecutionId,
    ) -> Result<ConnectorExecutionResources, ConnectorResourceBindingError> {
        let installed = self.admitted_task_context(execution_id)?;
        self.connector_resource_ledger.admitted_resources(installed)
    }

    /// The factory carries no Task ledger into the writer. Binding follows
    /// driver instantiation and precedes the first connector call.
    pub fn admitted_writer_resource_factory(
        &self,
        execution_id: QueryExecutionId,
    ) -> Result<WriterResourceFactory, ConnectorResourceBindingError> {
        self.admitted_task_context(execution_id)?;
        Ok(|| Arc::new(WorkerConnectorResourceLedger::new()))
    }

    pub fn install_connector_resource_binding(
        &self,
        binding: &QueryMemoryBinding,
    ) -> Result<(), ConnectorResourceBindingError> {
        if binding.execution() != self.execution_id {
            return Err(ConnectorResourceBindingError::WrongExecution);
        }
        let context = binding.memory_context();
        self.connector_resource_ledger.install(context)
    }

    pub fn register_read_execution(
        &self,
        plan_node_id: i32,
        execution: ConnectorExecutionReadBinding,
    ) -> Result<(), crate::read_attempt::ReadExecutionRegistrationError> {
        self.read_context.register(plan_node_id, execution)
    }
}

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorResourceBindingError {
    ScopeRebound,
    BeforeAdmission,
    WrongScope,
    WrongExecution,
}
impl std::fmt::Display for ConnectorResourceBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ScopeRebound => {
                "connector resource ledger was rebound to another Task memory scope"
            }
            Self::BeforeAdmission => "connector resources requested before task admission",
            Self::WrongScope => "connector resource request has the wrong Task memory scope",
            Self::WrongExecution => "connector resource request belongs to another execution",
        })
    }
}
impl std::error::Error for ConnectorResourceBindingError {}
impl novarocks_execution_types::failure::FailureProjection for ConnectorResourceBindingError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        let reason = match self {
            Self::ScopeRebound => R::ConnectorScopeRebound,
            Self::BeforeAdmission => R::ConnectorBeforeAdmission,
            Self::WrongScope => R::ConnectorWrongScope,
            Self::WrongExecution => R::ConnectorWrongExecution,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl From<ConnectorResourceBindingError> for novarocks_execution::runtime::task::ExecutionFailure {
    fn from(cause: ConnectorResourceBindingError) -> Self {
        Self::from_domain(cause)
    }
}
