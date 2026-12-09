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

//! Process-supplied resource construction and exact Participation references.
//! This object owns no query directory, independent query lifetime, expiry
//! service, registration counter, or task-key route.

use novarocks_execution::runtime::{
    mem_tracker::{self, MemTracker},
    participation_resources::{
        ParticipationResources, ParticipationTaskGuard, QueryMemoryAccountError,
    },
    profile::Profiler,
    query_memory::{QueryMemoryBinding, QueryMemoryBindingError},
    query_options::QueryOptions,
    task::{
        LocalTaskPrepareContext,
        io::{ExchangeFrameTransmitter, TaskEventSink, TaskResultWriter},
    },
};
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_contract::TaskIdentity;
use novarocks_memory::{
    AccountKind, AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryAuthority,
    MemoryConsumer, QueryMemoryError, lane::CoverageError,
};
#[cfg(any(test, novarocks_dev_controls))]
use novarocks_memory::{LimitDimension, NodeQueryMemoryLimit};
use novarocks_types::{QueryExecutionId, UniqueId};
#[cfg(any(test, novarocks_dev_controls))]
use std::num::NonZeroU64;
use std::sync::Arc;

#[derive(Clone)]
pub struct RpcQueryContextRuntime {
    memory_authority: Arc<MemoryAuthority>,
    mode: QueryMemoryMode,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observation_controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
}

#[derive(Clone)]
enum QueryMemoryMode {
    Pool(Arc<LocalMemoryManager>),
    #[cfg(any(test, novarocks_dev_controls))]
    Fixture {
        work_limit: Option<NonZeroU64>,
        node_query_limit: Option<NonZeroU64>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueryMemoryRequest {
    #[cfg(any(test, novarocks_dev_controls))]
    work_bytes: Option<i64>,
    node_query_bytes: Option<i64>,
}

impl From<&QueryOptions> for QueryMemoryRequest {
    fn from(options: &QueryOptions) -> Self {
        Self {
            #[cfg(any(test, novarocks_dev_controls))]
            work_bytes: None,
            node_query_bytes: options.node_query_memory_limit_bytes,
        }
    }
}

#[cfg(any(test, novarocks_dev_controls))]
impl From<Option<i64>> for QueryMemoryRequest {
    fn from(work_bytes: Option<i64>) -> Self {
        Self {
            work_bytes,
            node_query_bytes: None,
        }
    }
}

#[cfg(any(test, novarocks_dev_controls))]
#[derive(Clone, Copy)]
struct ResolvedMemoryLimits {
    work: Option<NonZeroU64>,
    node_query: Option<NodeQueryMemoryLimit>,
}

impl RpcQueryContextRuntime {
    pub(crate) fn new(
        memory_authority: Arc<MemoryAuthority>,
        manager: Arc<LocalMemoryManager>,
    ) -> Self {
        Self::with_mode(memory_authority, QueryMemoryMode::Pool(manager))
    }

    fn with_mode(memory_authority: Arc<MemoryAuthority>, mode: QueryMemoryMode) -> Self {
        Self {
            memory_authority,
            mode,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn new_fixture(memory_authority: Arc<MemoryAuthority>) -> Self {
        Self::with_mode(
            memory_authority,
            QueryMemoryMode::Fixture {
                work_limit: None,
                node_query_limit: None,
            },
        )
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn with_query_work_limit(mut self, limit: Option<NonZeroU64>) -> Self {
        let QueryMemoryMode::Fixture { work_limit, .. } = &mut self.mode else {
            panic!("fixture settings require a fixture query runtime");
        };
        *work_limit = limit;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_node_query_limit(mut self, limit: Option<NonZeroU64>) -> Self {
        let QueryMemoryMode::Fixture {
            node_query_limit, ..
        } = &mut self.mode
        else {
            panic!("fixture settings require a fixture query runtime");
        };
        *node_query_limit = limit;
        self
    }

    #[cfg(any(test, novarocks_dev_controls))]
    fn resolve_memory_limits(
        &self,
        request: QueryMemoryRequest,
    ) -> Result<ResolvedMemoryLimits, RpcTaskAdmissionError> {
        let private = request
            .work_bytes
            .map(|raw| {
                u64::try_from(raw)
                    .ok()
                    .and_then(NonZeroU64::new)
                    .ok_or(RpcTaskAdmissionError::InvalidLimit(raw))
            })
            .transpose()?;
        let explicit_node_query = request
            .node_query_bytes
            .map(|raw| u64::try_from(raw).map_err(|_| RpcTaskAdmissionError::InvalidLimit(raw)))
            .transpose()?;
        let QueryMemoryMode::Fixture {
            work_limit,
            node_query_limit,
        } = self.mode
        else {
            panic!("fixture settings require a fixture query runtime");
        };
        let work = work_limit.map(|limit| private.map_or(limit, |request| request.min(limit)));
        let node_query = match (node_query_limit, work) {
            (Some(admin), Some(_)) => {
                Some(NodeQueryMemoryLimit::new(admin.get(), explicit_node_query))
            }
            (_, _) if explicit_node_query.is_some() => {
                return Err(RpcTaskAdmissionError::NodeQueryMemoryUnsupported);
            }
            (Some(_), None) => return Err(RpcTaskAdmissionError::MissingWorkAccounting),
            (None, _) => None,
        };
        Ok(ResolvedMemoryLimits { work, node_query })
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    ) -> Self {
        self.test_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn test_controls(&self) -> Option<Arc<crate::test_controls::RpcTestControls>> {
        self.test_controls.clone()
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_observation_controls(
        mut self,
        controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    ) -> Self {
        self.observation_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn observation_controls(
        &self,
    ) -> Option<Arc<crate::test_observation_controls::WorkerObservationControls>> {
        self.observation_controls.clone()
    }

    #[cfg(test)]
    pub(crate) fn establish_query_resources(
        &self,
        execution: QueryExecutionId,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<Arc<ParticipationResources>, RpcTaskAdmissionError> {
        self.establish_resources(execution, request.into(), |authority, limits| {
            use novarocks_memory::{AccountKind, ExternalRef};
            let query = execution.query_id();
            let external = ExternalRef::new(query.high() as u64, query.low() as u64);
            let account = match (limits.work, limits.node_query) {
                (Some(cap), Some(limit)) => {
                    authority.create_node_query_work(external, cap, limit)?
                }
                (Some(cap), None) => authority.create_governed_work(external, cap)?,
                (None, None) => authority.create_account(AccountKind::Work, external)?,
                (None, Some(_)) => {
                    unreachable!("resolved node query memory requires Work accounting")
                }
            };
            Ok(
                QueryMemoryBinding::try_new(execution, authority.clone(), account)
                    .expect("fixture created this account on the current authority"),
            )
        })
    }

    pub(crate) fn establish_participation_query_resources(
        &self,
        execution: QueryExecutionId,
        request: QueryMemoryRequest,
        #[cfg(any(test, novarocks_dev_controls))] issuer: &novarocks_worker::InstanceWorkIssuer,
        attempt_limit: &Arc<AttemptMemoryLimit>,
    ) -> Result<Arc<ParticipationResources>, RpcTaskAdmissionError> {
        match &self.mode {
            QueryMemoryMode::Pool(manager) => {
                self.establish_pooled_resources(manager, execution, request, attempt_limit)
            }
            #[cfg(any(test, novarocks_dev_controls))]
            QueryMemoryMode::Fixture { .. } => {
                self.establish_resources(execution, request, |authority, limits| {
                    if let (Some(work), Some(node_query)) = (limits.work, limits.node_query) {
                        issuer.open_node_query_memory_binding(authority, work, node_query)
                    } else {
                        issuer.open_query_memory_binding(authority, limits.work)
                    }
                })
            }
        }
    }

    fn establish_pooled_resources(
        &self,
        manager: &LocalMemoryManager,
        execution: QueryExecutionId,
        request: QueryMemoryRequest,
        attempt: &Arc<AttemptMemoryLimit>,
    ) -> Result<Arc<ParticipationResources>, RpcTaskAdmissionError> {
        let requested = request
            .node_query_bytes
            .map(|raw| u64::try_from(raw).map_err(|_| RpcTaskAdmissionError::InvalidLimit(raw)))
            .transpose()?;
        let id = execution.query_id();
        let query = manager
            .open_query(
                ExternalRef::new(id.high() as u64, id.low() as u64),
                requested,
            )
            .map_err(RpcTaskAdmissionError::Pool)?;
        let filter = query
            .open_memory_scope(attempt, MemoryConsumer::Named("RuntimeFilter"))
            .map_err(RpcTaskAdmissionError::Record)?;
        let process = mem_tracker::process_mem_tracker();
        let tracker = MemTracker::new_observation_query(
            mem_tracker::query_tracker_label(id.high(), id.low()),
            &process,
        );
        let service = self
            .memory_authority
            .create_account(AccountKind::Service, ExternalRef::NONE)
            .map_err(|error| {
                RpcTaskAdmissionError::MemoryAccount(QueryMemoryAccountError::Capacity(error))
            })?;
        let memory = QueryMemoryBinding::try_new(execution, self.memory_authority.clone(), service)
            .map_err(RpcTaskAdmissionError::Binding)?
            .with_memory_scope(filter);
        ParticipationResources::try_new(execution, tracker, memory)
            .map(Arc::new)
            .map_err(RpcTaskAdmissionError::Binding)
    }

    #[cfg(any(test, novarocks_dev_controls))]
    fn establish_resources(
        &self,
        execution: QueryExecutionId,
        request: QueryMemoryRequest,
        open: impl FnOnce(
            &Arc<MemoryAuthority>,
            ResolvedMemoryLimits,
        ) -> Result<QueryMemoryBinding, novarocks_memory::CapacityError>,
    ) -> Result<Arc<ParticipationResources>, RpcTaskAdmissionError> {
        let limits = self.resolve_memory_limits(request)?;
        let query = execution.query_id();
        let label = mem_tracker::query_tracker_label(query.high(), query.low());
        let process = mem_tracker::process_mem_tracker();
        let tracker = if limits.work.is_some() {
            MemTracker::new_observation_query(label, &process)
        } else {
            MemTracker::new_query(label, &process)
        };
        if limits.work.is_none()
            && let Some(limit) = request.work_bytes
        {
            tracker
                .install_limit_once(limit)
                .map_err(RpcTaskAdmissionError::Limit)?;
        }
        let memory = open(&self.memory_authority, limits).map_err(|error| {
            RpcTaskAdmissionError::MemoryAccount(QueryMemoryAccountError::Capacity(error))
        })?;
        if limits.work.is_none()
            && let Some(limit) = request.work_bytes
        {
            let bytes =
                u64::try_from(limit).map_err(|_| RpcTaskAdmissionError::InvalidLimit(limit))?;
            memory.account().install_policy(bytes, LimitDimension::Work);
        }
        let observation = memory.observation().clone();
        observation.run(|| {
            ParticipationResources::try_new(execution, tracker, memory)
                .map(Arc::new)
                .map_err(RpcTaskAdmissionError::Binding)
        })
    }
    fn validate_limit(
        &self,
        context: &ParticipationResources,
        request: QueryMemoryRequest,
    ) -> Result<(), RpcTaskAdmissionError> {
        match &self.mode {
            QueryMemoryMode::Pool(manager) => {
                let requested = request
                    .node_query_bytes
                    .map(|raw| {
                        u64::try_from(raw).map_err(|_| RpcTaskAdmissionError::InvalidLimit(raw))
                    })
                    .transpose()?;
                let limit = context
                    .memory_binding()
                    .memory_scope()
                    .map(|scope| scope.query().limit_bytes());
                if limit.is_some() && manager.effective_query_limit(requested) == limit {
                    Ok(())
                } else {
                    Err(RpcTaskAdmissionError::NodeQueryMemoryMismatch)
                }
            }
            #[cfg(any(test, novarocks_dev_controls))]
            QueryMemoryMode::Fixture { work_limit, .. } => {
                self.validate_fixture_limit(context, request, *work_limit)
            }
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    fn validate_fixture_limit(
        &self,
        context: &ParticipationResources,
        request: QueryMemoryRequest,
        work_limit: Option<NonZeroU64>,
    ) -> Result<(), RpcTaskAdmissionError> {
        let limits = self.resolve_memory_limits(request)?;
        let account = context.memory_binding().account();
        let actual = limits.work.map(NonZeroU64::get);
        let expected = account.work_limit_bytes();
        if actual != expected {
            return Err(RpcTaskAdmissionError::WorkLimitMismatch { expected, actual });
        }
        if account.node_query_memory_limit() != limits.node_query {
            return Err(RpcTaskAdmissionError::NodeQueryMemoryMismatch);
        }
        if work_limit.is_none()
            && let Some(limit) = request.work_bytes
        {
            context
                .validate_task_limit(Some(limit))
                .map_err(RpcTaskAdmissionError::Limit)?;
            let bytes =
                u64::try_from(limit).map_err(|_| RpcTaskAdmissionError::InvalidLimit(limit))?;
            context
                .memory_binding()
                .account()
                .install_policy(bytes, LimitDimension::Work);
        }
        Ok(())
    }
    pub(crate) fn prepare_task_memory(
        &self,
        context: &Arc<ParticipationResources>,
        identity: TaskIdentity,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<RpcQueryPreparationMemory, RpcTaskAdmissionError> {
        if identity.query_execution_id() != context.execution() {
            return Err(RpcTaskAdmissionError::Binding(
                QueryMemoryBindingError::TaskAttemptMismatch,
            ));
        }
        let mut memory = self.prepare_query_memory_typed(context, request)?;
        if let Some(scope) = memory.query_memory.memory_scope() {
            let task = scope
                .open_peer(MemoryConsumer::Stage(identity.stage_id().get()))
                .map_err(RpcTaskAdmissionError::Record)?;
            memory.query_memory = memory.query_memory.with_memory_scope(task);
        }
        Ok(memory)
    }

    /// A reference supplied by the original instance, never a key-only lookup
    /// and never a task-side context creation or replacement.
    pub(crate) fn prepare_query_memory_typed(
        &self,
        context: &Arc<ParticipationResources>,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<RpcQueryPreparationMemory, RpcTaskAdmissionError> {
        self.validate_limit(context, request.into())?;
        Ok(RpcQueryPreparationMemory {
            query_memory: context.memory_binding().clone(),
            query_mem_tracker: context.tracker(),
            query_task: context.task_guard(),
        })
    }
    pub(crate) fn type_construction_tracker(
        &self,
        context: &ParticipationResources,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<Arc<MemTracker>, RpcTaskAdmissionError> {
        self.validate_limit(context, request.into())?;
        Ok(context.tracker())
    }
    pub(crate) fn prepare_admission_with_memory(
        &self,
        task_key: UniqueId,
        memory: RpcQueryPreparationMemory,
        runtime_filter: Option<RuntimeFilterSessionRef>,
    ) -> RpcTaskAdmissionResources {
        let RpcQueryPreparationMemory {
            query_memory,
            query_mem_tracker,
            query_task,
        } = memory;
        let task_mem_tracker = MemTracker::new_child(
            format!("task_{:x}_{:x}", task_key.high(), task_key.low()),
            &query_mem_tracker,
        );
        RpcTaskAdmissionResources {
            query_memory: Some(query_memory),
            query_task: Some(query_task),
            query_mem_tracker,
            task_mem_tracker,
            runtime_filter,
        }
    }
}

#[derive(Debug)]
pub(crate) enum RpcTaskAdmissionError {
    #[cfg(any(test, novarocks_dev_controls))]
    Limit(novarocks_execution::runtime::mem_tracker::MemTrackerLimitInstallError),
    InvalidLimit(i64),
    #[cfg(any(test, novarocks_dev_controls))]
    WorkLimitMismatch {
        expected: Option<u64>,
        actual: Option<u64>,
    },
    NodeQueryMemoryMismatch,
    #[cfg(any(test, novarocks_dev_controls))]
    NodeQueryMemoryUnsupported,
    #[cfg(any(test, novarocks_dev_controls))]
    MissingWorkAccounting,
    MemoryAccount(QueryMemoryAccountError),
    Binding(QueryMemoryBindingError),
    Pool(QueryMemoryError),
    Record(CoverageError),
}
impl std::fmt::Display for RpcTaskAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Limit(error) => error.fmt(f),
            Self::InvalidLimit(limit) => {
                write!(f, "invalid query memory limit {limit}")
            }
            #[cfg(any(test, novarocks_dev_controls))]
            Self::WorkLimitMismatch { expected, actual } => {
                write!(
                    f,
                    "Task resolved query memory limit {actual:?} differs from the original {expected:?}"
                )
            }
            Self::NodeQueryMemoryMismatch => f.write_str(
                "Task node query memory request differs from the original frozen request",
            ),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::NodeQueryMemoryUnsupported => {
                f.write_str("Node query memory protection is unavailable in this mode")
            }
            #[cfg(any(test, novarocks_dev_controls))]
            Self::MissingWorkAccounting => {
                f.write_str("Node query memory protection requires Work accounting")
            }
            Self::MemoryAccount(error) => error.fmt(f),
            Self::Binding(error) => error.fmt(f),
            Self::Pool(error) => error.fmt(f),
            Self::Record(error) => write!(f, "cannot open a worker memory record: {error:?}"),
        }
    }
}
impl std::error::Error for RpcTaskAdmissionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Limit(error) => Some(error),
            Self::MemoryAccount(error) => Some(error),
            Self::Binding(error) => Some(error),
            Self::Pool(error) => Some(error),
            Self::Record(_) => None,
            #[cfg(any(test, novarocks_dev_controls))]
            Self::WorkLimitMismatch { .. }
            | Self::NodeQueryMemoryUnsupported
            | Self::MissingWorkAccounting => None,
            Self::InvalidLimit(_) | Self::NodeQueryMemoryMismatch => None,
        }
    }
}
impl novarocks_execution_contract::failure::FailureProjection for RpcTaskAdmissionError {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
        match self {
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Limit(error) => error.failure_fact(),
            Self::MemoryAccount(error) => error.failure_fact(),
            Self::Binding(error) => error.failure_fact(),
            Self::Record(
                CoverageError::RecordStoreExhausted { .. }
                | CoverageError::RecordStorageUnavailable,
            ) => FailureFact::new(
                FailureClass::Resource,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(834).unwrap()),
            ),
            Self::Pool(_) | Self::Record(_) => FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(835).unwrap()),
            ),
            // 830 and 831 are retired and must not be reused (MissingTracker, MissingBinding).
            #[cfg(any(test, novarocks_dev_controls))]
            Self::NodeQueryMemoryUnsupported => FailureFact::new(
                FailureClass::Unsupported,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(833).unwrap()),
            ),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::WorkLimitMismatch { .. } | Self::MissingWorkAccounting => {
                Self::NodeQueryMemoryMismatch.failure_fact()
            }
            Self::InvalidLimit(_) | Self::NodeQueryMemoryMismatch => FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(832).unwrap()),
            ),
        }
    }
}
pub(crate) struct RpcQueryPreparationMemory {
    query_memory: QueryMemoryBinding,
    query_mem_tracker: Arc<MemTracker>,
    query_task: ParticipationTaskGuard,
}
impl RpcQueryPreparationMemory {
    pub(crate) fn binding(&self) -> &QueryMemoryBinding {
        &self.query_memory
    }

    pub(crate) fn tracker(&self) -> Arc<MemTracker> {
        self.query_mem_tracker.clone()
    }
}

pub struct RpcTaskAdmissionResources {
    query_memory: Option<QueryMemoryBinding>,
    query_task: Option<ParticipationTaskGuard>,
    query_mem_tracker: Arc<MemTracker>,
    task_mem_tracker: Arc<MemTracker>,
    runtime_filter: Option<RuntimeFilterSessionRef>,
}

impl RpcTaskAdmissionResources {
    pub fn query_memory(&self) -> Option<&QueryMemoryBinding> {
        self.query_memory.as_ref()
    }
    pub fn query_mem_tracker(&self) -> Arc<MemTracker> {
        Arc::clone(&self.query_mem_tracker)
    }

    pub fn task_mem_tracker(&self) -> Arc<MemTracker> {
        Arc::clone(&self.task_mem_tracker)
    }

    pub fn into_prepare_context(
        self,
        profiler: Option<Profiler>,
        exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
        result_writer: Arc<dyn TaskResultWriter>,
        event_sink: Arc<dyn TaskEventSink>,
        identity: novarocks_execution_contract::TaskIdentity,
        control: Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>,
        completion: novarocks_execution_contract::AdmittedWorkParts<
            novarocks_execution::runtime::task::ExecutionFailure,
        >,
    ) -> LocalTaskPrepareContext {
        let mut context = LocalTaskPrepareContext::new(
            profiler,
            Some(self.task_mem_tracker),
            self.runtime_filter,
            exchange_transmitter,
            result_writer,
            event_sink,
            identity,
            control,
            completion,
        )
        .with_query_memory(self.query_memory);
        if let Some(guard) = self.query_task {
            context = context.with_query_task_guard(guard);
        }
        context
    }
}

#[cfg(test)]
#[path = "rpc_query_memory_transport_tests.rs"]
mod memory_transport_tests;
